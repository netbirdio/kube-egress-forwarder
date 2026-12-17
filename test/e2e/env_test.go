// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/kind/pkg/cluster"
)

const (
	kindClusterName = "kube-egress-forwarder-e2e"

	// The node image has to match the Kind version in go.mod, which is why these
	// images carry it in their tag.
	defaultKindNodeImage = "ghcr.io/spegel-org/test-images/kind-node:v0.32.0-v1.37.0"

	// toolsImage runs the backend and the checks: its BusyBox has httpd and
	// wget, and the forwarder image has no shell. It is pulled by the digest in
	// toolsImagePinned and loaded into the nodes under this tag.
	toolsImage       = "docker.io/library/busybox:1.37.0"
	toolsImagePinned = toolsImage + "@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"

	envForwarderImage = "IMG_REF"
	envKindNodeImage  = "NB_E2E_KIND_NODE_IMAGE"
	envKeep           = "NB_E2E_KEEP"
	envArtifactsDir   = "NB_E2E_ARTIFACTS_DIR"

	bootstrapTimeout = 10 * time.Minute
	// cleanupTimeout bounds calls made after a check's own context may have
	// expired, so a stalled API server cannot hold up the rest of the suite.
	cleanupTimeout = 30 * time.Second

	// checkAttempts and checkInterval bound how long a check pod retries: the
	// forwarder applies a ConfigMap change asynchronously, through a watch.
	checkAttempts = 40
	checkInterval = 3 * time.Second
)

// testEnv is the cluster TestMain brought up. Tests reach it through requireEnv.
var testEnv *environment

// environment is a Kind cluster with the forwarder under test and an HTTP
// backend installed.
type environment struct {
	kind       *cluster.Provider
	kubeconfig string
	clientset  kubernetes.Interface

	workDir string

	// backendIP is the backend Service's cluster IP.
	backendIP string
}

// bootstrap brings the environment up. On error it returns whatever it got as
// far as, so the caller can still collect logs and tear it down.
func bootstrap(ctx context.Context) (*environment, error) {
	forwarderImage := os.Getenv(envForwarderImage)
	if forwarderImage == "" {
		return nil, fmt.Errorf("%s must name the forwarder image under test; make test-e2e builds it and sets it", envForwarderImage)
	}
	workDir, err := os.MkdirTemp("", "kube-egress-forwarder-e2e-*")
	if err != nil {
		return nil, fmt.Errorf("create work dir: %w", err)
	}
	env := &environment{workDir: workDir}

	log.Print("e2e: creating the Kind cluster")
	if err := env.createCluster(); err != nil {
		return env, err
	}
	if err := tagPinned(ctx, toolsImagePinned, toolsImage); err != nil {
		return env, err
	}
	if err := env.loadImages(ctx, forwarderImage, toolsImage); err != nil {
		return env, err
	}

	log.Print("e2e: installing the backend")
	if err := env.installBackend(ctx); err != nil {
		return env, err
	}

	log.Print("e2e: installing the forwarder")
	if err := env.installForwarder(ctx, forwarderImage); err != nil {
		return env, err
	}
	return env, nil
}

// createCluster creates the Kind cluster.
func (e *environment) createCluster() error {
	nodeImage := os.Getenv(envKindNodeImage)
	if nodeImage == "" {
		nodeImage = defaultKindNodeImage
	}
	e.kubeconfig = filepath.Join(e.workDir, "kubeconfig")
	e.kind = cluster.NewProvider()

	// A cluster left behind by an interrupted run holds the name.
	if err := e.kind.Delete(kindClusterName, e.kubeconfig); err != nil {
		return fmt.Errorf("delete a leftover Kind cluster: %w", err)
	}
	err := e.kind.Create(kindClusterName,
		cluster.CreateWithNodeImage(nodeImage),
		cluster.CreateWithKubeconfigPath(e.kubeconfig),
		cluster.CreateWithWaitForReady(3*time.Minute),
		cluster.CreateWithDisplayUsage(false),
		cluster.CreateWithDisplaySalutation(false),
	)
	if err != nil {
		return fmt.Errorf("create Kind cluster from %s: %w", nodeImage, err)
	}

	cfg, err := clientcmd.BuildConfigFromFlags("", e.kubeconfig)
	if err != nil {
		return fmt.Errorf("load kubeconfig: %w", err)
	}
	e.clientset, err = kubernetes.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("create Kubernetes clientset: %w", err)
	}
	return nil
}

// createToolsPod creates a pod running script in the tools image and returns
// its name.
func (e *environment) createToolsPod(ctx context.Context, name string, readiness *corev1.Probe, script string) (string, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: name + "-", Namespace: testNamespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:  "tools",
				Image: toolsImage,
				// Loaded into the nodes rather than pulled.
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         []string{"sh", "-c", script},
				ReadinessProbe:  readiness,
			}},
		},
	}
	created, err := e.clientset.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("create pod %s: %w", name, err)
	}
	return created.Name, nil
}

// deletePod deletes the named pod on a best-effort basis. It does not take a
// context, as it runs after the caller's may have expired.
func (e *environment) deletePod(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	_ = e.clientset.CoreV1().Pods(testNamespace).Delete(ctx, name, metav1.DeleteOptions{})
}

// pollPod waits until done reports true for the named pod. It returns the pod
// as last seen, also on error.
func (e *environment) pollPod(ctx context.Context, name string, timeout time.Duration, done func(corev1.Pod) bool) (corev1.Pod, error) {
	var pod corev1.Pod
	err := wait.PollUntilContextTimeout(ctx, time.Second, timeout, true, func(ctx context.Context) (bool, error) {
		got, err := e.clientset.CoreV1().Pods(testNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		pod = *got
		return done(pod), nil
	})
	return pod, err
}

func podFinished(pod corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// startToolsPod is createToolsPod for a pod that lives until the test ends.
func (e *environment) startToolsPod(t *testing.T, name string, readiness *corev1.Probe, script string) string {
	t.Helper()
	pod, err := e.createToolsPod(t.Context(), name, readiness, script)
	require.NoError(t, err)
	t.Cleanup(func() { e.deletePod(pod) })
	return pod
}

// waitForPod is pollPod with readyTimeout, failing the test on error.
func (e *environment) waitForPod(t *testing.T, name string, done func(corev1.Pod) bool) corev1.Pod {
	t.Helper()
	pod, err := e.pollPod(t.Context(), name, readyTimeout, done)
	require.NoError(t, err, "pod %s (phase %q)", name, pod.Status.Phase)
	return pod
}

// runCheck runs a shell command in a pod, from the tools image, until it
// succeeds or checkAttempts run out, and returns the pod's log if it never does.
func (e *environment) runCheck(ctx context.Context, name, script string) error {
	pod, err := e.createToolsPod(ctx, name, nil, fmt.Sprintf(
		"for i in $(seq %d); do (%s) && exit 0; sleep %d; done; exit 1",
		checkAttempts, script, int(checkInterval.Seconds())))
	if err != nil {
		return err
	}
	defer e.deletePod(pod)

	done, err := e.pollPod(ctx, pod, checkAttempts*checkInterval+2*time.Minute, podFinished)
	if err == nil && done.Status.Phase == corev1.PodSucceeded {
		return nil
	}
	logCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	return fmt.Errorf("%q never succeeded in pod %s (phase %q, %v); log:\n%s",
		script, pod, done.Status.Phase, err, e.podLogTail(logCtx, testNamespace, pod, "tools", 20))
}

func (e *environment) teardown() {
	if envBool(envKeep) {
		log.Printf("e2e: %s is set, leaving the cluster running; kubeconfig: %s", envKeep, e.kubeconfig)
		return
	}
	if e.kind != nil {
		if err := e.kind.Delete(kindClusterName, e.kubeconfig); err != nil {
			log.Printf("e2e: delete the Kind cluster: %v", err)
		}
	}
	if err := os.RemoveAll(e.workDir); err != nil {
		log.Printf("e2e: remove %s: %v", e.workDir, err)
	}
}

// collectArtifacts writes the cluster's logs for CI to keep, when
// NB_E2E_ARTIFACTS_DIR asks for them. The cluster is torn down before the run
// reports, so this is the only chance to read them.
func (e *environment) collectArtifacts() {
	dir := os.Getenv(envArtifactsDir)
	if dir == "" || e.kind == nil {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Printf("e2e: create %s: %v", dir, err)
		return
	}
	if err := e.kind.CollectLogs(kindClusterName, filepath.Join(dir, "kind")); err != nil {
		log.Printf("e2e: collect the Kind logs: %v", err)
	}
}

// envBool reads a boolean knob. An unparsable value is reported rather than
// silently read as false.
func envBool(name string) bool {
	val := os.Getenv(name)
	if val == "" {
		return false
	}
	b, err := strconv.ParseBool(val)
	if err != nil {
		log.Printf("e2e: ignoring %s=%q: %v", name, val, err)
		return false
	}
	return b
}
