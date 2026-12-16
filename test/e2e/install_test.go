// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	// testNamespace is where everything runs: the example manifest installs the
	// forwarder in the default namespace and points it at a ConfigMap there.
	testNamespace = metav1.NamespaceDefault

	// forwarderName names the forwarder's Deployment and labels its pods in
	// the example manifest.
	forwarderName = "kube-egress-forwarder"
	// forwarderContainer is the forwarder's container in the example manifest.
	forwarderContainer = "kube-egress-forwarder"
	// rulesConfigMap is the --configmap-name the example manifest passes.
	rulesConfigMap = "forwarder"

	backendName = "backend"
	backendPort = 8080
	// backendReply is the body the backend serves.
	backendReply = "backend-reached"

	readyTimeout = 3 * time.Minute
)

// exampleManifest is installed as it ships, apart from the image, so the suite
// tests what users apply.
const exampleManifest = "examples/kube-egress-forwarder.yaml"

// installForwarder installs the forwarder from the example manifest and waits
// for its pod to run. No rules ConfigMap exists yet: the forwarder has to pick
// it up once a test creates it.
func (e *environment) installForwarder(ctx context.Context, image string) error {
	objs, err := readManifests(exampleManifest)
	if err != nil {
		return err
	}
	for _, obj := range objs {
		if deploy, ok := obj.(*appsv1.Deployment); ok {
			if err := useImage(deploy, image); err != nil {
				return err
			}
		}
		if err := e.create(ctx, obj); err != nil {
			return err
		}
	}
	_, err = e.forwarderPodIP(ctx)
	return err
}

// useImage runs the image under test.
func useImage(deploy *appsv1.Deployment, image string) error {
	for i := range deploy.Spec.Template.Spec.Containers {
		c := &deploy.Spec.Template.Spec.Containers[i]
		if c.Name != forwarderContainer {
			continue
		}
		c.Image = image
		// The image is loaded into the nodes, not pushed.
		c.ImagePullPolicy = corev1.PullIfNotPresent
		return nil
	}
	return fmt.Errorf("deployment %s has no %s container", deploy.Name, forwarderContainer)
}

// installBackend runs an HTTP server that answers backendReply on backendPort,
// behind a ClusterIP Service, and waits until it is ready.
func (e *environment) installBackend(ctx context.Context) error {
	labels := map[string]string{"app": backendName}
	script := fmt.Sprintf("mkdir -p /www && printf %s > /www/index.html && exec httpd -f -p %d -h /www", backendReply, backendPort)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: backendName, Namespace: testNamespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "httpd",
						Image:           toolsImage,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"sh", "-c", script},
						Ports:           []corev1.ContainerPort{{ContainerPort: backendPort}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(backendPort)},
							},
							PeriodSeconds: 1,
						},
					}},
				},
			},
		},
	}
	if _, err := e.clientset.AppsV1().Deployments(testNamespace).Create(ctx, deploy, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("create the backend Deployment: %w", err)
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: backendName, Namespace: testNamespace},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports:    []corev1.ServicePort{{Port: backendPort, TargetPort: intstr.FromInt32(backendPort)}},
		},
	}
	created, err := e.clientset.CoreV1().Services(testNamespace).Create(ctx, svc, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("create the backend Service: %w", err)
	}
	e.backendIP = created.Spec.ClusterIP

	err = wait.PollUntilContextTimeout(ctx, 2*time.Second, readyTimeout, true, func(ctx context.Context) (bool, error) {
		got, err := e.clientset.AppsV1().Deployments(testNamespace).Get(ctx, backendName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return got.Status.ReadyReplicas > 0, nil
	})
	if err != nil {
		return fmt.Errorf("the backend never became ready: %w", err)
	}
	return nil
}

// forwarderPodIP waits for exactly one running, ready forwarder pod and returns
// its IP. While a rollout or a restart is in progress there can be two, and the
// one going away is not worth checking against.
func (e *environment) forwarderPodIP(ctx context.Context) (string, error) {
	var ip string
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, readyTimeout, true, func(ctx context.Context) (bool, error) {
		pods, err := e.clientset.CoreV1().Pods(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: "app=" + forwarderName})
		if err != nil {
			return false, err
		}
		var ready []corev1.Pod
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp == nil && podReady(pod) {
				ready = append(ready, pod)
			}
		}
		if len(ready) != 1 || len(pods.Items) != 1 {
			return false, nil
		}
		ip = ready[0].Status.PodIP
		return ip != "", nil
	})
	if err != nil {
		return "", fmt.Errorf("no single ready %s pod: %w", forwarderName, err)
	}
	return ip, nil
}

func podReady(pod corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// readManifests decodes every document in the given files, relative to the
// repository root.
func readManifests(files ...string) ([]runtime.Object, error) {
	decoder := scheme.Codecs.UniversalDeserializer()
	var objs []runtime.Object
	for _, file := range files {
		raw, err := os.ReadFile(filepath.Join("..", "..", file))
		if err != nil {
			return nil, err
		}
		reader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
		for {
			doc, err := reader.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", file, err)
			}
			if len(bytes.TrimSpace(doc)) == 0 {
				continue
			}
			obj, _, err := decoder.Decode(doc, nil, nil)
			if err != nil {
				return nil, fmt.Errorf("decode %s: %w", file, err)
			}
			objs = append(objs, obj)
		}
	}
	return objs, nil
}

// create creates one of the kinds the example manifest holds.
func (e *environment) create(ctx context.Context, obj runtime.Object) error {
	opts := metav1.CreateOptions{}
	var err error
	switch o := obj.(type) {
	case *corev1.ServiceAccount:
		_, err = e.clientset.CoreV1().ServiceAccounts(testNamespace).Create(ctx, o, opts)
	case *appsv1.Deployment:
		_, err = e.clientset.AppsV1().Deployments(testNamespace).Create(ctx, o, opts)
	case *rbacv1.ClusterRole:
		_, err = e.clientset.RbacV1().ClusterRoles().Create(ctx, o, opts)
	case *rbacv1.ClusterRoleBinding:
		_, err = e.clientset.RbacV1().ClusterRoleBindings().Create(ctx, o, opts)
	default:
		return fmt.Errorf("the suite does not install %T; add it to create", obj)
	}
	if err != nil {
		return fmt.Errorf("create %T: %w", obj, err)
	}
	return nil
}
