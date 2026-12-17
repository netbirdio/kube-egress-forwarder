// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
)

const resettingBackendPort = 9000

// resettingBackendScript serves part of an HTTP response with no
// Content-Length, so only the way the connection ends tells the client whether
// the response is complete. It never reads the request, and Linux answers a
// close with unread data by resetting the connection (RST) instead of closing
// it cleanly (FIN). The sleep lets the partial response reach the client first.
const resettingBackendScript = `
cat > /tmp/respond.sh <<'EOF'
#!/bin/sh
printf 'HTTP/1.0 200 OK\r\n\r\npartial'
sleep 2
EOF
chmod +x /tmp/respond.sh
exec nc -lk -p %d -e /tmp/respond.sh
`

// resetClientScript downloads through the forwarder and reports how the
// response ended. It retries only until the partial response arrives, as the
// forwarder applies the rule asynchronously. How the response ends is final.
const resetClientScript = `
for i in $(seq 40); do
  rm -f /tmp/body
  out=$(wget -O /tmp/body -T 10 http://%s/ 2>&1)
  code=$?
  if [ "$(cat /tmp/body 2>/dev/null)" = partial ]; then
    echo "$out"
    if [ $code -eq 0 ]; then
      echo "BUG: wget got a clean EOF and saved the truncated response as complete"
      exit 1
    fi
    if echo "$out" | grep -q 'Connection reset by peer'; then
      echo "OK: wget got a connection reset, so it knows the response is incomplete"
      exit 0
    fi
    echo "unexpected wget failure, exit code $code"
    exit 1
  fi
  sleep 3
done
echo "never received the partial response: $out"
exit 1
`

// TestDestinationResetReachesClient checks that a destination resetting a
// connection mid-response is seen by the client as a reset. A clean EOF would
// make the truncated response look complete.
func TestDestinationResetReachesClient(t *testing.T) {
	e := requireEnv(t)
	e.requireNoRestarts(t)

	backend := e.startToolsPod(t, "resetting-backend", &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(resettingBackendPort)},
		},
		PeriodSeconds: 1,
	}, fmt.Sprintf(resettingBackendScript, resettingBackendPort))
	backendIP := e.waitForPod(t, backend, podReady).Status.PodIP

	e.setRules(t, tcpRule(portA, net.JoinHostPort(backendIP, strconv.Itoa(resettingBackendPort))))
	forwarderIP, err := e.forwarderPodIP(t.Context())
	require.NoError(t, err)

	addr := net.JoinHostPort(forwarderIP, strconv.Itoa(int(portA)))
	client := e.startToolsPod(t, "reset-client", nil, fmt.Sprintf(resetClientScript, addr))
	done := e.waitForPod(t, client, func(pod corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	})

	output := e.podLogTail(t.Context(), testNamespace, client, "tools", 20)
	t.Logf("client output:\n%s", output)
	require.EqualT(t, corev1.PodSucceeded, done.Status.Phase, "the client should see the reset; client output:\n%s", output)
}

// startToolsPod starts a pod running script in the tools image, deletes it when
// the test ends, and returns its name.
func (e *environment) startToolsPod(t *testing.T, name string, readiness *corev1.Probe, script string) string {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: name + "-", Namespace: testNamespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:            "tools",
				Image:           toolsImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         []string{"sh", "-c", script},
				ReadinessProbe:  readiness,
			}},
		},
	}
	pods := e.clientset.CoreV1().Pods(testNamespace)
	created, err := pods.Create(t.Context(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		_ = pods.Delete(ctx, created.Name, metav1.DeleteOptions{})
	})
	return created.Name
}

// waitForPod waits until done reports true for the named pod and returns the pod.
func (e *environment) waitForPod(t *testing.T, name string, done func(corev1.Pod) bool) corev1.Pod {
	t.Helper()
	var pod corev1.Pod
	err := wait.PollUntilContextTimeout(t.Context(), time.Second, readyTimeout, true, func(ctx context.Context) (bool, error) {
		got, err := e.clientset.CoreV1().Pods(testNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		pod = *got
		return done(pod), nil
	})
	require.NoError(t, err, "pod %s (phase %q)", name, pod.Status.Phase)
	return pod
}
