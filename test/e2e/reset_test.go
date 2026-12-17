// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"fmt"
	"net"
	"strconv"
	"testing"

	"github.com/go-openapi/testify/v2/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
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
for i in $(seq %d); do
  rm -f /tmp/body
  out=$(wget -O /tmp/body -T 5 http://%s/ 2>&1)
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
  sleep %d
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
	client := e.startToolsPod(t, "reset-client", nil, fmt.Sprintf(resetClientScript, checkAttempts, addr, int(checkInterval.Seconds())))
	done := e.waitForPod(t, client, podFinished)

	output := e.podLogTail(t.Context(), testNamespace, client, "tools", 20)
	t.Logf("client output:\n%s", output)
	require.EqualT(t, corev1.PodSucceeded, done.Status.Phase, "the client should see the reset; client output:\n%s", output)
}
