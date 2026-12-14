// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/assert"
	"github.com/go-openapi/testify/v2/require"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
)

// The tests share the forwarder and its one rules ConfigMap, so none of them
// runs in parallel. Each sets the whole rule set it needs.

const (
	// rulesKey is the ConfigMap key the forwarder reads its rules from, and the
	// NetBird operator writes them to.
	rulesKey = "rules.json"

	portA int32 = 10080
	portB int32 = 10081
	portC int32 = 10082
)

// rule is one forwarding rule as the operator serializes it. It is spelled out
// here rather than imported, so a change to the format the operator depends on
// fails the suite.
//
// The forwarder keeps one rule per destination, as the operator allocates one
// port per destination, so the rules in one ConfigMap need distinct dests. The
// backend is reachable by address and by name, which gives two.
type rule struct {
	Protocol string `json:"protocol"`
	Port     int32  `json:"port"`
	Dest     string `json:"dest"`
}

func tcpRule(port int32, dest string) rule {
	return rule{Protocol: "TCP", Port: port, Dest: dest}
}

// backendAddress is the backend as an IP and port, as the operator writes for
// a NetworkEgress with an IP target.
func (e *environment) backendAddress() string {
	return fmt.Sprintf("%s:%d", e.backendIP, backendPort)
}

// backendHostname is the backend as a hostname and port, as the operator
// writes for a NetworkEgress with an FQDN target.
var backendHostname = fmt.Sprintf("%s.%s.svc.cluster.local:%d", backendName, testNamespace, backendPort)

// TestForwardsToAddress checks a rule whose destination is an IP and port, as
// the operator writes for a NetworkEgress with an IP target.
func TestForwardsToAddress(t *testing.T) {
	e := requireEnv(t)
	e.requireNoRestarts(t)

	e.setRules(t, tcpRule(portA, e.backendAddress()))
	e.expectPorts(t, "address", []int32{portA}, nil)
}

// TestForwardsToHostname checks a rule whose destination is a hostname, as the
// operator writes for a NetworkEgress with an FQDN target. The forwarder
// resolves it when a connection comes in.
func TestForwardsToHostname(t *testing.T) {
	e := requireEnv(t)
	e.requireNoRestarts(t)

	e.setRules(t, tcpRule(portB, backendHostname))
	e.expectPorts(t, "hostname", []int32{portB}, []int32{portA})
}

// TestRulesUpdated checks that the forwarder follows changes to the ConfigMap:
// a removed rule stops listening, a kept one keeps forwarding, and an added one
// starts.
func TestRulesUpdated(t *testing.T) {
	e := requireEnv(t)
	e.requireNoRestarts(t)

	e.setRules(t, tcpRule(portA, e.backendAddress()), tcpRule(portB, backendHostname))
	e.expectPorts(t, "both", []int32{portA, portB}, nil)

	e.setRules(t, tcpRule(portB, backendHostname))
	e.expectPorts(t, "removed", []int32{portB}, []int32{portA})

	e.setRules(t, tcpRule(portB, backendHostname), tcpRule(portC, e.backendAddress()))
	e.expectPorts(t, "added", []int32{portB, portC}, []int32{portA})
}

// TestRulesDeletedAndRecreated checks that deleting the ConfigMap closes every
// listener, and that the forwarder picks the rules up again once the
// ConfigMap is back, as it is when the operator recreates it.
func TestRulesDeletedAndRecreated(t *testing.T) {
	e := requireEnv(t)
	e.requireNoRestarts(t)

	e.setRules(t, tcpRule(portA, e.backendAddress()))
	e.expectPorts(t, "before-delete", []int32{portA}, nil)

	e.deleteRules(t)
	e.expectPorts(t, "deleted", nil, []int32{portA})

	e.setRules(t, tcpRule(portC, e.backendAddress()))
	e.expectPorts(t, "recreated", []int32{portC}, []int32{portA})
}

// TestStartsWithExistingRules checks that a forwarder that starts after its
// ConfigMap was written applies it, as a new or rescheduled pod does.
func TestStartsWithExistingRules(t *testing.T) {
	e := requireEnv(t)

	// Nothing is checked against the old pod: an earlier test can leave it
	// broken, and only the replacement is under test.
	e.setRules(t, tcpRule(portA, e.backendAddress()), tcpRule(portB, backendHostname))
	e.replaceForwarderPod(t)
	// Not requireNoRestarts: a fresh baseline would absorb a crash right after
	// the replacement came up, and the replacement has to stay at zero.
	e.requireRestartsAt(t, 0)
	e.expectPorts(t, "after-restart", []int32{portA, portB}, nil)
}

// setRules creates or replaces the rules ConfigMap.
func (e *environment) setRules(t *testing.T, rules ...rule) {
	t.Helper()
	raw, err := json.Marshal(rules)
	require.NoError(t, err)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: rulesConfigMap, Namespace: testNamespace},
		Data:       map[string]string{rulesKey: string(raw)},
	}
	cms := e.clientset.CoreV1().ConfigMaps(testNamespace)
	_, err = cms.Update(t.Context(), cm, metav1.UpdateOptions{})
	if kerrors.IsNotFound(err) {
		_, err = cms.Create(t.Context(), cm, metav1.CreateOptions{})
	}
	require.NoError(t, err, "write rules %s", raw)
}

func (e *environment) deleteRules(t *testing.T) {
	t.Helper()
	err := e.clientset.CoreV1().ConfigMaps(testNamespace).Delete(t.Context(), rulesConfigMap, metav1.DeleteOptions{})
	require.NoError(t, err)
}

// expectPorts waits, from a pod in the cluster, until every port in open
// reaches the backend through the forwarder and every port in closed refuses
// the connection. Both are checked in one go, so a closed port cannot pass
// just because the forwarder pod was unreachable.
func (e *environment) expectPorts(t *testing.T, step string, open, closed []int32) {
	t.Helper()
	ip, err := e.forwarderPodIP(t.Context())
	require.NoError(t, err)

	checks := make([]string, 0, len(open)+len(closed))
	for _, port := range open {
		checks = append(checks, fmt.Sprintf("wget -q -O - -T 5 http://%s:%d/ | grep -qx %s", ip, port, backendReply))
	}
	for _, port := range closed {
		// A listener that accepts but never answers also fails wget, so only a
		// refused connection counts as closed.
		checks = append(checks, fmt.Sprintf("wget -q -O /dev/null -T 5 http://%s:%d/ 2>&1 | grep -q 'Connection refused'", ip, port))
	}
	name := "check-" + strings.ToLower(t.Name()) + "-" + step
	name = strings.NewReplacer("/", "-", "_", "-").Replace(name)
	err = e.runCheck(t.Context(), truncate(name, 50), strings.Join(checks, " && "))
	assert.NoError(t, err, "%s: ports %v should forward to the backend and %v should be closed", step, open, closed)
}

// requireNoRestarts fails the test if the forwarder container restarts while
// it runs. A forwarder that exits on an error reads its rules again when it
// comes back, so the forwarding checks alone would not notice.
func (e *environment) requireNoRestarts(t *testing.T) {
	t.Helper()
	e.requireRestartsAt(t, e.forwarderRestarts(t, t.Context()))
}

// requireRestartsAt fails the test unless the forwarder container's restart
// count is want when the test ends.
func (e *environment) requireRestartsAt(t *testing.T, want int32) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
		defer cancel()
		assert.EqualT(t, want, e.forwarderRestarts(t, ctx), "the forwarder container should not restart")
	})
}

// forwarderRestarts returns the restart count of the forwarder container in
// the current forwarder pod.
func (e *environment) forwarderRestarts(t *testing.T, ctx context.Context) int32 {
	t.Helper()
	if _, err := e.forwarderPodIP(ctx); err != nil {
		t.Error(err)
		return -1
	}
	pods, err := e.clientset.CoreV1().Pods(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: "app=" + forwarderName})
	if err != nil {
		t.Error(err)
		return -1
	}
	for _, pod := range pods.Items {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == forwarderContainer {
				return cs.RestartCount
			}
		}
	}
	t.Errorf("no %s container status", forwarderContainer)
	return -1
}

// replaceForwarderPod deletes the forwarder pod and waits for its Deployment
// to replace it.
func (e *environment) replaceForwarderPod(t *testing.T) {
	t.Helper()
	pods := e.clientset.CoreV1().Pods(testNamespace)
	list, err := pods.List(t.Context(), metav1.ListOptions{LabelSelector: "app=" + forwarderName})
	require.NoError(t, err)
	require.Len(t, list.Items, 1, "forwarder pods before the restart")
	old := list.Items[0].Name
	require.NoError(t, pods.Delete(t.Context(), old, metav1.DeleteOptions{}))

	err = wait.PollUntilContextTimeout(t.Context(), 2*time.Second, readyTimeout, true, func(ctx context.Context) (bool, error) {
		_, err := pods.Get(ctx, old, metav1.GetOptions{})
		return kerrors.IsNotFound(err), nil
	})
	require.NoError(t, err, "pod %s should go away", old)
	_, err = e.forwarderPodIP(t.Context())
	require.NoError(t, err)
	// requireNoRestarts only compares against the count it starts from, so a
	// crash before the replacement first became ready has to be caught here.
	require.Zero(t, e.forwarderRestarts(t, t.Context()), "the replacement forwarder container should start without restarting")
}

func truncate(s string, n int) string {
	s = strings.TrimRight(s[:min(len(s), n)], "-")
	return s
}
