// SPDX-License-Identifier: AGPL-3.0

package watcher

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/go-openapi/testify/v2/assert"
	"github.com/go-openapi/testify/v2/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/netbirdio/kube-egress-forwarder/pkg/forwarder"
)

const (
	cmName      = "forwarder"
	cmNamespace = "default"
	reply       = "backend-reached"
)

func TestWatch(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	group, ctx := errgroup.WithContext(ctx)
	fwd := forwarder.NewForwarder(ctx)
	group.Go(func() error {
		return fwd.Wait()
	})
	kubeClient := fake.NewClientset()
	group.Go(func() error {
		return Watch(ctx, fwd, kubeClient, cmName, cmNamespace)
	})

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cmName,
			Namespace: cmNamespace,
		},
	}
	_, err := kubeClient.CoreV1().ConfigMaps(cm.Namespace).Create(ctx, cm, metav1.CreateOptions{})
	require.NoError(t, err)

	cancel()
	err = group.Wait()
	require.NoError(t, err)
}

// TestWatchStartsWithExistingRules checks that rules written before the
// forwarder started are applied, as they are for a new or rescheduled pod.
func TestWatchStartsWithExistingRules(t *testing.T) {
	t.Parallel()

	backend := startBackend(t)
	port := freePort(t)
	kubeClient := fake.NewClientset(rulesConfigMap(t, rule(port, backend)))
	startWatch(t, kubeClient)

	requireForwards(t, port)
}

// TestWatchDeletedAndRecreated checks that deleting the ConfigMap closes every
// listener and that the forwarder keeps watching, so the rules of a recreated
// ConfigMap are applied.
func TestWatchDeletedAndRecreated(t *testing.T) {
	t.Parallel()

	backend := startBackend(t)
	before, after := freePort(t), freePort(t)
	kubeClient := fake.NewClientset(rulesConfigMap(t, rule(before, backend)))
	startWatch(t, kubeClient)
	requireForwards(t, before)

	cms := kubeClient.CoreV1().ConfigMaps(cmNamespace)
	require.NoError(t, cms.Delete(t.Context(), cmName, metav1.DeleteOptions{}))
	requireClosed(t, before)

	_, err := cms.Create(t.Context(), rulesConfigMap(t, rule(after, backend)), metav1.CreateOptions{})
	require.NoError(t, err)
	requireForwards(t, after)
	requireClosed(t, before)
}

// TestWatchIgnoresOtherConfigMaps checks that only the named ConfigMap sets
// the rules, even where the field selector is not applied.
func TestWatchIgnoresOtherConfigMaps(t *testing.T) {
	t.Parallel()

	backend := startBackend(t)
	port, other := freePort(t), freePort(t)
	otherCM := rulesConfigMap(t, rule(other, backend))
	otherCM.Name = "other"
	kubeClient := fake.NewClientset(otherCM, rulesConfigMap(t, rule(port, backend)))
	startWatch(t, kubeClient)

	requireForwards(t, port)
	requireClosed(t, other)
}

// TestWatchInvalidRules checks that rules the forwarder cannot read end the
// watch with an error.
func TestWatchInvalidRules(t *testing.T) {
	t.Parallel()

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: cmNamespace},
		Data:       map[string]string{forwarder.RuleJsonKey: "not json"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fwd := forwarder.NewForwarder(ctx)
	err := Watch(ctx, fwd, fake.NewClientset(cm), cmName, cmNamespace)
	assert.Error(t, err, "unreadable rules should end the watch")
	assert.NoError(t, ctx.Err(), "the watch should end on the error, not on the timeout")
}

// startWatch runs a forwarder and Watch until the test ends, and fails the
// test if Watch returns an error.
func startWatch(t *testing.T, kubeClient kubernetes.Interface) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	group, ctx := errgroup.WithContext(ctx)
	fwd := forwarder.NewForwarder(ctx)
	group.Go(fwd.Wait)
	group.Go(func() error {
		return Watch(ctx, fwd, kubeClient, cmName, cmNamespace)
	})
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, group.Wait())
	})
}

func rule(port int32, dest string) forwarder.Rule {
	return forwarder.Rule{Protocol: corev1.ProtocolTCP, Port: port, Dest: dest}
}

func rulesConfigMap(t *testing.T, rules ...forwarder.Rule) *corev1.ConfigMap {
	t.Helper()
	raw, err := json.Marshal(rules)
	require.NoError(t, err)
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: cmNamespace},
		Data:       map[string]string{forwarder.RuleJsonKey: string(raw)},
	}
}

// startBackend serves reply over HTTP and returns its address.
func startBackend(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

// freePort returns a TCP port that was free a moment ago.
func freePort(t *testing.T) int32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return int32(port)
}

func requireForwards(t *testing.T, port int32) {
	t.Helper()
	// Without keep-alives every check closes its connection. An idle one stays
	// open through the forwarder, which does not close client connections when
	// it shuts down, and would hold the test up until the client gives up on it.
	client := http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	url := fmt.Sprintf("http://127.0.0.1:%d/", port)
	require.Eventually(t, func() bool {
		resp, err := client.Get(url)
		if err != nil {
			return false
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		body, err := io.ReadAll(resp.Body)
		return err == nil && string(body) == reply
	}, 10*time.Second, 50*time.Millisecond, "port %d should forward to the backend", port)
}

func requireClosed(t *testing.T, port int32) {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return true
		}
		_ = conn.Close()
		return false
	}, 10*time.Second, 50*time.Millisecond, "port %d should be closed", port)
}
