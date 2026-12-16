// SPDX-License-Identifier: AGPL-3.0

package watcher

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apimachinerywatch "k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/netbirdio/kube-egress-forwarder/pkg/forwarder"
)

// Watch keeps the forwarder's rules in step with the named ConfigMap until ctx
// is done. A missing ConfigMap means no rules, and the rules come back when it
// is created again. It returns early only when a ConfigMap holds rules the
// forwarder cannot apply.
//
// An informer lists the ConfigMap before it watches, so a forwarder that starts
// after the ConfigMap was written applies its current rules rather than
// replaying old versions of it, and it lists again whenever the API server can
// no longer resume the watch.
func Watch(ctx context.Context, fwd *forwarder.Forwarder, kubeClient kubernetes.Interface, cmName, cmNamespace string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	fieldSelector := fmt.Sprintf("metadata.name=%s", cmName)
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			options.FieldSelector = fieldSelector
			return kubeClient.CoreV1().ConfigMaps(cmNamespace).List(ctx, options)
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (apimachinerywatch.Interface, error) {
			options.FieldSelector = fieldSelector
			return kubeClient.CoreV1().ConfigMaps(cmNamespace).Watch(ctx, options)
		},
	}

	// The informer calls the handler from one goroutine, so rule updates are
	// applied in order. The first error stops the watch.
	errCh := make(chan error, 1)
	report := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
		cancel()
	}
	apply := func(obj any) {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok || cm.Name != cmName {
			return
		}
		ruleMgr, err := forwarder.NewRuleManager(cm.Data)
		if err != nil {
			report(fmt.Errorf("read rules from ConfigMap %s/%s: %w", cmNamespace, cmName, err))
			return
		}
		report(fwd.Reconcile(ruleMgr.AllRules()))
	}

	_, controller := cache.NewInformerWithOptions(cache.InformerOptions{
		// The wrapper tells the reflector when the client cannot stream the
		// initial list, as fake clients cannot, so it lists instead of waiting
		// for initial events that never come.
		ListerWatcher: cache.ToListWatcherWithWatchListSemantics(lw, kubeClient),
		ObjectType:    &corev1.ConfigMap{},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc: apply,
			UpdateFunc: func(_, obj any) {
				apply(obj)
			},
			DeleteFunc: func(any) {
				report(fwd.Reconcile(nil))
			},
		},
	})
	controller.RunWithContext(ctx)

	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}
