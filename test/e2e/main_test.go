// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

// Package e2e runs the forwarder in a Kubernetes cluster that the suite creates
// itself, so it needs nothing but Docker and Go:
//
//	make test-e2e
//
// The forwarder is installed from examples/kube-egress-forwarder.yaml into a Kind
// cluster, next to an HTTP backend. The tests write forwarding rules into the
// ConfigMap the forwarder watches, in the format the NetBird operator writes, and
// check from a pod in the cluster which ports on the forwarder reach the backend.
//
// NetBird is not part of the setup: the forwarder only listens and dials, and the
// operator's own suite covers the path through a routing peer.
//
// Environment knobs:
//
//	IMG_REF                 the forwarder image under test, set by make test-e2e
//	NB_E2E_KIND_NODE_IMAGE  the Kind node image, which picks the Kubernetes version
//	NB_E2E_KEEP             leave the cluster running
//	NB_E2E_ARTIFACTS_DIR    on failure, write the cluster logs here
package e2e

import (
	"context"
	"log"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), bootstrapTimeout)
	env, err := bootstrap(ctx)
	cancel()
	if env != nil {
		defer env.teardown()
	}
	if err != nil {
		log.Printf("e2e: %v", err)
		if env != nil {
			env.logDiagnostics()
			env.collectArtifacts()
		}
		return 1
	}

	testEnv = env
	code := m.Run()
	if code != 0 {
		env.collectArtifacts()
	}
	return code
}
