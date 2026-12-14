// SPDX-License-Identifier: AGPL-3.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"sigs.k8s.io/kind/pkg/cluster/nodeutils"
)

// loadImages copies images from the local Docker store into every Kind node, so
// the cluster runs exactly what was built here without a registry. An image that
// is not in the store yet is pulled first.
//
// Only the daemon's own platform is saved: a pulled multi-platform image holds
// the content of that platform alone, and the nodes' import refuses an archive
// whose index names content it does not carry.
//
// It drives the docker CLI, as Kind does, rather than a Docker client library
// whose dependencies would have to agree with Kind's.
func (e *environment) loadImages(ctx context.Context, refs ...string) error {
	for _, ref := range refs {
		if err := docker(ctx, "image", "inspect", ref); err == nil {
			continue
		}
		if err := docker(ctx, "pull", ref); err != nil {
			return err
		}
	}
	platform, err := dockerOutput(ctx, "version", "--format", "{{.Server.Os}}/{{.Server.Arch}}")
	if err != nil {
		return err
	}

	log.Printf("e2e: loading %v (%s) into the Kind nodes", refs, platform)
	archivePath := filepath.Join(e.workDir, "images.tar")
	if err := docker(ctx, append([]string{"save", "--platform", platform, "-o", archivePath}, refs...)...); err != nil {
		return err
	}
	archive, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer func() {
		_ = archive.Close()
	}()

	nodes, err := e.kind.ListNodes(kindClusterName)
	if err != nil {
		return fmt.Errorf("list Kind nodes: %w", err)
	}
	for _, node := range nodes {
		if _, err := archive.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if err := nodeutils.LoadImageArchive(node, archive); err != nil {
			return fmt.Errorf("load images into node %s: %w", node.String(), err)
		}
	}
	return nil
}

// tagPinned pulls an image by its pinned digest and tags it as tag. The archive
// loadImages writes keeps the name of a tagged image but not of one named by
// digest, and the nodes would not find an image under a name it lost.
func tagPinned(ctx context.Context, pinned, tag string) error {
	if err := docker(ctx, "image", "inspect", pinned); err != nil {
		if err := docker(ctx, "pull", pinned); err != nil {
			return err
		}
	}
	return docker(ctx, "tag", pinned, tag)
}

func docker(ctx context.Context, args ...string) error {
	_, err := dockerOutput(ctx, args...)
	return err
}

func dockerOutput(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %v: %w\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out)), nil
}
