package transporttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	postgresImage = "ghcr.io/tetral-ai/mirror/postgres:18-alpine"
	minioImage    = "ghcr.io/tetral-ai/mirror/minio:RELEASE.2025-09-07T16-13-09Z"
	bunImage      = "docker.io/oven/bun:1.4.5-alpine@sha256:da816670775f4c2b4e990b6b1847cf5540dcdc721a42033dd331ce7a88ba6a3b"
)

func PostgreSQLImage() string { return postgresImage }
func MinIOImage() string      { return minioImage }
func PinnedBunImage() string  { return bunImage }

func preparePinnedImage(ctx context.Context, name string) (string, error) {
	if err := dockerAvailable(ctx); err != nil {
		return "", err
	}
	if name != "bun-image" {
		return "", errors.New("unknown pinned test image")
	}
	reference := bunImage
	if err := runQuiet(ctx, "docker", "image", "inspect", reference); err != nil {
		if err := runQuiet(ctx, "docker", "pull", "--platform", "linux/amd64", reference); err != nil {
			return "", fmt.Errorf("prepare %s pinned image: %w", name, err)
		}
	}
	output, err := dockerOutput(ctx, "image", "inspect", "--format", "{{json .RepoDigests}}", reference)
	if err != nil {
		return "", err
	}
	var digests []string
	if err := json.Unmarshal([]byte(output), &digests); err != nil {
		return "", err
	}
	_, expected, found := strings.Cut(reference, "@")
	verified := false
	for _, digest := range digests {
		if found && strings.HasSuffix(digest, "@"+expected) {
			verified = true
		}
	}
	if !verified {
		return "", fmt.Errorf("%s image digest does not match its canonical lock", name)
	}
	return reference, nil
}
