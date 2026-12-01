package testinfra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const bunImage = "docker.io/oven/bun:1.3.14-alpine@sha256:5acc90a93e91ff07bf72aa90a7c9f0fa189765aec90b47bdbf2152d2196383c0"

func PostgreSQLImage() string { return postgresImage }
func MinIOImage() string      { return minioImage }

func PinnedBunImage() string { return bunImage }

func (m *dependencyManager) preparePinnedImage(ctx context.Context, name string) error {
	if err := dockerAvailable(ctx); err != nil {
		return err
	}
	if name != "bun-image" {
		return errors.New("unknown pinned test image")
	}
	reference := bunImage
	if err := runQuiet(ctx, "docker", "image", "inspect", reference); err != nil {
		if err := runQuiet(ctx, "docker", "pull", "--platform", "linux/amd64", reference); err != nil {
			return fmt.Errorf("prepare %s pinned image: %w", name, err)
		}
	}
	output, err := dockerOutput(ctx, "image", "inspect", "--format", "{{json .RepoDigests}}", reference)
	if err != nil {
		return err
	}
	var digests []string
	if err := json.Unmarshal([]byte(output), &digests); err != nil {
		return err
	}
	_, expected, found := strings.Cut(reference, "@")
	verified := false
	for _, digest := range digests {
		if found && strings.HasSuffix(digest, "@"+expected) {
			verified = true
		}
	}
	if !verified {
		return fmt.Errorf("%s image digest does not match its canonical lock", name)
	}
	m.evidence = append(m.evidence, DependencyEvidence{Name: name, Source: "canonical-pinned-image", Identity: reference})
	return nil
}
