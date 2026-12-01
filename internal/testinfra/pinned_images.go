package testinfra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tetral-ai/tetral/internal/release"
)

func PostgreSQLImage() string { return postgresImage }
func MinIOImage() string      { return minioImage }

func PinnedBunImage() (string, error) {
	inventory, err := release.LoadBaseInventory()
	if err != nil {
		return "", err
	}
	for _, entry := range inventory.Entries {
		if entry.Dockerfile == "services/gateway/Dockerfile" && entry.Stage == "final" {
			return entry.Reference, nil
		}
	}
	return "", errors.New("production Gateway Bun runtime image is absent from the base inventory")
}

func (m *dependencyManager) preparePinnedImage(ctx context.Context, name string) error {
	if err := dockerAvailable(ctx); err != nil {
		return err
	}
	var reference string
	var err error
	switch name {
	case "bun-image":
		reference, err = PinnedBunImage()
	default:
		return errors.New("unknown pinned test image")
	}
	if err != nil {
		return err
	}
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
