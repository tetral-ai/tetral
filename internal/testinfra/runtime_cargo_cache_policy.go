package testinfra

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	runtimeCargoCacheJobID       = "runtime-cargo"
	runtimeCargoCacheKey         = "${{ steps.runtime-cargo-key.outputs.key }}"
	runtimeCargoCacheRestoreKeys = "${{ steps.runtime-cargo-key.outputs.platform-prefix }}\n"
	runtimeCargoCacheInput       = "inputs.needs-rust == 'true' || inputs.needs-buf == 'true'"
)

func verifyRuntimeCargoCacheWorkflows(root string, consumerSteps []*workflowYAMLNode) error {
	keyStep, restore := stepWithID(consumerSteps, "runtime-cargo-key"), stepWithID(consumerSteps, "runtime-cargo")
	if keyStep == nil || restore == nil || !strings.HasPrefix(scalar(mappingValue(restore, "uses")), "actions/cache/restore@") {
		return fmt.Errorf("evidence action does not restore the Runtime cargo cache")
	}
	restoreInputs := mappingValue(restore, "with")
	paths := scalar(mappingValue(restoreInputs, "path"))
	if scalar(mappingValue(keyStep, "run")) != "./scripts/runtime-cargo-cache-key.sh" ||
		scalar(mappingValue(keyStep, "if")) != runtimeCargoCacheInput || scalar(mappingValue(restore, "if")) != runtimeCargoCacheInput {
		return fmt.Errorf("evidence action restores the Runtime cargo cache without its needs-rust and needs-buf inputs")
	}
	if scalar(mappingValue(restoreInputs, "key")) != runtimeCargoCacheKey || scalar(mappingValue(restoreInputs, "restore-keys")) != runtimeCargoCacheRestoreKeys {
		return fmt.Errorf("evidence action does not fall back from the Runtime cargo cache key to its platform prefix")
	}

	document, err := parseYAMLFile(filepath.Join(root, ".github", "workflows", "go-build-cache.yml"))
	if err != nil {
		return err
	}
	job := mappingValue(mappingValue(document.Content[0], "jobs"), runtimeCargoCacheJobID)
	if job == nil {
		return fmt.Errorf("go-build-cache.yml has no %s job writing the Runtime cargo cache", runtimeCargoCacheJobID)
	}
	if scalar(mappingValue(job, "if")) != "github.ref == 'refs/heads/main'" || scalar(mappingValue(job, "cache-mode")) != "write" || mappingValue(job, "permissions") != nil {
		return fmt.Errorf("runtime cargo cache writer is not limited to main with cache-mode write and the workflow's read-only permissions")
	}
	steps := sequenceNodes(mappingValue(job, "steps"))
	if len(steps) != 5 {
		return fmt.Errorf("runtime cargo cache writer must run exactly checkout, the key, the lookup, the build and the save")
	}
	checkout, key, lookup, build, save := steps[0], steps[1], steps[2], steps[3], steps[4]
	lookupInputs, saveInputs := mappingValue(lookup, "with"), mappingValue(save, "with")
	if scalar(mappingValue(lookupInputs, "path")) != paths || scalar(mappingValue(saveInputs, "path")) != paths {
		return fmt.Errorf("runtime cargo cache writer paths differ from the evidence action's restore paths")
	}
	checkoutInputs := mappingValue(checkout, "with")
	if !strings.HasPrefix(scalar(mappingValue(checkout, "uses")), "actions/checkout@") || mappingValue(checkoutInputs, "ref") != nil ||
		scalar(mappingValue(checkoutInputs, "persist-credentials")) != "false" {
		return fmt.Errorf("runtime cargo cache writer does not check out the triggering commit without persisted credentials")
	}
	if scalar(mappingValue(key, "id")) != "runtime-cargo-key" || scalar(mappingValue(key, "run")) != "./scripts/runtime-cargo-cache-key.sh" {
		return fmt.Errorf("runtime cargo cache writer has no key step")
	}
	if scalar(mappingValue(lookup, "id")) != "lookup" || !strings.HasPrefix(scalar(mappingValue(lookup, "uses")), "actions/cache/restore@") ||
		scalar(mappingValue(lookupInputs, "lookup-only")) != "true" || scalar(mappingValue(lookupInputs, "key")) != runtimeCargoCacheKey ||
		mappingValue(lookupInputs, "restore-keys") != nil {
		return fmt.Errorf("runtime cargo cache writer does not look up exactly its own key without downloading")
	}
	if scalar(mappingValue(build, "if")) != goBuildCacheMiss || scalar(mappingValue(build, "run")) != "./scripts/build-runtime-cargo-cache.sh" || mappingValue(build, "env") != nil {
		return fmt.Errorf("runtime cargo cache writer does not build on a miss")
	}
	if !strings.HasPrefix(scalar(mappingValue(save, "uses")), "actions/cache/save@") || scalar(mappingValue(save, "if")) != goBuildCacheMiss ||
		scalar(mappingValue(saveInputs, "key")) != runtimeCargoCacheKey {
		return fmt.Errorf("runtime cargo cache writer does not save under its own key on a miss")
	}
	return nil
}
