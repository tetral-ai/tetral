package testinfra

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

func decodeOnePackage(body []byte, destination *listedPackage) error {
	return json.NewDecoder(bytes.NewReader(body)).Decode(destination)
}

type listedPackage struct {
	ImportPath   string
	Dir          string
	GoFiles      []string
	TestGoFiles  []string
	XTestGoFiles []string
}

type testFunction struct {
	name           string
	testMain       bool
	calls          []string
	infrastructure bool
	capability     string
	capabilities   map[string]bool
	reason         string
}

func fastGoSelections(ctx context.Context, root string) ([]Selection, []Exclusion, error) {
	packages, err := listGoPackages(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	var selections []Selection
	var exclusions []Exclusion
	for _, pkg := range packages {
		tests, excluded, err := noInfrastructureTests(pkg)
		if err != nil {
			return nil, nil, err
		}
		for _, item := range excluded {
			item.Group = "go"
			item.Package = pkg.ImportPath
			exclusions = append(exclusions, item)
		}
		selections = append(selections, Selection{
			Group:    "go",
			Reason:   "fast no-infrastructure tests",
			Packages: []string{pkg.ImportPath},
			Tests:    tests,
			Mode:     "ordinary",
		})
	}
	sort.Slice(selections, func(a, b int) bool { return selections[a].Packages[0] < selections[b].Packages[0] })
	sort.Slice(exclusions, func(a, b int) bool {
		if exclusions[a].Package != exclusions[b].Package {
			return exclusions[a].Package < exclusions[b].Package
		}
		return exclusions[a].Runnable < exclusions[b].Runnable
	})
	return selections, exclusions, nil
}

func fullGoSelections(ctx context.Context, root, reason string) ([]Selection, []Exclusion, error) {
	packages, err := listGoPackages(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	selections := make([]Selection, 0, len(packages))
	var exclusions []Exclusion
	for _, pkg := range packages {
		runnables, err := allGoRunnables(pkg)
		if err != nil {
			return nil, nil, err
		}
		_, classified, err := noInfrastructureTests(pkg)
		if err != nil {
			return nil, nil, err
		}
		dependencies := dependenciesForCapabilities(classified)
		excluded := map[string]bool{}
		for _, item := range classified {
			switch item.Capability {
			case "root-linux":
				item.Disposition = "delegated"
				item.Reason = "executed by the sandbox-image root proof"
			default:
				continue
			}
			item.Group = "go"
			item.Package = pkg.ImportPath
			exclusions = append(exclusions, item)
			excluded[item.Runnable] = true
		}
		selected := runnables[:0]
		for _, runnable := range runnables {
			if !excluded[runnable] {
				selected = append(selected, runnable)
			}
		}
		selections = append(selections, Selection{
			Group: "go", Reason: reason, Packages: []string{pkg.ImportPath}, Tests: selected, Mode: "race",
			Dependencies: dependencies,
		})
	}
	sort.Slice(exclusions, func(a, b int) bool {
		if exclusions[a].Package != exclusions[b].Package {
			return exclusions[a].Package < exclusions[b].Package
		}
		return exclusions[a].Runnable < exclusions[b].Runnable
	})
	return selections, exclusions, nil
}

func goPackageDependencies(pkg listedPackage) ([]string, error) {
	_, exclusions, err := noInfrastructureTests(pkg)
	if err != nil {
		return nil, err
	}
	return dependenciesForCapabilities(exclusions), nil
}

func dependenciesForCapabilities(exclusions []Exclusion) []string {
	set := map[string]bool{}
	for _, exclusion := range exclusions {
		capabilities := append([]string{exclusion.Capability}, exclusion.Capabilities...)
		for _, capability := range capabilities {
			switch capability {
			case "postgresql", "minio", "nats", "keycloak", "docker", "bun-workspaces", "envoy", "edge-envoy", "egctl", "bun-image", runtimeProgramDependency:
				set[capability] = true
			case "cross-language-integration":
				set["bun-workspaces"] = true
			}
		}
	}
	dependencies := make([]string, 0, len(set))
	for dependency := range set {
		dependencies = append(dependencies, dependency)
	}
	sort.Strings(dependencies)
	return dependencies
}

// goPackageListings keeps one package listing per absolute module root for the
// life of the process. A process plans a tree it does not edit, so the listing
// stays current; failed listings are not kept, and callers receive copies.
var goPackageListings = struct {
	sync.Mutex
	byRoot map[string][]listedPackage
}{byRoot: map[string][]listedPackage{}}

func listGoPackages(ctx context.Context, root string) ([]listedPackage, error) {
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	goPackageListings.Lock()
	defer goPackageListings.Unlock()
	packages, ok := goPackageListings.byRoot[absolute]
	if !ok {
		packages, err = readGoPackages(ctx, absolute)
		if err != nil {
			return nil, err
		}
		goPackageListings.byRoot[absolute] = packages
	}
	copies := make([]listedPackage, len(packages))
	for index, pkg := range packages {
		pkg.GoFiles = slices.Clone(pkg.GoFiles)
		pkg.TestGoFiles = slices.Clone(pkg.TestGoFiles)
		pkg.XTestGoFiles = slices.Clone(pkg.XTestGoFiles)
		copies[index] = pkg
	}
	return copies, nil
}

func readGoPackages(ctx context.Context, root string) ([]listedPackage, error) {
	command := exec.CommandContext(ctx, "go", "list", "-json", "./...")
	command.Dir = root
	output, err := commandStdout(command)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	var packages []listedPackage
	for {
		var pkg listedPackage
		if err := decoder.Decode(&pkg); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		packages = append(packages, pkg)
	}
	sort.Slice(packages, func(a, b int) bool { return packages[a].ImportPath < packages[b].ImportPath })
	return packages, nil
}

func allGoRunnables(pkg listedPackage) ([]string, error) {
	files := append(append([]string{}, pkg.TestGoFiles...), pkg.XTestGoFiles...)
	set := map[string]bool{}
	for _, name := range files {
		path := filepath.Join(pkg.Dir, name)
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return nil, err
		}
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if ok && function.Recv == nil && isGoRunnable(function.Name.Name) && !isGoTestMain(function) {
				set[function.Name.Name] = true
			}
		}
	}
	result := make([]string, 0, len(set))
	for name := range set {
		result = append(result, name)
	}
	sort.Strings(result)
	return result, nil
}

func noInfrastructureTests(pkg listedPackage) ([]string, []Exclusion, error) {
	inventory, err := LoadInventory()
	if err != nil {
		return nil, nil, err
	}
	return classifyGoTests(pkg, inventory.GoTests)
}

// transportDockerConstructors start containers through testinfra Docker
// resources, so a test calling one cannot run in the infrastructure-free
// profile even when its inventory declaration is missing.
var transportDockerConstructors = map[string]bool{"NewRuntimePair": true, "NewRuntimeWithoutInitialCredentials": true, "NewMinIO": true, "NewPostgreSQL": true}

func classifyGoTests(pkg listedPackage, contracts []GoTest) ([]string, []Exclusion, error) {
	declared := map[string][]string{}
	for _, contract := range contracts {
		if contract.Package == pkg.ImportPath {
			declared[contract.Name] = contract.Dependencies
		}
	}
	files := append(append(append([]string{}, pkg.GoFiles...), pkg.TestGoFiles...), pkg.XTestGoFiles...)
	functions := map[string]*testFunction{}
	for _, name := range files {
		path := filepath.Join(pkg.Dir, name)
		// Paths come from go list for packages inside the repository.
		//nolint:gosec
		body, err := os.ReadFile(path)
		if err != nil {
			return nil, nil, err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, body, 0)
		if err != nil {
			return nil, nil, err
		}
		infrastructureImports := map[string]string{}
		commandImports := map[string]bool{}
		transportImports := map[string]bool{}
		for _, spec := range file.Imports {
			importPath, _ := strconv.Unquote(spec.Path.Value)
			if importPath == "github.com/tetral-ai/tetral/internal/storage/storagetest" {
				name := "storagetest"
				if spec.Name != nil {
					name = spec.Name.Name
				}
				infrastructureImports[name] = "postgresql"
			}
			if importPath == "github.com/tetral-ai/tetral/integration/transporttest" {
				name := "transporttest"
				if spec.Name != nil {
					name = spec.Name.Name
				}
				transportImports[name] = true
			}
			if importPath == "os/exec" {
				name := "exec"
				if spec.Name != nil {
					name = spec.Name.Name
				}
				commandImports[name] = true
			}
		}
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			item := &testFunction{name: function.Name.Name, testMain: isGoTestMain(function)}
			if dependencies, ok := declared[item.name]; ok && function.Recv == nil {
				for _, dependency := range dependencies {
					item.requireCapability(dependency, "declared in the Go test inventory")
				}
				functions[item.name] = item
				delete(declared, item.name)
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if identifier, ok := node.(*ast.Ident); ok {
					item.calls = append(item.calls, identifier.Name)
					if identifier.Name == "EnvTestDatabaseURL" {
						item.requireCapability("postgresql", "uses the PostgreSQL test database contract")
					}
				}
				literal, ok := node.(*ast.BasicLit)
				if ok && literal.Kind == token.STRING {
					value, _ := strconv.Unquote(literal.Value)
					markInfrastructureCapability(item, value)
				}
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
					if identifier, ok := selector.X.(*ast.Ident); ok {
						if capability := infrastructureImports[identifier.Name]; capability != "" {
							item.requireCapability(capability, "calls the repository PostgreSQL test helper")
						}
						if transportImports[identifier.Name] && transportDockerConstructors[selector.Sel.Name] {
							item.requireCapability("docker", "starts a transporttest Docker fixture")
						}
						if commandImports[identifier.Name] && (selector.Sel.Name == "Command" || selector.Sel.Name == "CommandContext" || selector.Sel.Name == "LookPath") {
							argument := 0
							if selector.Sel.Name == "CommandContext" {
								argument = 1
							}
							if argument < len(call.Args) {
								if literal, ok := call.Args[argument].(*ast.BasicLit); ok && literal.Kind == token.STRING {
									value, _ := strconv.Unquote(literal.Value)
									if value == "bun" {
										item.requireCapability("bun-workspaces", "executes a repository Bun composition fixture")
									}
								}
							}
						}
					}
				}
				return true
			})
			functions[item.name] = item
		}
	}
	for name := range declared {
		return nil, nil, fmt.Errorf("declared Go test %q is absent from package %q", name, pkg.ImportPath)
	}
	changed := true
	for changed {
		changed = false
		for _, function := range functions {
			for _, call := range function.calls {
				if call == "startDependenciesWith" || call == "markInfrastructureCapability" {
					continue
				}
				if called := functions[call]; called != nil && called.infrastructure {
					for capability := range called.capabilities {
						if function.requireCapability(capability, "calls "+called.name+", which requires "+capability) {
							changed = true
						}
					}
				}
			}
		}
	}
	var tests []string
	var excluded []Exclusion
	for name, function := range functions {
		if !isGoRunnable(name) || function.testMain {
			continue
		}
		if function.infrastructure {
			excluded = append(excluded, Exclusion{Runnable: name, Capability: defaultCapability(function.capability), Capabilities: function.sortedCapabilities(), Disposition: "not-applicable", Reason: defaultReason(function.reason)})
		} else {
			tests = append(tests, name)
		}
	}
	sort.Strings(tests)
	sort.Slice(excluded, func(a, b int) bool { return excluded[a].Runnable < excluded[b].Runnable })
	return tests, excluded, nil
}

// Capabilities accumulate so one required dependency cannot erase another.
func (function *testFunction) requireCapability(capability, reason string) bool {
	if function.capabilities == nil {
		function.capabilities = map[string]bool{}
	}
	if function.capabilities[capability] {
		return false
	}
	function.capabilities[capability] = true
	function.infrastructure = true
	// Root requirements govern delegation; all capabilities contribute dependencies.
	primary := function.sortedCapabilities()[0]
	if function.capabilities["root-linux"] {
		primary = "root-linux"
	}
	if primary == capability {
		function.capability = primary
		function.reason = reason
	}
	return true
}

func (function *testFunction) sortedCapabilities() []string {
	capabilities := make([]string, 0, len(function.capabilities))
	for capability := range function.capabilities {
		capabilities = append(capabilities, capability)
	}
	sort.Strings(capabilities)
	return capabilities
}

func markInfrastructureCapability(function *testFunction, value string) {
	capability := ""
	switch {
	case strings.Contains(value, "TETRAL_TEST_DATABASE_URL"):
		capability = "postgresql"
	case strings.Contains(value, "TETRAL_TEST_MINIO_"):
		capability = "minio"
	case strings.Contains(value, "TETRAL_TEST_DOCKER_AVAILABLE"):
		capability = "docker"
	case strings.Contains(value, "TETRAL_RUN_GO_BUN_GRPC_INTEROP"):
		capability = "cross-language-integration"
	case strings.Contains(strings.ToLower(value), "root ci lane"), strings.Contains(strings.ToLower(value), "production root helper"):
		capability = "root-linux"
	}
	if capability != "" {
		function.requireCapability(capability, "requires "+capability)
	}
}

func isGoRunnable(name string) bool {
	return strings.HasPrefix(name, "Test") || strings.HasPrefix(name, "Example") || strings.HasPrefix(name, "Fuzz")
}

// TestMain(*testing.M) wraps the test executable and emits no test event.
// TestMain(*testing.T), however, is an ordinary runnable in Go's test loader.
func isGoTestMain(function *ast.FuncDecl) bool {
	if function.Name.Name != "TestMain" || function.Type.Params == nil || len(function.Type.Params.List) != 1 {
		return false
	}
	pointer, ok := function.Type.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch value := pointer.X.(type) {
	case *ast.SelectorExpr:
		return value.Sel.Name == "M"
	case *ast.Ident:
		return value.Name == "M"
	default:
		return false
	}
}

func defaultCapability(value string) string {
	if value == "" {
		return "conditional-native-capability"
	}
	return value
}

func defaultReason(value string) string {
	if value == "" {
		return "contains a conditional native skip without a repository capability declaration"
	}
	return value
}
