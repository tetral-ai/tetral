package static

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestFinalArchitectureGRPCAndProtobufImportsAreConfined(t *testing.T) {
	engineRoot := finalArchitectureEngineRoot(t)
	var violations []string
	err := filepath.WalkDir(engineRoot, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return finalArchitectureSkipDir(engineRoot, path, entry)
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel := finalArchitectureRel(t, engineRoot, path)
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imported := range file.Imports {
			value := strings.Trim(imported.Path.Value, `"`)
			if finalArchitectureIsGRPCOrProtobufImport(value) && !finalArchitectureAllowsGRPCOrProtobuf(filepath.ToSlash(filepath.Dir(rel)), value) {
				violations = append(violations, rel+" imports "+value)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan gRPC/protobuf imports: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("gRPC/protobuf imports outside allowed internal surfaces:\n%s", strings.Join(violations, "\n"))
	}
}

//nolint:staticcheck
func constantGoString(expression ast.Expr, resolving map[*ast.Object]bool) (string, bool) {
	switch value := expression.(type) {
	case *ast.BasicLit:
		if value.Kind != token.STRING {
			return "", false
		}
		decoded, err := strconv.Unquote(value.Value)
		return decoded, err == nil
	case *ast.BinaryExpr:
		if value.Op != token.ADD {
			return "", false
		}
		left, leftOK := constantGoString(value.X, resolving)
		right, rightOK := constantGoString(value.Y, resolving)
		return left + right, leftOK && rightOK
	case *ast.ParenExpr:
		return constantGoString(value.X, resolving)
	case *ast.Ident:
		object := value.Obj
		if object == nil || object.Kind != ast.Con {
			return "", false
		}
		if resolving == nil {
			resolving = map[*ast.Object]bool{}
		}
		if resolving[object] {
			return "", false
		}
		declaration, ok := object.Decl.(*ast.ValueSpec)
		if !ok {
			return "", false
		}
		index := -1
		for candidateIndex, name := range declaration.Names {
			if name.Obj == object {
				index = candidateIndex
				break
			}
		}
		if index < 0 || index >= len(declaration.Values) {
			return "", false
		}
		resolving[object] = true
		result, resolved := constantGoString(declaration.Values[index], resolving)
		delete(resolving, object)
		return result, resolved
	default:
		return "", false
	}
}

func TestProductionCodeDoesNotUseStandardLibraryPrintLogging(t *testing.T) {
	violations, err := printLoggingViolations(finalArchitectureEngineRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, violation := range violations {
		t.Error(violation)
	}
}

func TestPrintLoggingGuardNamesTheFileAndLineOfEachViolation(t *testing.T) {
	slogCalls := []string{"Debug", "Info", "Warn", "Error", "DebugContext", "InfoContext", "WarnContext", "ErrorContext", "Log", "LogAttrs", "New", "NewTextHandler", "SetDefault"}
	records := "package api\n\nimport \"log/slog\"\n\nfunc record() {\n"
	var want []string
	for i, name := range slogCalls {
		records += "\tslog." + name + "(nil)\n"
		want = append(want, fmt.Sprintf("services/entry/api/record.go:%d calls slog.%s; record through internal/workload", 6+i, name))
	}
	records += "}\n"
	root := t.TempDir()
	for rel, body := range map[string]string{
		"services/entry/api/record.go":        records,
		"services/entry/api/handler.go":       "package api\n\nimport logging \"log/slog\"\n\nvar handler = logging.NewJSONHandler(nil, nil)\n",
		"internal/workload/owner.go":          "package workload\n\nimport (\n\t\"fmt\"\n\t\"log/slog\"\n)\n\nfunc install() {\n\tslog.SetDefault(nil)\n\tfmt.Println(\"installed\")\n}\n",
		"integration/harness.go":              "package integration\n\nimport (\n\t\"fmt\"\n\t\"log/slog\"\n)\n\nfunc trace() {\n\tslog.Info(\"harness\")\n\tfmt.Println(\"harness\")\n}\n",
		"services/entry/print.go":             "package entry\n\nimport \"fmt\"\n\nfunc report() {\n\tfmt.Print(\"a\")\n\tfmt.Printf(\"%s\", \"b\")\n\tfmt.Println(\"done\")\n}\n",
		"internal/testinfra/cmd/tool/main.go": "package main\n\nimport (\n\t\"fmt\"\n\t\"log/slog\"\n)\n\nfunc main() {\n\tfmt.Println(\"plan\")\n\tslog.Info(\"plan\")\n}\n",

		"services/entry/auth/log.go":           "package auth\n\nimport std \"log\"\n\n// log.Printf(\"prose\") and fmt.Fprintln(os.Stderr) are named here only.\nfunc fail() {\n\tstd.Printf(\"a\")\n\tstd.Fatalf(\"b\")\n}\n",
		"services/entry/auth/cmd/auth/main.go": "package main\n\nimport (\n\t\"fmt\"\n\t\"os\"\n)\n\nfunc main() {\n\tfmt.Fprintln(os.Stderr, \"failed\")\n\tfmt.Fprintln(os.Stdout, \"result\")\n}\n",
		"services/entry/auth/render.go":        "package auth\n\nimport (\n\t\"fmt\"\n\t\"os\"\n)\n\nfunc render() {\n\tfmt.Fprintln(os.Stderr, \"outside a command\")\n}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	violations, err := printLoggingViolations(root)
	if err != nil {
		t.Fatal(err)
	}
	want = append(want,
		"services/entry/api/handler.go:5 calls slog.NewJSONHandler; record through internal/workload",
		"integration/harness.go:10 calls fmt.Println; record through internal/workload",
		"internal/workload/owner.go:10 calls fmt.Println; record through internal/workload",
		"internal/testinfra/cmd/tool/main.go:10 calls slog.Info; record through internal/workload",
		"services/entry/print.go:6 calls fmt.Print; record through internal/workload",
		"services/entry/print.go:7 calls fmt.Printf; record through internal/workload",
		"services/entry/print.go:8 calls fmt.Println; record through internal/workload",
		"services/entry/auth/log.go:7 calls log.Printf; record through internal/workload",
		"services/entry/auth/log.go:8 calls log.Fatalf; record through internal/workload",
		"services/entry/auth/cmd/auth/main.go:9 calls fmt.Fprintln on os.Stderr; record through internal/workload",
	)
	slices.Sort(violations)
	slices.Sort(want)
	if !slices.Equal(violations, want) {
		t.Fatalf("violations = %q; want %q", violations, want)
	}
}

func printLoggingViolations(engineRoot string) ([]string, error) {
	calls := map[string]*regexp.Regexp{
		"log/slog": regexp.MustCompile(`^(Debug|Info|Warn|Error|DebugContext|InfoContext|WarnContext|ErrorContext|Log|LogAttrs|New|New[A-Za-z]*Handler|SetDefault)$`),
		"log":      regexp.MustCompile(`^(Print|Fatal|Panic)(f|ln)?$`),
		"fmt":      regexp.MustCompile(`^Print(f|ln)?$`),
	}
	standardErrorPrint := regexp.MustCompile(`^Fprint(f|ln)?$`)
	var violations []string
	err := filepath.WalkDir(engineRoot, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(engineRoot, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			return finalArchitectureSkipDir(engineRoot, path, entry)
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		checked := map[string]bool{
			"log/slog": !strings.HasPrefix(rel, "internal/workload/") && !strings.HasPrefix(rel, "integration/"),
			"log":      true,
			"fmt":      !strings.HasPrefix(rel, "internal/testinfra/"),
		}
		tool := strings.HasPrefix(rel, "internal/testinfra/cmd/") || strings.HasPrefix(rel, "cmd/tetral-server/")
		command := !tool && (strings.Contains(rel, "/cmd/") || strings.HasPrefix(rel, "cmd/") || strings.HasPrefix(rel, "internal/workload/"))
		fileSet := token.NewFileSet()
		file, err := parser.ParseFile(fileSet, path, nil, 0)
		if err != nil {
			return err
		}
		importNames := map[string]string{}
		for _, imported := range file.Imports {
			importPath := strings.Trim(imported.Path.Value, `"`)
			name := filepath.Base(importPath)
			if imported.Name != nil {
				name = imported.Name.Name
			}
			importNames[name] = importPath
		}
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			receiver, ok := selector.X.(*ast.Ident)
			if !ok {
				return true
			}
			imported := importNames[receiver.Name]
			line := fileSet.Position(call.Pos()).Line
			if checked[imported] && calls[imported].MatchString(selector.Sel.Name) {
				violations = append(violations, fmt.Sprintf("%s:%d calls %s.%s; record through internal/workload", rel, line, filepath.Base(imported), selector.Sel.Name))
			}
			if command && imported == "fmt" && standardErrorPrint.MatchString(selector.Sel.Name) && len(call.Args) > 0 {
				if writer, ok := call.Args[0].(*ast.SelectorExpr); ok && writer.Sel.Name == "Stderr" {
					if owner, ok := writer.X.(*ast.Ident); ok && importNames[owner.Name] == "os" {
						violations = append(violations, fmt.Sprintf("%s:%d calls fmt.%s on os.Stderr; record through internal/workload", rel, line, selector.Sel.Name))
					}
				}
			}
			return true
		})
		return nil
	})
	return violations, err
}

func finalArchitectureEngineRoot(t *testing.T) string {
	t.Helper()
	return filepath.Clean("../..")
}

func finalArchitectureRel(t *testing.T, root string, path string) string {
	t.Helper()
	rel, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatalf("rel %s: %v", path, err)
	}
	return filepath.ToSlash(rel)
}

func finalArchitectureSkipDir(root, path string, entry os.DirEntry) error {
	switch entry.Name() {
	case ".git", ".wrangler", "dist", "node_modules", "vendor":
		return filepath.SkipDir
	}
	if rel, err := filepath.Rel(root, path); err == nil && filepath.ToSlash(rel) == "cli" {
		return filepath.SkipDir
	}
	return nil
}

func finalArchitectureIsGRPCOrProtobufImport(importPath string) bool {
	return strings.HasPrefix(importPath, "google.golang.org/grpc") ||
		strings.HasPrefix(importPath, "google.golang.org/protobuf")
}

func finalArchitectureAllowsGRPCOrProtobuf(directory, importPath string) bool {
	for _, owner := range []string{
		"services",
		"internal/gen",
		"internal/deliverystore",
		"internal/internalgrpc",
		"internal/runtimeapistore",
		"internal/runtimecontrol",
		"internal/transportsecurity",
		"integration/transporttest",
	} {
		if directory == owner || strings.HasPrefix(directory, owner+"/") {
			return true
		}
	}
	return false
}
