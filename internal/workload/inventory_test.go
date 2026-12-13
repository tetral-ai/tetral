package workload

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

var observabilityTableRoots = []string{"internal", "services", "cmd"}

var unbuiltFolders = map[string]bool{"node_modules": true, "target": true, "dist": true}

func loadObservabilityTables(t *testing.T, root string) map[string]*Declarations {
	t.Helper()
	tables := map[string]*Declarations{}
	for _, top := range observabilityTableRoots {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && unbuiltFolders[entry.Name()] {
				return filepath.SkipDir
			}
			if entry.IsDir() || entry.Name() != "observability.json" {
				return nil
			}
			data, err := os.ReadFile(path) //nolint:gosec
			if err != nil {
				return err
			}
			table, err := ParseDeclarations(data)
			if err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			if _, seen := tables[table.Service]; seen {
				return fmt.Errorf("%s declares service %s a second time", path, table.Service)
			}
			tables[table.Service] = table
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return tables
}

func observabilityRuleViolations(tables map[string]*Declarations) []string {
	var differences []string
	differ := func(format string, args ...any) { differences = append(differences, fmt.Sprintf(format, args...)) }
	services := map[string]bool{}
	for service := range tables {
		services[service] = true
	}
	for _, service := range sortedKeys(services) {
		table := tables[service]
		for _, name := range sortedKeys(keysOf(table.Events)) {
			event := table.Events[name]
			for _, field := range sortedKeys(keysOf(event.Fields)) {
				if !approvedDiagnosticField(field) {
					differ("%s: event %s field %s is not in the shared field allowlist", service, name, field)
				}
			}

			carriesTuple := event.Level == "ERROR" || len(event.Errors) > 0
			for _, field := range errorTupleFields {
				_, declared := event.Fields[field]
				carriesTuple = carriesTuple || declared
			}
			for _, field := range errorTupleFields {
				if _, declared := event.Fields[field]; carriesTuple && !declared {
					differ("%s: event %s carries the error tuple but does not declare %s", service, name, field)
				}
			}
		}
		for name, metric := range table.Metrics {
			if metric.Type == "histogram" && strings.HasSuffix(name, "_seconds") {
				var named string
				if json.Unmarshal(metric.Buckets, &named) != nil || (named != "request" && named != "long") {
					differ("%s: duration histogram %s uses buckets %s, neither the request nor the long-operation set", service, name, metric.Buckets)
				}
			}
			if point, queued := strings.CutSuffix(name, "_queued"); queued {
				for _, sibling := range []string{point + "_oldest_queued_seconds", point + "_queue_wait_seconds"} {
					if _, ok := table.Metrics[sibling]; !ok {
						differ("%s: %s has no %s", service, name, sibling)
					}
				}
			}
		}
	}
	return differences
}

var errorTupleFields = []string{"error.class", "error.code", "error.message_safe"}

func keysOf[T any](values map[string]T) map[string]bool {
	keys := map[string]bool{}
	for key := range values {
		keys[key] = true
	}
	return keys
}

func sortedKeys(values map[string]bool) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func TestObservabilityTablesKeepTheSharedRules(t *testing.T) {
	tables := loadObservabilityTables(t, filepath.Clean("../.."))
	for _, violation := range observabilityRuleViolations(tables) {
		t.Error(violation)
	}
	for _, service := range []string{"workload", "ts-observability", "rs-observability", "tetral-server", "entry", "agent-controller", "agent-runtime", "script-host", "gateway"} {
		if _, found := tables[service]; !found {
			t.Errorf("found no observability table of %s", service)
		}
	}
}

func TestObservabilityRulesRejectEachKindOfDrift(t *testing.T) {
	root := filepath.Clean("../..")
	firstEvent := func(table *Declarations) string { return sortedKeys(keysOf(table.Events))[0] }
	for _, test := range []struct {
		name  string
		drift func(map[string]*Declarations)
	}{
		{"duration histogram outside the request and long-operation bucket sets", func(tables map[string]*Declarations) {
			tables["workload"].Metrics["drifted_duration_seconds"] = MetricDeclaration{Type: "histogram", Audience: "operators", Labels: map[string]json.RawMessage{}, Buckets: json.RawMessage(`[0.001,0.01,1]`)}
		}},
		{"event field outside the shared allowlist", func(tables map[string]*Declarations) {
			name := firstEvent(tables["workload"])
			event := tables["workload"].Events[name]
			fields := map[string]string{"drifted.field": "string"}
			for field, kind := range event.Fields {
				fields[field] = kind
			}
			event.Fields = fields
			tables["workload"].Events[name] = event
		}},
		{"error code declared without the error fields", func(tables map[string]*Declarations) {
			tables["workload"].Events["drifted.event"] = EventDeclaration{Level: "INFO", LogType: "app", Audience: "operators", Fields: map[string]string{"operation": "string"}, Errors: map[string]ErrorDeclaration{"drifted": {Class: "drifted", MessageSafe: "drifted"}}}
		}},
		{"queued family without its siblings", func(tables map[string]*Declarations) {
			tables["workload"].Metrics["drifted_queued"] = MetricDeclaration{Type: "gauge", Audience: "operators", Labels: map[string]json.RawMessage{}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			tables := loadObservabilityTables(t, root)
			if violations := observabilityRuleViolations(tables); len(violations) != 0 {
				t.Fatalf("clean repository already breaks a rule: %v", violations)
			}
			test.drift(tables)
			if violations := observabilityRuleViolations(tables); len(violations) == 0 {
				t.Fatal("the drift went unnoticed")
			}
		})
	}
}

func TestLibraryBucketSetsAreTheRequestAndLongOperationSets(t *testing.T) {
	if !slices.Equal(RequestDurationBuckets, []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}) ||
		!slices.Equal(LongOperationDurationBuckets, []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800}) {
		t.Fatalf("bucket sets drifted: %v %v", RequestDurationBuckets, LongOperationDurationBuckets)
	}
}
