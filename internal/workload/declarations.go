package workload

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
)

type Declarations struct {
	Service    string                          `json:"service"`
	Events     map[string]EventDeclaration     `json:"events"`
	Operations map[string]OperationDeclaration `json:"operations"`
	Metrics    map[string]MetricDeclaration    `json:"metrics"`
	Spans      map[string]SpanDeclaration      `json:"spans"`
}

type EventDeclaration struct {
	Level    string                      `json:"level"`
	LogType  string                      `json:"log_type"`
	Audience string                      `json:"audience"`
	Burst    *int                        `json:"burst,omitempty"`
	Fields   map[string]string           `json:"fields"`
	Errors   map[string]ErrorDeclaration `json:"errors,omitempty"`
}

type ErrorDeclaration struct {
	Class       string `json:"class"`
	MessageSafe string `json:"message_safe"`
	Cause       bool   `json:"cause,omitempty"`
	NoCause     string `json:"no_cause,omitempty"`
}

var NoCauseSources = []string{"command_output", "tool_output", "mcp_server_response", "model_response", "cli_report", "panic_message"}

type OperationDeclaration struct {
	Long   bool     `json:"long"`
	Errors []string `json:"errors,omitempty"`
}

type MetricDeclaration struct {
	Type     string                     `json:"type"`
	Audience string                     `json:"audience"`
	Labels   map[string]json.RawMessage `json:"labels"`
	Buckets  json.RawMessage            `json:"buckets,omitempty"`
}

type SpanDeclaration struct {
	Attributes []string `json:"attributes"`
}

//go:embed observability.json
var libraryDeclarationsJSON []byte

var LibraryDeclarations = mustParseDeclarations(libraryDeclarationsJSON)

var declarationRegistry = struct {
	sync.RWMutex
	tables map[string]*Declarations
}{tables: map[string]*Declarations{}}

func RegisterDeclarations(service string, data []byte) {
	table := mustParseDeclarations(data)
	if table.Service != service {
		panic("workload: observability table for " + strconv.Quote(service) + " names service " + strconv.Quote(table.Service))
	}
	for name := range table.Events {
		if _, shared := LibraryDeclarations.Events[name]; shared {
			panic("workload: service " + service + " redeclares library event " + name)
		}
	}
	for name := range table.Operations {
		if _, shared := LibraryDeclarations.Operations[name]; shared {
			panic("workload: service " + service + " redeclares library operation " + name)
		}
	}
	declarationRegistry.Lock()
	defer declarationRegistry.Unlock()
	declarationRegistry.tables[service] = table
}

func RegisteredDeclarations(service string) *Declarations {
	declarationRegistry.RLock()
	defer declarationRegistry.RUnlock()
	return declarationRegistry.tables[service]
}

func ParseDeclarations(data []byte) (*Declarations, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var table Declarations
	if err := decoder.Decode(&table); err != nil {
		return nil, err
	}
	if table.Service == "" {
		return nil, fmt.Errorf("observability table has no service")
	}
	for name, event := range table.Events {
		if safeDiagnosticEvent(name) != name {
			return nil, fmt.Errorf("event %q is not a valid event name", name)
		}
		if !slices.Contains([]string{"DEBUG", "INFO", "WARN", "ERROR"}, event.Level) {
			return nil, fmt.Errorf("event %q has level %q", name, event.Level)
		}
		if event.LogType != "app" && event.LogType != "audit" {
			return nil, fmt.Errorf("event %q has log_type %q", name, event.LogType)
		}
		if !validAudience(event.Audience) {
			return nil, fmt.Errorf("event %q has audience %q", name, event.Audience)
		}
		if event.Burst != nil && (*event.Burst < 1 || *event.Burst > 1000) {
			return nil, fmt.Errorf("event %q declares a burst outside 1 to 1000", name)
		}
		for field, kind := range event.Fields {
			if !slices.Contains([]string{"string", "integer", "number", "boolean"}, kind) {
				return nil, fmt.Errorf("event %q field %q has type %q", name, field, kind)
			}
		}
		for code, declared := range event.Errors {
			if code == "" || declared.Class == "" || declared.MessageSafe == "" {
				return nil, fmt.Errorf("event %q has an incomplete error %q", name, code)
			}
			if declared.Cause == (declared.NoCause != "") {
				return nil, fmt.Errorf("event %q error %q declares neither or both of cause and no_cause", name, code)
			}
			if declared.NoCause != "" && !slices.Contains(NoCauseSources, declared.NoCause) {
				return nil, fmt.Errorf("event %q error %q names no_cause source %q", name, code, declared.NoCause)
			}
		}
	}
	for name, metric := range table.Metrics {
		if !slices.Contains([]string{"counter", "gauge", "histogram", "summary"}, metric.Type) {
			return nil, fmt.Errorf("metric %q has type %q", name, metric.Type)
		}
		if !validAudience(metric.Audience) {
			return nil, fmt.Errorf("metric %q has audience %q", name, metric.Audience)
		}
		if (metric.Type == "histogram") != (len(metric.Buckets) > 0) {
			return nil, fmt.Errorf("metric %q: only a histogram declares buckets", name)
		}
		if metric.Type == "histogram" {
			if _, err := declaredBuckets(metric.Buckets); err != nil {
				return nil, fmt.Errorf("metric %q: %w", name, err)
			}
		}
		for label, raw := range metric.Labels {
			if _, err := declaredLabelValues(raw); err != nil {
				return nil, fmt.Errorf("metric %q label %q: %w", name, label, err)
			}
		}
	}
	return &table, nil
}

func validAudience(audience string) bool {
	return audience == "operators" || audience == "benchmarks" || audience == "developers"
}

func mustParseDeclarations(data []byte) *Declarations {
	table, err := ParseDeclarations(data)
	if err != nil {
		panic("workload: invalid observability table: " + err.Error())
	}
	return table
}

func eventDeclared(service, event string) bool {
	if _, ok := LibraryDeclarations.Events[event]; ok {
		return true
	}
	table := RegisteredDeclarations(service)
	if table == nil {
		return true
	}
	_, ok := table.Events[event]
	return ok
}

func lookupEvent(service, event string) (EventDeclaration, bool) {
	if declared, ok := LibraryDeclarations.Events[event]; ok {
		return declared, true
	}
	if table := RegisteredDeclarations(service); table != nil {
		declared, ok := table.Events[event]
		return declared, ok
	}
	return EventDeclaration{}, false
}

func lookupOperation(service, operation string) (OperationDeclaration, bool) {
	if declared, ok := LibraryDeclarations.Operations[operation]; ok {
		return declared, true
	}
	declarationRegistry.RLock()
	defer declarationRegistry.RUnlock()
	if table := declarationRegistry.tables[service]; table != nil {
		declared, ok := table.Operations[operation]
		return declared, ok
	}
	for _, table := range declarationRegistry.tables {
		if declared, ok := table.Operations[operation]; ok {
			return declared, true
		}
	}
	return OperationDeclaration{}, false
}

func lookupMetric(service, name string) (MetricDeclaration, bool) {
	if declared, ok := LibraryDeclarations.Metrics[name]; ok {
		return declared, true
	}
	declarationRegistry.RLock()
	defer declarationRegistry.RUnlock()
	if table := declarationRegistry.tables[service]; table != nil {
		declared, ok := table.Metrics[name]
		return declared, ok
	}
	for _, table := range declarationRegistry.tables {
		if declared, ok := table.Metrics[name]; ok {
			return declared, true
		}
	}
	return MetricDeclaration{}, false
}

func declaredLabelValues(raw json.RawMessage) ([]string, error) {
	var domain string
	if json.Unmarshal(raw, &domain) == nil {
		return nil, nil
	}
	var values []string
	if err := json.Unmarshal(raw, &values); err != nil || len(values) == 0 {
		return nil, fmt.Errorf("labels list values or name a domain")
	}
	return values, nil
}

func declaredBuckets(raw json.RawMessage) ([]float64, error) {
	var set string
	if json.Unmarshal(raw, &set) == nil {
		switch set {
		case "request":
			return RequestDurationBuckets, nil
		case "long":
			return LongOperationDurationBuckets, nil
		}
		return nil, fmt.Errorf("bucket set %q is neither request nor long", set)
	}
	var bounds []float64
	if err := json.Unmarshal(raw, &bounds); err != nil || len(bounds) == 0 || !slices.IsSorted(bounds) {
		return nil, fmt.Errorf("buckets are request, long or an ascending list")
	}
	return bounds, nil
}

var failOnUndeclared = testing.Testing()

func undeclared(kind, name string) {
	if failOnUndeclared {
		panic("workload: undeclared " + kind + " " + strconv.Quote(name) + "; declare it in the service's observability.json")
	}
}
