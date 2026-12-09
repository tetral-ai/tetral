package api

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// CoverageFileEnv names the file a test's developer client appends each
// Checked line to.
const CoverageFileEnv = "TETRAL_API_COVERAGE_FILE"

// Checked is one thing a developer client held to the file: an answer of
// Status to Operation, with its error type when it is an error answer, or a
// stream event of Operation.
type Checked struct {
	Operation string `json:"operation"`
	Status    string `json:"status"`
	Error     string `json:"error"`
	Event     string `json:"event"`
}

// The three kinds of thing Engine's full suite must check.
const (
	kindOperation = "operation"
	kindError     = "error type"
	kindEvent     = "stream event"
)

type declaration struct {
	names   names[bool]
	streams map[string][]string
}

func (d declaration) reaches(c Checked) [][2]string {
	switch {
	case c.Event != "":
		return [][2]string{{kindEvent, c.Event}, {kindOperation, c.Operation}}
	case c.Error != "":
		return [][2]string{{kindError, c.Error}}
	case strings.HasPrefix(c.Status, "2") && d.streams[c.Operation] == nil:
		return [][2]string{{kindOperation, c.Operation}}
	}
	return nil
}

// Required lists what Engine's full suite must check: a success answer of
// every operation, an event on every stream, every declared error type on
// some operation and every declared stream event on some stream, less the
// list of the unreachable.
func Required() ([]Checked, error) {
	declared, unreachable, err := read()
	if err != nil {
		return nil, err
	}
	listed := func(kind, name string) bool {
		_, ok := unreachable[kind][name]
		return ok
	}
	var required []Checked
	onAStream := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(declared.names[kindOperation])) {
		switch events := declared.streams[name]; {
		case listed(kindOperation, name):
		case events == nil:
			required = append(required, Checked{Operation: name, Status: "200"})
		default:
			event := events[0]
			for _, candidate := range events {
				if !onAStream[candidate] && !listed(kindEvent, candidate) {
					event = candidate
					break
				}
			}
			onAStream[event] = true
			required = append(required, Checked{Operation: name, Event: event})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(declared.names[kindError])) {
		if !listed(kindError, name) {
			required = append(required, Checked{Status: "400", Error: name})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(declared.names[kindEvent])) {
		if !onAStream[name] && !listed(kindEvent, name) {
			for _, stream := range slices.Sorted(maps.Keys(declared.streams)) {
				if slices.Contains(declared.streams[stream], name) {
					required = append(required, Checked{Operation: stream, Event: name})
					break
				}
			}
		}
	}
	return required, nil
}

// Unreached compares what Engine's full suite checked with the file. It
// lists everything Required that was not checked, and every entry of the
// list of the unreachable that was checked after all, names nothing the file
// declares or gives no reason.
func Unreached(checked []Checked) ([]string, error) {
	declared, unreachable, err := read()
	if err != nil {
		return nil, err
	}
	return unreached(declared, unreachable, checked), nil
}

// names maps each kind to its names, with a value per name.
type names[V any] map[string]map[string]V

func read() (declaration, names[string], error) {
	sources := map[string][]byte{}
	for _, name := range []string{File, Unreachable} {
		data, err := Files.ReadFile(name)
		if err != nil {
			return declaration{}, nil, err
		}
		sources[name] = data
	}
	return parse(sources[File], sources[Unreachable])
}

func parse(openAPI, list []byte) (declaration, names[string], error) {
	var file struct {
		Paths map[string]map[string]struct {
			OperationID string `json:"operationId"`
			Responses   map[string]struct {
				ErrorTypes []string `json:"x-error-types"`
				Content    map[string]struct {
					Events map[string]json.RawMessage `json:"x-events"`
				} `json:"content"`
			} `json:"responses"`
		} `json:"paths"`
	}
	var listed struct {
		Operations, Errors, Events map[string]string
	}
	if err := json.Unmarshal(openAPI, &file); err != nil {
		return declaration{}, nil, fmt.Errorf("%s: %w", File, err)
	}
	if err := json.Unmarshal(list, &listed); err != nil {
		return declaration{}, nil, fmt.Errorf("%s: %w", Unreachable, err)
	}
	declared := declaration{names: names[bool]{kindOperation: {}, kindError: {}, kindEvent: {}}, streams: map[string][]string{}}
	for _, methods := range file.Paths {
		for _, operation := range methods {
			declared.names[kindOperation][operation.OperationID] = true
			for status, answer := range operation.Responses {
				for _, errorType := range answer.ErrorTypes {
					declared.names[kindError][errorType] = true
				}
				for _, content := range answer.Content {
					for event := range content.Events {
						declared.names[kindEvent][event] = true
						if strings.HasPrefix(status, "2") {
							declared.streams[operation.OperationID] = append(declared.streams[operation.OperationID], event)
						}
					}
				}
			}
			slices.Sort(declared.streams[operation.OperationID])
		}
	}
	return declared, names[string]{kindOperation: listed.Operations, kindError: listed.Errors, kindEvent: listed.Events}, nil
}

func unreached(declared declaration, unreachable names[string], checked []Checked) []string {
	reached := names[bool]{kindOperation: {}, kindError: {}, kindEvent: {}}
	for _, line := range checked {
		for _, name := range declared.reaches(line) {
			reached[name[0]][name[1]] = true
		}
	}
	missing := func(kind, name string) string {
		switch {
		case kind == kindOperation && declared.streams[name] != nil:
			return "an event on its stream"
		case kind == kindOperation:
			return "a success answer of it"
		case kind == kindError:
			return "an answer with it"
		}
		return "it on a stream"
	}
	var lines []string
	for kind := range declared.names {
		for _, name := range slices.Sorted(maps.Keys(declared.names[kind])) {
			if _, listed := unreachable[kind][name]; !listed && !reached[kind][name] {
				lines = append(lines, fmt.Sprintf("%s %s: no test checked %s", kind, name, missing(kind, name)))
			}
		}
		for _, name := range slices.Sorted(maps.Keys(unreachable[kind])) {
			switch {
			case !declared.names[kind][name]:
				lines = append(lines, fmt.Sprintf("%s %s: %s lists it and the file does not declare it", kind, name, Unreachable))
			case reached[kind][name]:
				lines = append(lines, fmt.Sprintf("%s %s: %s lists it and a test checked it", kind, name, Unreachable))
			case strings.TrimSpace(unreachable[kind][name]) == "":
				lines = append(lines, fmt.Sprintf("%s %s: %s gives no reason", kind, name, Unreachable))
			}
		}
	}
	slices.Sort(lines)
	return lines
}
