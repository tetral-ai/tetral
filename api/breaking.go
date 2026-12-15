package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
)

const ApprovedTransitions = "approved-transitions.json"

var (
	documentationKeys = []string{"description", "summary", "example", "examples", "title", "externalDocs", "deprecated"}
	nameHolders       = []string{"paths", "properties", "patternProperties", "schemas", "parameters", "responses", "headers", "requestBodies",
		"securitySchemes", "content", "callbacks", "links", "$defs", "x-events"}
	operationMethods = []string{"get", "put", "post", "delete", "patch", "head", "options", "trace"}
	digest           = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func BreakingChanges(base, head []byte) ([]string, error) {
	from, err := document(base)
	if err != nil {
		return nil, fmt.Errorf("the base file: %w", err)
	}
	to, err := document(head)
	if err != nil {
		return nil, fmt.Errorf("the changed file: %w", err)
	}
	var found []string
	compare(nil, from, to, &found)
	sort.Strings(found)
	return found, nil
}

func ApprovedTransition(approvals, base, head []byte) (string, bool, error) {
	var list struct {
		Transitions []struct {
			From   string `json:"from_sha256"`
			To     string `json:"to_sha256"`
			Reason string `json:"reason"`
		} `json:"transitions"`
	}
	decoder := json.NewDecoder(bytes.NewReader(approvals))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&list); err != nil {
		return "", false, fmt.Errorf("%s: %w", ApprovedTransitions, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return "", false, fmt.Errorf("%s holds more than one JSON value", ApprovedTransitions)
	}
	from, to := FileDigest(base), FileDigest(head)
	var reason string
	var approved bool
	for i, transition := range list.Transitions {
		if !digest.MatchString(transition.From) || !digest.MatchString(transition.To) || strings.TrimSpace(transition.Reason) == "" {
			return "", false, fmt.Errorf("%s: transition %d needs from_sha256 and to_sha256 of 64 lowercase hexadecimal characters and a reason", ApprovedTransitions, i)
		}
		if transition.From == from && transition.To == to {
			reason, approved = transition.Reason, true
		}
	}
	return reason, approved, nil
}

func FileDigest(file []byte) string {
	sum := sha256.Sum256(file)
	return hex.EncodeToString(sum[:])
}

func document(file []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(file))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("not JSON: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("more than one JSON value")
	}
	root, _ := value.(map[string]any)
	if _, versioned := root["openapi"].(string); !versioned {
		return nil, errors.New("no OpenAPI document: it names no openapi version")
	}
	if _, routed := root["paths"].(map[string]any); !routed {
		return nil, errors.New("no OpenAPI document: it holds no paths")
	}
	return root, nil
}

func namePositions(at []string) []bool {
	named := make([]bool, len(at))
	for i := 1; i < len(at); i++ {
		named[i] = !named[i-1] && slices.Contains(nameHolders, at[i-1]) && (at[i-1] != "paths" || i == 1)
	}
	return named
}

func documentation(at []string) bool {
	if len(at) > 0 && (at[0] == "info" || at[0] == "tags") {
		return true
	}
	named := namePositions(at)
	for i, segment := range at {
		if !named[i] && slices.Contains(documentationKeys, segment) {
			return true
		}
	}
	return false
}

func additive(at []string) bool {
	last := len(at) - 1
	if last < 1 || !namePositions(at)[last] {
		return last == 2 && at[0] == "paths" && slices.Contains(operationMethods, at[2])
	}
	switch at[last-1] {
	case "paths", "properties":
		return true
	case "schemas", "parameters", "headers", "requestBodies", "securitySchemes", "responses":
		return last == 2 && at[0] == "components"
	}
	return false
}

func pointer(at []string) string {
	var out strings.Builder
	for _, segment := range at {
		out.WriteString("/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(segment))
	}
	return out.String()
}

func shown(value any) string {
	text, _ := json.Marshal(value)
	if len(text) > 160 {
		return string(text[:160]) + "…"
	}
	return string(text)
}

func compare(at []string, old, updated any, found *[]string) {
	if documentation(at) {
		return
	}
	switch was := old.(type) {
	case map[string]any:
		now, same := updated.(map[string]any)
		if !same {
			*found = append(*found, fmt.Sprintf("%s: changed from %s to %s", pointer(at), shown(old), shown(updated)))
			return
		}
		compareMembers(at, was, now, found)
	case []any:
		now, same := updated.([]any)
		named := namePositions(at)
		if same && len(at) > 0 && at[len(at)-1] == "parameters" && !named[len(at)-1] {
			compareParameters(at, was, now, found)
			return
		}
		if !same || !reflect.DeepEqual(was, now) {
			*found = append(*found, fmt.Sprintf("%s: changed from %s to %s", pointer(at), shown(old), shown(updated)))
		}
	default:
		if !reflect.DeepEqual(old, updated) {
			*found = append(*found, fmt.Sprintf("%s: changed from %s to %s", pointer(at), shown(old), shown(updated)))
		}
	}
}

func compareMembers(at []string, was, now map[string]any, found *[]string) {
	for key, value := range was {
		next := append(slices.Clone(at), key)
		kept, present := now[key]
		switch {
		case present:
			compare(next, value, kept, found)
		case !documentation(next):
			*found = append(*found, pointer(next)+": removed")
		}
	}
	for key := range now {
		next := append(slices.Clone(at), key)
		if _, had := was[key]; !had && !documentation(next) && !additive(next) {
			*found = append(*found, pointer(next)+": added")
		}
	}
}

func compareParameters(at []string, was, now []any, found *[]string) {
	keyed := func(list []any) (map[string]any, bool) {
		out := map[string]any{}
		for _, item := range list {
			parameter, _ := item.(map[string]any)
			key, referenced := parameter["$ref"].(string)
			if !referenced {
				in, _ := parameter["in"].(string)
				name, _ := parameter["name"].(string)
				if in == "" || name == "" {
					return nil, false
				}
				key = in + " " + name
			}
			if _, repeated := out[key]; repeated {
				return nil, false
			}
			out[key] = item
		}
		return out, true
	}
	before, readable := keyed(was)
	after, alsoReadable := keyed(now)
	if !readable || !alsoReadable {
		if !reflect.DeepEqual(was, now) {
			*found = append(*found, fmt.Sprintf("%s: changed from %s to %s", pointer(at), shown(was), shown(now)))
		}
		return
	}
	for key, value := range before {
		next := append(slices.Clone(at), key)
		kept, present := after[key]
		if !present {
			*found = append(*found, pointer(next)+": removed")
			continue
		}
		compare(next, value, kept, found)
	}
	for key, value := range after {
		if _, had := before[key]; had {
			continue
		}
		if parameter, _ := value.(map[string]any); parameter["required"] != true && parameter["$ref"] == nil {
			continue
		}
		*found = append(*found, pointer(append(slices.Clone(at), key))+": added, and a request must send it")
	}
}
