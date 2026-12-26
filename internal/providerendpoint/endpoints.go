// Package providerendpoint reads the operator's provider endpoints: where a
// provider API key bound to one is sent in place of its provider's address,
// and which workspaces and metadata may bind and use one.
package providerendpoint

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/workload"
)

const Setting = "TETRAL_PROVIDER_ENDPOINTS_FILE"

type Endpoint struct {
	ProviderID string
	BaseURL    string
	Models     map[string]string
	Allow      []Rule
}

// A Rule admits the keys and Sessions of one workspace whose metadata holds
// every one of its pairs.
type Rule struct {
	WorkspaceID string
	Metadata    map[string]string
}

// A Binding is fixed when a key is stored: the rule its labels met and the
// address the alias named then. It holds only while both are still configured.
type Binding struct {
	EndpointID  string            `json:"endpoint_id"`
	WorkspaceID string            `json:"workspace_id"`
	Metadata    map[string]string `json:"metadata"`
	BaseURL     string            `json:"base_url"`
}

type Endpoints map[string]Endpoint

var idShape = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)

func ValidID(id string) bool { return idShape.MatchString(id) }

// Read returns the endpoints and the SHA-256 of the bytes it read, empty for no
// file. It refuses the file with a configuration error that names fields and
// the endpoint's place in the file, never a value of the file or its path.
func Read(path string) (Endpoints, string, error) {
	if path == "" {
		return Endpoints{}, "", nil
	}
	if !filepath.IsAbs(path) {
		return nil, "", problem(errors.New("the path is not absolute"))
	}
	data, err := os.ReadFile(path) //nolint:gosec // the operator names the file
	if err != nil {
		return nil, "", problem(errors.New("the file cannot be read"))
	}
	endpoints, order, err := read(data)
	if err != nil {
		return nil, "", problem(err)
	}
	for n, id := range order {
		if err := endpoints[id].check(id); err != nil {
			return nil, "", problem(fmt.Errorf("endpoint %d: %w", n+1, err))
		}
	}
	return endpoints, digest(data), nil
}

func problem(err error) error {
	return workload.NewConfigError(Setting + ": " + err.Error())
}

// read takes every key exactly as written and refuses one repeated in an
// object, where encoding/json would match a field in any case and keep the
// last of two keys.
func read(data []byte) (Endpoints, []string, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	var endpoints Endpoints
	var order []string
	err := object(d, "the file", false, func(field string) error {
		if field != "endpoints" {
			return errors.New("the file holds a field other than endpoints")
		}
		endpoints = Endpoints{}
		return object(d, "endpoints", false, func(id string) error {
			order = append(order, id)
			endpoint, err := readEndpoint(d)
			if err != nil {
				return fmt.Errorf("endpoint %d: %w", len(order), err)
			}
			endpoints[id] = endpoint
			return nil
		})
	})
	if err != nil {
		return nil, nil, err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, nil, errors.New("the file holds more than one JSON value")
	}
	if endpoints == nil {
		return nil, nil, errors.New("the file holds no object of endpoints")
	}
	return endpoints, order, nil
}

func readEndpoint(d *json.Decoder) (Endpoint, error) {
	var e Endpoint
	err := object(d, "the endpoint", false, func(field string) (err error) {
		switch field {
		case "provider_id":
			e.ProviderID, err = text(d, field)
		case "base_url":
			e.BaseURL, err = text(d, field)
		case "models":
			e.Models, err = texts(d, field, false)
		case "allow":
			e.Allow, err = rules(d)
		default:
			err = errors.New("the endpoint holds a field other than provider_id, base_url, models and allow")
		}
		return err
	})
	return e, err
}

func rules(d *json.Decoder) ([]Rule, error) {
	if token, err := d.Token(); err != nil || token != json.Delim('[') {
		return nil, malformed(err, "allow is not an array")
	}
	var allow []Rule
	for d.More() {
		var rule Rule
		err := object(d, "the rule", false, func(field string) (err error) {
			switch field {
			case "workspace_id":
				rule.WorkspaceID, err = text(d, field)
			case "metadata":
				rule.Metadata, err = texts(d, field, true)
			default:
				err = errors.New("the rule holds a field other than workspace_id and metadata")
			}
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("allow %d: %w", len(allow)+1, err)
		}
		allow = append(allow, rule)
	}
	if _, err := d.Token(); err != nil {
		return nil, malformed(err, "")
	}
	return allow, nil
}

func texts(d *json.Decoder, name string, nullable bool) (map[string]string, error) {
	values := map[string]string{}
	err := object(d, name, nullable, func(key string) error {
		value, err := text(d, name)
		values[key] = value
		return err
	})
	if errors.Is(err, errNull) {
		return nil, nil
	}
	return values, err
}

func text(d *json.Decoder, name string) (string, error) {
	token, err := d.Token()
	value, ok := token.(string)
	if err != nil || !ok {
		return "", malformed(err, name+" holds a value that is not a string")
	}
	return value, nil
}

var errNull = errors.New("null")

func object(d *json.Decoder, name string, nullable bool, field func(key string) error) error {
	token, err := d.Token()
	if err == nil && token == nil && nullable {
		return errNull
	}
	if err != nil || token != json.Delim('{') {
		return malformed(err, name+" is not an object")
	}
	seen := map[string]bool{}
	for d.More() {
		token, err := d.Token()
		key, _ := token.(string)
		if err != nil {
			return malformed(err, "")
		}
		if seen[key] {
			return errors.New(name + " repeats a key")
		}
		seen[key] = true
		if err := field(key); err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return malformed(err, "")
	}
	return nil
}

// malformed keeps the decoder's own error out of the message: it quotes the file.
func malformed(err error, otherwise string) error {
	if err != nil || otherwise == "" {
		return errors.New("the file is not valid JSON")
	}
	return errors.New(otherwise)
}

func (e Endpoint) check(id string) error {
	if !ValidID(id) {
		return errors.New("the ID is not 1 to 64 lowercase letters, digits and hyphens, starting with a letter")
	}
	if slices.Contains(agent.Providers(), id) {
		return errors.New("the ID is the ID of a provider's own endpoint")
	}
	address, err := url.Parse(e.BaseURL)
	if err != nil || address.Scheme != "https" || address.Host == "" || address.User != nil || strings.ContainsAny(e.BaseURL, "?#") || strings.HasSuffix(e.BaseURL, "/") {
		return errors.New("base_url is not an https address without credentials, query, fragment or a trailing slash")
	}
	if len(e.Models) == 0 {
		return errors.New("models names no model")
	}
	for model, upstream := range e.Models {
		provider, _, _ := strings.Cut(model, "/")
		if !agent.IsSupportedModel(model) || provider != e.ProviderID {
			return errors.New("models names a model that is not one of the lineup of provider_id")
		}
		if upstream == "" || utf8.RuneCountInString(upstream) > 256 {
			return errors.New("models sends a model under a name that is not 1 to 256 characters")
		}
	}
	if len(e.Allow) == 0 {
		return errors.New("allow names no rule")
	}
	for n, rule := range e.Allow {
		if rule.WorkspaceID == "" {
			return fmt.Errorf("allow %d: workspace_id is required", n+1)
		}
		if len(rule.Metadata) > 16 {
			return fmt.Errorf("allow %d: metadata holds more than 16 pairs", n+1)
		}
		for key, value := range rule.Metadata {
			if key == "" || utf8.RuneCountInString(key) > 64 || utf8.RuneCountInString(value) > 512 {
				return fmt.Errorf("allow %d: metadata holds a key outside 1 to 64 characters or a value over 512", n+1)
			}
		}
		for _, earlier := range e.Allow[:n] {
			if earlier.WorkspaceID == rule.WorkspaceID && maps.Equal(earlier.Metadata, rule.Metadata) {
				return fmt.Errorf("allow %d repeats an earlier rule", n+1)
			}
		}
	}
	return nil
}

// Bind needs the key's labels to meet exactly one rule of the endpoint.
func (e Endpoints) Bind(id, providerID, ws string, labels map[string]string) (Binding, bool) {
	endpoint, ok := e[id]
	if !ok || endpoint.ProviderID != providerID {
		return Binding{}, false
	}
	var met []Rule
	for _, rule := range endpoint.Allow {
		if rule.WorkspaceID == ws && holds(labels, rule.Metadata) {
			met = append(met, rule)
		}
	}
	if len(met) != 1 {
		return Binding{}, false
	}
	return Binding{EndpointID: id, WorkspaceID: ws, Metadata: maps.Clone(met[0].Metadata), BaseURL: endpoint.BaseURL}, true
}

func Standard(providerID, ws string) (Binding, bool) {
	endpoint, ok := agent.StandardEndpointOf(providerID)
	if !ok {
		return Binding{}, false
	}
	return Binding{EndpointID: providerID, WorkspaceID: ws, Metadata: map[string]string{}, BaseURL: endpoint.BaseURL}, true
}

func (e Endpoints) Current(b Binding, providerID string) (Endpoint, bool) {
	if b.EndpointID == providerID {
		standard, ok := agent.StandardEndpointOf(providerID)
		if !ok || standard.BaseURL != b.BaseURL {
			return Endpoint{}, false
		}
		return Endpoint{ProviderID: providerID, BaseURL: standard.BaseURL, Models: standard.Models}, true
	}
	endpoint, ok := e[b.EndpointID]
	if !ok || endpoint.ProviderID != providerID || endpoint.BaseURL != b.BaseURL {
		return Endpoint{}, false
	}
	for _, rule := range endpoint.Allow {
		if rule.WorkspaceID == b.WorkspaceID && maps.Equal(rule.Metadata, b.Metadata) {
			return endpoint, true
		}
	}
	return Endpoint{}, false
}

func (e Endpoints) Admit(b Binding, providerID, ws string, models []string, metadata map[string]string) (Endpoint, bool) {
	endpoint, ok := e.Current(b, providerID)
	if !ok || ws != b.WorkspaceID || !holds(metadata, b.Metadata) {
		return Endpoint{}, false
	}
	for _, model := range models {
		if _, ok := endpoint.Models[model]; !ok {
			return Endpoint{}, false
		}
	}
	return endpoint, true
}

func (b Binding) Labelled(labels map[string]string) bool { return holds(labels, b.Metadata) }

func (e Endpoints) CompatibleModels(b Binding, providerID string) []string {
	endpoint, ok := e.Current(b, providerID)
	models := []string{}
	if !ok {
		return models
	}
	for model := range endpoint.Models {
		if agent.IsSupportedModel(model) {
			models = append(models, model)
		}
	}
	slices.Sort(models)
	return models
}

func holds(metadata, pairs map[string]string) bool {
	for key, value := range pairs {
		if got, ok := metadata[key]; !ok || got != value {
			return false
		}
	}
	return true
}
