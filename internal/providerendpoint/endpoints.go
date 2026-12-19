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

	"github.com/tetral-ai/tetral/internal/agent"
)

const Setting = "TETRAL_PROVIDER_ENDPOINTS_FILE"

type Endpoint struct {
	ProviderID string            `json:"provider_id"`
	BaseURL    string            `json:"base_url"`
	Models     map[string]string `json:"models"`
	Allow      []Rule            `json:"allow"`
}

// A Rule admits the keys and Sessions of one workspace whose metadata holds
// every one of its pairs.
type Rule struct {
	WorkspaceID string            `json:"workspace_id"`
	Metadata    map[string]string `json:"metadata"`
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

func Load(path string) (Endpoints, error) {
	if path == "" {
		return Endpoints{}, nil
	}
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("%s %s: the path is not absolute", Setting, path)
	}
	data, err := os.ReadFile(path) //nolint:gosec // the operator names the file
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Setting, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var file struct {
		Endpoints Endpoints `json:"endpoints"`
	}
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("%s %s: %w", Setting, path, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s %s: the file holds more than one JSON object", Setting, path)
	}
	if file.Endpoints == nil {
		return nil, fmt.Errorf("%s %s: the file holds no object of endpoints", Setting, path)
	}
	for id, endpoint := range file.Endpoints {
		if err := endpoint.check(id); err != nil {
			return nil, fmt.Errorf("%s %s: endpoint %q: %w", Setting, path, id, err)
		}
	}
	return file.Endpoints, nil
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
			return fmt.Errorf("models: %s is not a model of the lineup of provider %q", model, e.ProviderID)
		}
		if upstream == "" || len(upstream) > 256 {
			return fmt.Errorf("models: the name %s is sent as is not 1 to 256 characters", model)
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
			if key == "" || len(key) > 64 || len(value) > 512 {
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

func (e Endpoints) Current(b Binding, providerID string) (Endpoint, bool) {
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

func (e Endpoints) Admits(b Binding, providerID, ws string, models []string, metadata map[string]string) bool {
	endpoint, ok := e.Current(b, providerID)
	if !ok || ws != b.WorkspaceID || !holds(metadata, b.Metadata) {
		return false
	}
	for _, model := range models {
		if _, ok := endpoint.Models[model]; !ok {
			return false
		}
	}
	return true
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
