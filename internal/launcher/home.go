package launcher

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

const (
	DefaultPortBase    = 7700
	DefaultDatabaseURL = "postgres://tetral:tetral@127.0.0.1:7799/tetral?sslmode=disable" //nolint:gosec
	portSpan           = 100
	firstRuntimeID     = "runtime-1"
)

var reservedNames = map[string]bool{"auth": true, "api": true, "event-stream": true, "computer-hub": true, "bridge": true, "queue": true, "job-runner": true, "provider-gateway": true, "mcp-connector": true, "cleanup": true, "entry": true}

type Home struct {
	Dir string
}

type Settings struct {
	DatabaseURL    string `json:"database_url"`
	DatabaseCAPath string `json:"database_ca_path,omitempty"`
	PortBase       int    `json:"port_base"`
}

type RuntimeFile struct {
	ID          string `json:"id"`
	GRPCAddress string `json:"grpc_address"`
	HTTPAddress string `json:"http_address"`
	Capacity    int    `json:"capacity"`
}

type Secrets struct {
	RolePrivateKey      ed25519.PrivateKey
	RolePublicKey       string
	PrincipalPrivateKey string
	PrincipalPublicKey  string
	BindingTokenKey     string
	VaultKey            string
	PageTokenKey        string
}

func (h Home) path(parts ...string) string {
	return filepath.Join(append([]string{h.Dir}, parts...)...)
}

func (h Home) settingsFile() string       { return h.path("settings.json") }
func (h Home) secretsDir() string         { return h.path("secrets") }
func (h Home) RuntimesDir() string        { return h.path("runtimes") }
func (h Home) LogsDir() string            { return h.path("logs") }
func (h Home) runDir() string             { return h.path("run") }
func (h Home) objectsDir() string         { return h.path("objects") }
func (h Home) LogFile(name string) string { return filepath.Join(h.LogsDir(), name+".log") }
func (h Home) pidFile(name string) string { return filepath.Join(h.runDir(), name+".pid") }

func (h Home) ReadSettings() (Settings, error) {
	var settings Settings
	data, err := os.ReadFile(h.settingsFile())
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return Settings{}, fmt.Errorf("%s holds no installation; run init first", h.Dir)
		}
		return Settings{}, err
	}
	if err := json.Unmarshal(data, &settings); err != nil {
		return Settings{}, fmt.Errorf("the settings file of %s does not parse", h.Dir)
	}
	return settings, nil
}

func (h Home) ReadRuntimes() ([]RuntimeFile, error) {
	entries, err := os.ReadDir(h.RuntimesDir())
	if err != nil {
		return nil, err
	}
	var runtimes []RuntimeFile
	seen := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(h.RuntimesDir(), entry.Name()))
		if err != nil {
			return nil, err
		}
		var runtime RuntimeFile
		decoder := json.NewDecoder(strings.NewReader(string(data)))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&runtime); err != nil {
			return nil, fmt.Errorf("the Runtime file %s does not parse", entry.Name())
		}
		if runtime.ID == "" || runtime.GRPCAddress == "" || runtime.HTTPAddress == "" || runtime.Capacity <= 0 {
			return nil, fmt.Errorf("the Runtime file %s needs id, grpc_address, http_address and a positive capacity", entry.Name())
		}
		if reservedNames[runtime.ID] || strings.ContainsAny(runtime.ID, "/\\ ") {
			return nil, fmt.Errorf("the Runtime file %s names a Runtime %q, which is a service's name or holds a slash or a space", entry.Name(), runtime.ID)
		}
		if seen[runtime.ID] {
			return nil, fmt.Errorf("two Runtime files name the Runtime %s", runtime.ID)
		}
		seen[runtime.ID] = true
		runtimes = append(runtimes, runtime)
	}
	if len(runtimes) == 0 {
		return nil, fmt.Errorf("%s holds no Runtime file", h.RuntimesDir())
	}
	return runtimes, nil
}

func (h Home) ReadSecrets() (Secrets, error) {
	read := func(name string) (string, error) {
		data, err := os.ReadFile(filepath.Join(h.secretsDir(), name)) //nolint:gosec
		if err != nil {
			return "", fmt.Errorf("the secret %s cannot be read; run init", name)
		}
		return strings.TrimSpace(string(data)), nil
	}
	var secrets Secrets
	var err error
	values := map[string]*string{
		"role.pub":       &secrets.RolePublicKey,
		"principal.key":  &secrets.PrincipalPrivateKey,
		"principal.pub":  &secrets.PrincipalPublicKey,
		"binding.key":    &secrets.BindingTokenKey,
		"vault.key":      &secrets.VaultKey,
		"page-token.key": &secrets.PageTokenKey,
	}
	for name, target := range values {
		if *target, err = read(name); err != nil {
			return Secrets{}, err
		}
	}
	private, err := read("role.key")
	if err != nil {
		return Secrets{}, err
	}
	if secrets.RolePrivateKey, err = roletoken.ParsePrivateKey(private); err != nil {
		return Secrets{}, err
	}
	return secrets, nil
}

func (h Home) writeSecrets() error {
	if err := os.MkdirAll(h.secretsDir(), 0o700); err != nil {
		return err
	}
	if err := writeOnceGenerated(h.secretsDir(), []string{"role.key", "role.pub"}, func() ([]string, error) {
		public, private, err := roletoken.GenerateKey()
		if err != nil {
			return nil, err
		}
		return []string{roletoken.EncodePrivateKey(private), roletoken.EncodePublicKey(public)}, nil
	}); err != nil {
		return err
	}
	if err := writeOnceGenerated(h.secretsDir(), []string{"principal.key", "principal.pub"}, func() ([]string, error) {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		return []string{base64.StdEncoding.EncodeToString(private.Seed()), base64.StdEncoding.EncodeToString(public)}, nil
	}); err != nil {
		return err
	}
	for _, name := range []string{"binding.key", "vault.key", "page-token.key"} {
		if err := writeOnceGenerated(h.secretsDir(), []string{name}, func() ([]string, error) {
			value := make([]byte, 32)
			if _, err := rand.Read(value); err != nil {
				return nil, err
			}
			return []string{hex.EncodeToString(value)}, nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func writeOnceGenerated(dir string, names []string, generate func() ([]string, error)) error {
	present := 0
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			present++
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if present == len(names) {
		return nil
	}
	if present != 0 {
		return fmt.Errorf("the secrets %s are incomplete in %s; remove the remaining ones to make a new pair", strings.Join(names, " and "), dir)
	}
	values, err := generate()
	if err != nil {
		return err
	}
	for index, name := range names {
		if err := writeFileOnce(filepath.Join(dir, name), []byte(values[index]+"\n"), 0o600); err != nil {
			return err
		}
	}
	return nil
}

func writeFileOnce(path string, data []byte, mode os.FileMode) error {
	staged, err := os.CreateTemp(filepath.Dir(path), ".staged-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(staged.Name()) }()
	if err := staged.Chmod(mode); err != nil {
		_ = staged.Close()
		return err
	}
	if _, err := staged.Write(data); err != nil {
		_ = staged.Close()
		return err
	}
	if err := staged.Sync(); err != nil {
		_ = staged.Close()
		return err
	}
	if err := staged.Close(); err != nil {
		return err
	}
	if err := os.Link(staged.Name(), path); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}
