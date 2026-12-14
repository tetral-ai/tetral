package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workload"
)

type InitOptions struct {
	DatabaseURL    string
	DatabaseCAPath string
	PortBase       int
}

func Init(ctx context.Context, home Home, options InitOptions) error {
	if err := os.MkdirAll(home.Dir, 0o700); err != nil {
		return err
	}
	settings, err := home.settle(options)
	if err != nil {
		return err
	}
	if err := home.writeSecrets(); err != nil {
		return err
	}
	for _, dir := range []string{home.LogsDir(), home.runDir(), home.objectsDir()} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	if err := home.writeFirstRuntime(settings); err != nil {
		return err
	}
	unlock, err := home.lock()
	if err != nil {
		return err
	}
	defer unlock()
	if err := migrate(ctx, home, settings); err != nil {
		return err
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		return err
	}
	opened, err := openDatabase(ctx, settings)
	if err != nil {
		return fmt.Errorf("the database cannot be reached: %w", err)
	}
	defer func() { _ = opened.Client.Close() }()
	return recordInstallationKeys(ctx, opened.RawDatabaseForExcludedStores, secrets)
}

func (h Home) settle(options InitOptions) (Settings, error) {
	wanted := Settings(options)
	existing, err := h.ReadSettings()
	if err == nil {
		if (options.DatabaseURL != "" && options.DatabaseURL != existing.DatabaseURL) ||
			(options.DatabaseCAPath != "" && options.DatabaseCAPath != existing.DatabaseCAPath) ||
			(options.PortBase != 0 && options.PortBase != existing.PortBase) {
			return Settings{}, fmt.Errorf("%s is already set up with other settings; init changes nothing in an existing installation", h.Dir)
		}
		return existing, nil
	}
	if _, statErr := os.Stat(h.settingsFile()); !errors.Is(statErr, fs.ErrNotExist) {
		return Settings{}, err
	}
	if wanted.DatabaseURL == "" {
		wanted.DatabaseURL = DefaultDatabaseURL
	}
	if wanted.PortBase == 0 {
		wanted.PortBase = DefaultPortBase
	}
	if _, err := wanted.databaseServerName(); err != nil {
		return Settings{}, err
	}
	if wanted.PortBase < 1024 || wanted.PortBase+portSpan > 65536 {
		return Settings{}, fmt.Errorf("the port base must leave %d ports between 1024 and 65535", portSpan)
	}
	data, err := json.MarshalIndent(wanted, "", "  ")
	if err != nil {
		return Settings{}, err
	}
	if err := writeFileOnce(h.settingsFile(), append(data, '\n'), 0o600); err != nil {
		return Settings{}, err
	}
	return h.ReadSettings()
}

func (h Home) writeFirstRuntime(settings Settings) error {
	if err := os.Mkdir(h.RuntimesDir(), 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil
		}
		return err
	}
	runtime := RuntimeFile{
		ID:          firstRuntimeID,
		GRPCAddress: loopback(settings.PortBase + portRuntimeGRPC),
		HTTPAddress: loopback(settings.PortBase + portRuntimeHTTP),
		Capacity:    256,
	}
	data, err := json.MarshalIndent(runtime, "", "  ")
	if err != nil {
		return err
	}
	return writeFileOnce(h.path("runtimes", firstRuntimeID+".json"), append(data, '\n'), 0o600)
}

func loopback(port int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

func (s Settings) databaseServerName() (string, error) {
	if s.DatabaseCAPath == "" {
		return "", nil
	}
	config, err := pgconn.ParseConfig(s.DatabaseURL)
	if err != nil {
		return "", errors.New("the database address cannot be read")
	}
	if config.Host == "" || strings.HasPrefix(config.Host, "/") || net.ParseIP(config.Host) != nil {
		return "", errors.New("with a database CA, the database address names its host by the DNS name its certificate carries")
	}
	return config.Host, nil
}

func openDatabase(ctx context.Context, settings Settings) (dbconnect.OpenResult, error) {
	serverName, err := settings.databaseServerName()
	if err != nil {
		return dbconnect.OpenResult{}, err
	}
	return dbconnect.OpenDSN(ctx, settings.DatabaseURL, settings.DatabaseCAPath, serverName)
}

func migrate(ctx context.Context, home Home, settings Settings) error {
	opened, err := openDatabase(ctx, settings)
	if err != nil {
		return fmt.Errorf("the database cannot be reached: %w", err)
	}
	defer func() { _ = opened.Client.Close() }()
	logPath := home.LogFile("init")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()
	logger := workload.NewProcessLogger(logFile, "tetral-server", deploymentEnvironment(), buildinfo.Version, workload.DefaultDiagnosticConfig())
	defer logger.CloseWithBudget()
	if err := storage.MigrateSchema(storage.WithMigrationLogger(ctx, logger.Logger), opened.RawDatabaseForExcludedStores); err != nil {
		return fmt.Errorf("the database schema cannot be applied (%s has the cause): %w", logPath, err)
	}
	return nil
}
