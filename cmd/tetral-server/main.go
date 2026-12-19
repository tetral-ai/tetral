package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
)

const usage = `usage: tetral-server [--home DIR] COMMAND
       tetral-server --version

  init [--database-ca PATH] [--port-base N]
                         prepare the home folder, its keys and the database schema;
                         the database address is TETRAL_DATABASE_URL, or the
                         compose file's database when it is unset
  migrate                bring the database schema to the one this version
                         writes
  start                  start every process and wait until each is ready
  stop                   stop the processes that start started: the entry first,
                         then each Runtime, then the Script Host and the Gateway,
                         then the Agent Controller
  status [--wait SECONDS] [--pid PID] [NAME]
                         say whether the schema and each process, or the one
                         named, are ready, NAME schema naming the schema
                         alone; wait that long for them to be, and no longer
                         than the process PID lives
  reload-endpoints [--wait SECONDS] [--check]
                         have the entry and the gateway take the file of
                         TETRAL_PROVIDER_ENDPOINTS_FILE again, and succeed only
                         when both serve it (30 s by default); --check signals
                         nothing and says whether they do
  exec NAME              become one process of the home with its settings, for
                         a supervisor that owns each process itself; refused
                         while that process of the home already runs
  workspace create NAME  make a workspace and print its first API key once
  workspace list         list the workspaces
  api-key create WORKSPACE NAME
                         make an API key and print it once
  api-key list WORKSPACE list the live API keys of a workspace
  api-key revoke WORKSPACE KEY_ID
                         revoke an API key
  provider-key add PROVIDER [--key-id ID]
                         store a model provider key read from standard input
  export SESSION_ID      print what the home records of one Session, without
                         its content
  verify-install         check the release this program belongs to: checksums,
                         each program's version and Bun
  verify-restore         check that a restored home can serve: schema, keys
                         and every stored object
`

var errUsage = errors.New(strings.TrimSuffix(usage, "\n"))

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "tetral-server: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout io.Writer) error {
	if buildinfo.Answers(args, stdout) {
		return nil
	}
	global := flag.NewFlagSet("tetral-server", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	home := global.String("home", ".tetral-server", "")
	if err := global.Parse(args); err != nil || global.NArg() == 0 {
		return errUsage
	}
	dir, err := filepath.Abs(*home)
	if err != nil {
		return err
	}
	h := launcher.Home{Dir: dir}
	command, rest := global.Arg(0), global.Args()[1:]
	switch command {
	case "init":
		flags := flag.NewFlagSet("init", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		options := launcher.InitOptions{DatabaseURL: getenv("TETRAL_DATABASE_URL")}
		flags.StringVar(&options.DatabaseCAPath, "database-ca", "", "")
		flags.IntVar(&options.PortBase, "port-base", 0, "")
		if err := flags.Parse(rest); err != nil || flags.NArg() != 0 {
			return errUsage
		}
		if err := launcher.Init(ctx, h, options); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "%s is ready to start\n", dir)
		return err
	case "start":
		if len(rest) != 0 {
			return errUsage
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		return launcher.Start(ctx, h, filepath.Dir(executable), stdout)
	case "stop":
		if len(rest) != 0 {
			return errUsage
		}
		return launcher.Stop(h, stdout)
	case "migrate":
		if len(rest) != 0 {
			return errUsage
		}
		if err := launcher.Migrate(ctx, h); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "the database schema of %s is the one this version writes\n", dir)
		return err
	case "status":
		flags := flag.NewFlagSet("status", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		wait := flags.Int("wait", 0, "")
		pid := flags.Int("pid", 0, "")
		if err := flags.Parse(rest); err != nil || flags.NArg() > 1 || *wait < 0 || *wait > 3600 || *pid < 0 {
			return errUsage
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		return launcher.Status(ctx, h, filepath.Dir(executable), flags.Arg(0), *pid, time.Duration(*wait)*time.Second, stdout)
	case "reload-endpoints":
		flags := flag.NewFlagSet("reload-endpoints", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		wait := flags.Int("wait", 30, "")
		check := flags.Bool("check", false, "")
		if err := flags.Parse(rest); err != nil || flags.NArg() > 0 || *wait < 1 || *wait > 3600 {
			return errUsage
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		return launcher.ReloadEndpoints(ctx, h, filepath.Dir(executable), os.Getenv(providerendpoint.Setting), time.Duration(*wait)*time.Second, *check, stdout)
	case "exec":
		if len(rest) != 1 {
			return errUsage
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		return launcher.Exec(h, filepath.Dir(executable), rest[0])
	case "api-key":
		switch {
		case len(rest) == 3 && rest[0] == "create":
			id, key, err := launcher.CreateAPIKey(ctx, h, rest[1], rest[2])
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(stdout, "API key %s created in the workspace %s; shown only now:\n%s\n", id, rest[1], key)
			return err
		case len(rest) == 2 && rest[0] == "list":
			return launcher.ListAPIKeys(ctx, h, rest[1], stdout)
		case len(rest) == 3 && rest[0] == "revoke":
			if err := launcher.RevokeAPIKey(ctx, h, rest[1], rest[2]); err != nil {
				return err
			}
			_, err := fmt.Fprintf(stdout, "API key %s revoked\n", rest[2])
			return err
		}
		return errUsage
	case "export":
		if len(rest) != 1 {
			return errUsage
		}
		return launcher.Export(ctx, h, rest[0], stdout)
	case "verify-install":
		if len(rest) != 0 {
			return errUsage
		}
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		return launcher.VerifyInstall(ctx, filepath.Dir(executable), stdout)
	case "verify-restore":
		if len(rest) != 0 {
			return errUsage
		}
		return launcher.VerifyRestore(ctx, h, stdout)
	case "workspace":
		if len(rest) == 1 && rest[0] == "list" {
			return launcher.ListWorkspaces(ctx, h, stdout)
		}
		if len(rest) != 2 || rest[0] != "create" {
			return errUsage
		}
		key, err := launcher.CreateWorkspace(ctx, h, rest[1])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "workspace %s created; its API key, shown only now:\n%s\n", rest[1], key)
		return err
	case "provider-key":
		if len(rest) < 2 || rest[0] != "add" {
			return errUsage
		}
		flags := flag.NewFlagSet("provider-key", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		keyID := flags.String("key-id", "", "")
		if err := flags.Parse(rest[2:]); err != nil || flags.NArg() != 0 {
			return errUsage
		}
		id, err := launcher.AddProviderKey(ctx, h, rest[1], *keyID, stdin)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "provider key %s stored\n", id)
		return err
	default:
		return errUsage
	}
}
