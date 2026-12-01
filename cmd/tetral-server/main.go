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

	"github.com/tetral-ai/tetral/internal/launcher"
)

const usage = `usage: tetral-server [--home DIR] COMMAND

  init [--database-ca PATH] [--port-base N]
                         prepare the home folder, its keys and the database schema;
                         the database address is TETRAL_DATABASE_URL, or the
                         compose file's database when it is unset
  start                  start every process and wait until each is ready
  stop                   stop the processes that start started
  workspace create NAME  make a workspace and print its first API key once
  provider-key add PROVIDER [--key-id ID]
                         store a model provider key read from standard input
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
	case "workspace":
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
