package main

import (
	"context"
	"os"

	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/services/entry"
)

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func main() {
	if buildinfo.Answers(os.Args[1:], os.Stdout) {
		return
	}
	if err := workload.RunProcess(func(ctx context.Context) error { return entry.Run(ctx, osEnv{}, os.Stderr) }); err != nil {
		os.Exit(1)
	}
}
