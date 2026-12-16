package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	limit, err := storagetest.ConnectionLimit(ctx)
	if err == nil {
		_, err = fmt.Fprintln(os.Stdout, limit)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
