package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage"
)

func main() {
	if buildinfo.Answers(os.Args[1:], os.Stdout) {
		return
	}
	if err := run(context.Background(), os.Getenv, os.Stdin, os.Stdout); err != nil {
		_, _ = io.WriteString(os.Stderr, "Auth policy import failed; check the policy document, the database address, and that tetral-server init has prepared the schema.\n")
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string, input io.Reader, output io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	raw, err := io.ReadAll(io.LimitReader(input, 1024*1024+1))
	if err != nil {
		return err
	}
	document, err := auth.DecodePolicyDocument(raw)
	if err != nil {
		return err
	}
	opened, err := dbconnect.OpenDSN(ctx, getenv("TETRAL_DATABASE_URL"), getenv("TETRAL_DATABASE_TLS_CA_PATH"), getenv("TETRAL_DATABASE_TLS_SERVER_NAME"))
	if err != nil {
		return err
	}
	defer func() { _ = opened.Client.Close() }()
	db := opened.RawDatabaseForExcludedStores
	db.SetMaxOpenConns(1)
	if err := storage.VerifySchema(ctx, db); err != nil {
		return err
	}
	changes, err := auth.NewPolicyStore(db).Apply(ctx, document)
	if err != nil {
		return err
	}

	if changes == nil {
		changes = []auth.PolicyChange{}
	}
	return json.NewEncoder(output).Encode(struct {
		Changes []auth.PolicyChange `json:"changes"`
	}{Changes: changes})
}
