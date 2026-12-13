package api

import "embed"

const (
	File        = "engine-v1.openapi.json"
	Unreachable = "unreachable.json"
)

//go:embed engine-v1.openapi.json unreachable.json
var Files embed.FS
