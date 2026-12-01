package observability

import (
	_ "embed"

	"github.com/tetral-ai/tetral/internal/workload"
)

const ServiceName = "entry"

//go:embed observability.json
var declarations []byte

func init() { workload.RegisterDeclarations(ServiceName, declarations) }
