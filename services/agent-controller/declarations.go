package agentcontroller

import (
	_ "embed"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

const ServiceName = runtimecontrol.AgentControllerName

//go:embed observability.json
var observabilityDeclarations []byte

func init() { workload.RegisterDeclarations(ServiceName, observabilityDeclarations) }
