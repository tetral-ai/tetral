package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

func TestTheEntryHoldsAMachineToTheCLIVersionsItsLauncherWasGiven(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.env = append(c.env, "TETRAL_COMPUTER_HUB_MIN_CLI_VERSION=1.0.0", "TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION=1.4.0")
	c.start()

	laptop := c.connectMachine(key, "laptop")
	shown := objectOf(t, "read the instance of the served CLI", c.call(http.MethodGet, "/v1/instances/"+laptop.instance, apiKey(key), nil), http.StatusOK)
	if shown["cli_update_available"] != true {
		t.Fatalf("an instance whose CLI is the lowest served and older than the recommended one shows cli_update_available=%v; want true", shown["cli_update_available"])
	}

	c.stop()
	c.env = append(c.env[:len(c.env)-2], "TETRAL_COMPUTER_HUB_MIN_CLI_VERSION=1.0.1", "TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION=1.4.0")
	c.start()
	instance, credential, connectionKey := c.registerInstance(key, "desktop", "sandboxed")
	cli := enginetest.NewCLI(t)
	cli.BaseURL, cli.InstanceID, cli.CredentialID, cli.Key = c.entry, instance, credential, connectionKey
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	machine := enginetest.NewMachine(cli, protocol.Capabilities{Drives: protocol.DriveCapability{Mount: true}})
	err := machine.Connect(ctx)
	machine.Close()
	if err == nil || !strings.Contains(err.Error(), "status 403") || !strings.Contains(err.Error(), "cli_upgrade_required") {
		t.Fatalf("a CLI older than the lowest served version connected with %v; want 403 cli_upgrade_required", err)
	}
}
