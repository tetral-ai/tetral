package integration

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

type connectedMachine struct {
	c        *engineChain
	machine  *enginetest.Machine
	instance string
	ctx      context.Context

	mu        sync.Mutex
	prepared  map[string]string
	served    sync.WaitGroup
	withholds bool
	fails     *protocol.PreparationError
	failed    int
	closed    []string
	withheld  []enginetest.Event
	tools     chan enginetest.Event
	noticed   map[string][]int64
	mounted   [][]string
	renewals  []string
	mcpLists  atomic.Int64
	away      atomic.Bool
}

func (c *engineChain) connectMachine(key, name string) *connectedMachine {
	c.t.Helper()
	return c.connectMachineThatRuns(key, name, "exec_command", "edit", "view_image")
}

func (c *engineChain) connectMachineThatRuns(key, name string, tools ...string) *connectedMachine {
	c.t.Helper()
	instance, id, connectionKey := c.registerInstance(key, name, "sandboxed")
	return c.connectMachineAs(name, instance, id, connectionKey, tools...)
}

func (c *engineChain) registerInstance(key, name, isolation string) (string, string, string) {
	c.t.Helper()
	header := apiKey(key)
	header.Set("Idempotency-Key", "instance-"+name)
	created := c.call(http.MethodPost, "/v1/instances", header, map[string]any{"name": name, "isolation": isolation, "credential": map[string]any{}})
	if created.status != http.StatusCreated && created.status != http.StatusOK {
		c.t.Fatalf("create the instance %s: %d %s", name, created.status, created.body)
	}
	credential, _ := created.json(c.t)["credential"].(map[string]any)
	instance, _ := credential["instance_id"].(string)
	id, _ := credential["id"].(string)
	connectionKey, _ := credential["connection_key"].(string)
	return instance, id, connectionKey
}

func (c *engineChain) connectContainer(key, name string) *connectedMachine {
	c.t.Helper()
	instance, id, connectionKey := c.registerInstance(key, name, "permissive")
	return c.connectContainerAs(name, instance, id, connectionKey)
}

func (c *engineChain) connectContainerAs(name, instance, credential, connectionKey string) *connectedMachine {
	c.t.Helper()
	return c.connectWith(name, instance, credential, connectionKey, protocol.ToolExecutionCapability{
		Tools: []string{"exec_command", "edit", "view_image"}, Controls: []string{"stdin", "cancel"},
		SandboxPolicyVersions: []int64{1}, NetworkModes: []string{"direct"}, Isolation: protocol.Some(protocol.IsolationContainerPermissive),
	})
}

func (c *engineChain) connectMachineAs(name, instance, credential, connectionKey string, tools ...string) *connectedMachine {
	c.t.Helper()
	if len(tools) == 0 {
		tools = []string{"exec_command", "edit", "view_image"}
	}
	return c.connectWith(name, instance, credential, connectionKey, protocol.ToolExecutionCapability{
		Tools: tools, Controls: []string{"stdin", "cancel"},
		SandboxPolicyVersions: []int64{1}, NetworkModes: []string{"disabled", "direct"},
	})
}

func (c *engineChain) connectWith(name, instance, credential, connectionKey string, execution protocol.ToolExecutionCapability) *connectedMachine {
	c.t.Helper()
	return c.connectDeclaring(name, instance, credential, connectionKey, protocol.Capabilities{Drives: protocol.DriveCapability{Mount: true},
		ToolExecution: protocol.Some(execution)})
}

func (c *engineChain) connectDeclaring(name, instance, credential, connectionKey string, capabilities protocol.Capabilities) *connectedMachine {
	c.t.Helper()
	return c.connects(name, instance, credential, connectionKey, capabilities, func(*connectedMachine) {})
}

func (c *engineChain) connectWithholdingPreparation(name, instance, credential, connectionKey string, capabilities protocol.Capabilities) *connectedMachine {
	c.t.Helper()
	return c.connects(name, instance, credential, connectionKey, capabilities, func(m *connectedMachine) { m.withholds = true })
}

func (c *engineChain) connects(name, instance, credential, connectionKey string, capabilities protocol.Capabilities, first func(*connectedMachine)) *connectedMachine {
	c.t.Helper()
	cli := enginetest.NewCLI(c.t)
	cli.BaseURL = c.entry
	cli.InstanceID = instance
	cli.CredentialID = credential
	cli.Key = connectionKey
	ctx, cancel := context.WithCancel(context.Background())
	m := &connectedMachine{c: c, instance: cli.InstanceID, ctx: ctx, prepared: map[string]string{}, tools: make(chan enginetest.Event, 256), noticed: map[string][]int64{},
		machine: enginetest.NewMachine(cli, capabilities)}
	first(m)
	if err := m.machine.Connect(ctx); err != nil {
		cancel()
		c.t.Fatalf("connect the machine %s: %v", name, err)
	}
	m.serves()
	c.t.Cleanup(func() {
		cancel()
		m.machine.Close()
		m.served.Wait()
	})
	return m
}

func (m *connectedMachine) serves() {
	events := m.machine.Events
	m.served.Go(func() {
		for instruction := range events {
			switch payload := instruction.Envelope.Payload.(type) {
			case protocol.SessionPreparePayload:
				m.mu.Lock()
				if m.withholds {
					m.withheld = append(m.withheld, instruction)
					m.mu.Unlock()
					continue
				}
				failure := m.fails
				m.mu.Unlock()
				if failure != nil {
					m.reportsAFailedPreparation(instruction, *failure)
					continue
				}
				m.reportsPrepared(instruction, payload)
			case protocol.SessionClosePayload, protocol.SessionDrivesPayload:
				if drives, mounts := payload.(protocol.SessionDrivesPayload); mounts {
					var ids []string
					for _, drive := range drives.Drives {
						ids = append(ids, drive.DriveID+" "+drive.Access)
					}
					m.mu.Lock()
					m.mounted = append(m.mounted, ids)
					m.mu.Unlock()
				}
				if closing, closes := payload.(protocol.SessionClosePayload); closes {
					m.mu.Lock()
					m.closed = append(m.closed, closing.SessionID)
					m.mu.Unlock()
				}
				if _, err := m.machine.Report(instruction); err != nil && m.ctx.Err() == nil && !m.away.Load() {
					m.c.t.Errorf("the machine's report of a Session instruction: %v", err)
				}
			case protocol.ExecutePayload, protocol.StdinPayload, protocol.CancelPayload, protocol.McpCallPayload:
				m.tools <- instruction
			case protocol.DriveChangedPayload:
				m.mu.Lock()
				m.noticed[payload.DriveID] = append(m.noticed[payload.DriveID], payload.Seq)
				m.mu.Unlock()
			case protocol.CredentialRenewPayload:
				m.mu.Lock()
				m.renewals = append(m.renewals, payload.CredentialID)
				m.mu.Unlock()
			}
		}
	})
}

func (m *connectedMachine) resumesItsStream() {
	m.c.t.Helper()
	m.machine.Close()
	m.served.Wait()
	if err := m.machine.Resume(m.ctx); err != nil {
		m.c.t.Fatalf("the machine's stream, opened again: %v", err)
	}
	m.serves()
}

func (m *connectedMachine) reportsPrepared(instruction enginetest.Event, payload protocol.SessionPreparePayload) {
	if _, err := m.machine.Report(instruction); err != nil && m.ctx.Err() == nil && !m.away.Load() {
		m.c.t.Errorf("the machine's report of a prepared Session: %v", err)
	}
	m.mu.Lock()
	m.prepared[payload.SessionID] = payload.BindingID
	m.mu.Unlock()
}

func (m *connectedMachine) reportsAFailedPreparation(instruction enginetest.Event, failure protocol.PreparationError) {
	report := enginetest.SessionReport(m.machine.ConnectionID, instruction, "failed")
	report.Cwd = protocol.Optional[string]{}
	report.Error = protocol.Some(failure)
	answers, err := m.machine.React(enginetest.CasePrepareFailed, instruction, protocol.Encode(report))
	if err == nil {
		_, err = answers[0].Acknowledgement()
	}
	if err != nil && m.ctx.Err() == nil && !m.away.Load() {
		m.c.t.Errorf("the machine's report of a failed preparation: %v", err)
	}
	m.mu.Lock()
	m.failed++
	m.mu.Unlock()
}

func (m *connectedMachine) failsPreparations(code, message string) {
	m.mu.Lock()
	m.fails = &protocol.PreparationError{Code: code, Message: message}
	m.mu.Unlock()
}

func (m *connectedMachine) failedPreparations() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.failed
}

func (m *connectedMachine) closedSessions() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.closed)
}

func (m *connectedMachine) withholdsPreparation() {
	m.mu.Lock()
	m.withholds = true
	m.mu.Unlock()
}

func (m *connectedMachine) isAskedToPrepare(limit time.Duration) {
	m.c.t.Helper()
	m.c.eventually("the machine that withholds its reports is asked to prepare a Session", limit, func() (bool, string) {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.withheld) > 0, ""
	})
}

func (m *connectedMachine) prepares() {
	m.c.t.Helper()
	m.mu.Lock()
	m.withholds = false
	withheld := m.withheld
	m.withheld = nil
	m.mu.Unlock()
	if len(withheld) == 0 {
		m.c.t.Fatal("the machine was asked to prepare no Session while it withheld its reports")
	}
	for _, instruction := range withheld {
		m.reportsPrepared(instruction, instruction.Envelope.Payload.(protocol.SessionPreparePayload))
	}
}

func (m *connectedMachine) disconnects() {
	m.c.t.Helper()
	answer, err := m.machine.CLI.Disconnect(m.ctx, protocol.DisconnectRequest{ConnectionID: m.machine.ConnectionID, MessageID: "disconnect_1"})
	if err != nil {
		m.c.t.Fatalf("the machine's disconnect: %v", err)
	}
	if _, err := answer.Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's disconnect = %d %s: %v", answer.Status, answer.Body, err)
	}
}

func (m *connectedMachine) preparedFor(session string) string {
	m.c.t.Helper()
	var binding string
	m.c.eventually("the machine prepared for "+session, 30*time.Second, func() (bool, string) {
		m.mu.Lock()
		defer m.mu.Unlock()
		binding = m.prepared[session]
		return binding != "", ""
	})
	return binding
}

func (m *connectedMachine) noticesOf(drive string) []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.noticed[drive])
}

func (m *connectedMachine) mountedDrives() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.mounted)
}

func (m *connectedMachine) renewedWith() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.renewals)
}

func (m *connectedMachine) reportDriveSync(session, messageID string, outcome protocol.DriveSyncOutcome) {
	m.c.t.Helper()
	report := protocol.DriveSyncReport{ConnectionID: m.machine.ConnectionID, MessageID: messageID, SessionID: session, BindingID: m.preparedFor(session), DriveSync: outcome}
	answer, err := m.machine.CLI.Post(m.ctx, "/v1/client/drive-sync", protocol.Encode(report))
	if err != nil {
		m.c.t.Fatalf("the machine's drive sync report: %v", err)
	}
	if _, err := answer.Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's drive sync report = %d %s: %v", answer.Status, answer.Body, err)
	}
}
