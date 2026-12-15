package integration

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

var mixedStormSeeds = []uint64{20261209, 4021, 77300161}

const (
	mixedStormTurns        = 30
	mixedStormWindow       = 64_000
	mixedStormCeilingUsage = 50_000
	mixedStormTurnLimit    = 30 * time.Second
	mixedStormMostReviews  = 2
	mixedStormCompactions  = 3
)

const (
	onEphemeral = "ephemeral"
	onMachine   = "persistent machine"
	onContainer = "persistent container"
)

const (
	cellRemoved        = "call on a removed computer"
	cellUnknown        = "call on a computer the Session never had"
	cellOffline        = "call on an offline persistent computer"
	cellWake           = "wake of an ephemeral machine that fell asleep"
	cellReclaim        = "new machine for an ephemeral computer whose machine was gone"
	cellAddedHot       = "call on a computer added while the Runtime lived"
	cellAddedCold      = "call on a computer added before a cold load"
	cellRemovedHot     = "call after a removal the living Runtime was told"
	cellRemovedCold    = "call after a removal a cold load read"
	cellCompacted      = "call after a compaction"
	cellOverlapKinds   = "overlap of two commands on computers of different kinds"
	cellOverlapRunning = "call on another computer while a command kept running"
	cellStdin          = "write_stdin to a command that kept running"
)

var mixedToken = regexp.MustCompile(`tok-[0-9]{4}`)

func mixedStormCells() []string {
	var cells []string
	for _, kind := range []string{onEphemeral, onMachine, onContainer} {
		cells = append(cells, "exec_command plain on "+kind)
		if kind == onMachine {
			cells = append(cells, "exec_command escalated on "+kind+", reviewer allows", "exec_command escalated on "+kind+", reviewer denies")
		} else {
			cells = append(cells, "exec_command escalated on "+kind+", run open without a gate")
		}
		cells = append(cells, "edit on "+kind+", developer allows", "edit on "+kind+", developer denies", "view_image on "+kind)
	}
	return append(cells, cellRemoved, cellUnknown, cellOffline, cellWake, cellReclaim, cellAddedHot, cellAddedCold,
		cellRemovedHot, cellRemovedCold, cellCompacted, cellOverlapKinds, cellOverlapRunning, cellStdin)
}

func mixedStormBlindSeeds(t *testing.T) []uint64 {
	t.Helper()
	if strings.TrimSpace(os.Getenv(stormSeedSetting)) != "" {
		var blind []uint64
		for _, seed := range stormSeedsOf(t, nil) {
			if !slices.Contains(mixedStormSeeds, seed) {
				blind = append(blind, seed)
			}
		}
		return blind
	}
	return []uint64{uint64(time.Now().UnixNano())}
}

type mixedDraws struct{ source *rand.ChaCha8 }

func mixedDrawsOf(seed uint64) mixedDraws {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	return mixedDraws{source: rand.NewChaCha8(key)}
}

func (d mixedDraws) IntN(n int) int {
	return int(d.source.Uint64() % uint64(n))
}

type mixedOutcome struct {
	reached map[string]int
	failed  bool
}

func TestAStormOnOneSessionOfEphemeralPersistentAndContainerComputersSendsEachCallOnlyToItsComputersMachineUnderItsPolicyAndGate(t *testing.T) {
	t.Parallel()
	engineBin(t)
	seeds := append(slices.Clone(mixedStormSeeds), mixedStormBlindSeeds(t)...)
	outcomes := make([]*mixedOutcome, len(seeds))
	started := time.Now()
	t.Run("seeds", func(t *testing.T) {
		for at, seed := range seeds {
			of := &mixedOutcome{reached: map[string]int{}}
			outcomes[at] = of
			t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
				besideOtherTests(t)
				defer func() { of.failed = t.Failed() }()
				aMixedStormOf(t, seed, of)
			})
		}
	})
	var failed []uint64
	var table strings.Builder
	fmt.Fprintf(&table, "%-80s", "cell")
	for _, seed := range seeds {
		fmt.Fprintf(&table, " %12d", seed)
	}
	for _, cell := range mixedStormCells() {
		fmt.Fprintf(&table, "\n%-80s", cell)
		for _, of := range outcomes {
			fmt.Fprintf(&table, " %12d", of.reached[cell])
		}
	}
	for at, of := range outcomes {
		if of.failed {
			failed = append(failed, seeds[at])
		}
	}
	t.Logf("the mixed storms of the seeds %v (own %v, the rest blind) ran %s and reached:\n%s", seeds, mixedStormSeeds, time.Since(started).Round(time.Millisecond), table.String())
	if len(failed) != 0 {
		t.Logf("the seeds %v failed; what the own seeds reached is not judged", failed)
		return
	}
	for _, cell := range mixedStormCells() {
		reached := 0
		for _, of := range outcomes[:len(mixedStormSeeds)] {
			reached += of.reached[cell]
		}
		if reached == 0 {
			t.Errorf("no own seed of %v reached the cell %q; want each cell at least once over the own seeds", mixedStormSeeds, cell)
		}
	}
}

type mixedInstance struct {
	name       string
	isolation  string
	id         string
	credential string
	key        string
	machine    *mixedMachine
	online     bool
	attached   *mixedComputer
	previous   *mixedComputer
	generation int
}

type mixedMachine struct {
	label    string
	instance string
	m        *connectedMachine
}

type mixedComputer struct {
	label            string
	id               string
	kind             string
	instance         *mixedInstance
	directory        string
	networking       string
	attached         bool
	added            bool
	coldSinceAdded   bool
	removed          bool
	coldSinceRemoved bool
	state            string
	current          string
	machine          *mixedMachine
	running          *mixedBackground
	expect           string
	expectCounted    bool
	requested        bool
}

type mixedBackground struct {
	call      *mixedCall
	number    int
	reads     bool
	readTurn  int
	endsAfter int
	r         *runningCommand
	machine   *mixedMachine
	reported  time.Time
	ended     time.Time
	stdin     *mixedCall
}

type mixedDelivery struct {
	machine  *mixedMachine
	kind     string
	payload  map[string]any
	at       time.Time
	answered time.Time
}

type mixedHeld struct {
	call        *mixedCall
	machine     *mixedMachine
	instruction toolInstruction
	delivery    *mixedDelivery
	released    bool
}

type mixedCall struct {
	token      string
	tool       string
	turn       int
	args       map[string]any
	computer   *mixedComputer
	named      string
	target     string
	escalated  bool
	gate       string
	answer     string
	words      string
	rationale  string
	dispatch   bool
	policy     map[string]any
	input      map[string]any
	result     string
	permission string
	background *mixedBackground
	reads      *mixedBackground
	pair       int
	partner    *mixedCall
	want       *mixedMachine
	cells      []string
	deliveries []*mixedDelivery
	problems   []string
	shade      uint8
}

func (call *mixedCall) String() string {
	on := call.named
	if call.computer != nil {
		on = call.computer.label + " " + call.computer.id
	}
	mode := ""
	if call.escalated {
		mode = " escalated"
	}
	if call.background != nil {
		mode += " kept running"
	}
	return fmt.Sprintf("%s of turn %d (%s%s on %s, %s)", call.token, call.turn, call.tool, mode, on, call.target)
}

type mixedStorm struct {
	t            *testing.T
	v            *conversation
	c            *engineChain
	seed         uint64
	random       mixedDraws
	started      time.Time
	lines        []string
	session      string
	recent       []map[string]any
	knownRests   map[string]bool
	instances    []*mixedInstance
	computers    []*mixedComputer
	machines     []*mixedMachine
	calls        []*mixedCall
	byToken      map[string]*mixedCall
	turnCalls    []*mixedCall
	seen         map[string]bool
	held         []*mixedHeld
	answered     map[string]bool
	backgrounds  []*mixedBackground
	running      *mixedBackground
	tokens       int
	added        int
	compactions  int
	compactDue   bool
	compacting   bool
	focus        *mixedComputer
	reached      map[string]int
	ephemerals   map[string]bool
	deregistered map[string]bool
	problems     []string
	replacements int
	stopped      bool
	turns        int
}

func aMixedStormOf(t *testing.T, seed uint64, outcome *mixedOutcome) {
	t.Helper()
	v := newRelayedConversation(t, upkeepRunsEverySecond, "TETRAL_RUNTIME_COMPACTION_BACKGROUND=false")
	s := &mixedStorm{t: t, v: v, c: v.c, seed: seed, random: mixedDrawsOf(seed), started: time.Now(),
		byToken: map[string]*mixedCall{}, seen: map[string]bool{}, answered: map[string]bool{}, reached: outcome.reached,
		ephemerals: map[string]bool{}, deregistered: map[string]bool{}, knownRests: map[string]bool{}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the mixed storm of seed %d failed; run it again with %s=%d. Its %d steps:\n%s", seed, stormSeedSetting, seed, len(s.lines), strings.Join(s.lines, "\n"))
			return
		}
		t.Logf("the mixed storm of seed %d, %d steps:\n%s", seed, len(s.lines), strings.Join(s.lines, "\n"))
	})
	defer s.judge()
	laptop := s.register("laptop", "sandboxed")
	s.register("desk", "sandboxed")
	box := s.register("box", "permissive")
	agent := s.c.createAgentAs(v.key, map[string]any{"name": "on mixed computers", "model": modelOf(anthropicModel, mixedStormWindow),
		"tools": []any{toolset("auto", map[string]map[string]any{
			"edit":       {"permission_policy": map[string]any{"type": "always_ask"}},
			"view_image": {"permission_policy": map[string]any{"type": "always_allow"}},
		})}})
	laptopEntry, laptopNetworking := s.persistentEntry(laptop, "/home/dev/project")
	boxEntry, _ := s.persistentEntry(box, "/srv/box")
	session, ids := s.c.createSessionOn(v.key, agent, laptopEntry, boxEntry, map[string]any{})
	s.session = session
	s.computers = []*mixedComputer{
		{label: "laptop", id: ids[0], kind: onMachine, instance: laptop, directory: "/home/dev/project", networking: laptopNetworking, attached: true},
		{label: "box", id: ids[1], kind: onContainer, instance: box, directory: "/srv/box", attached: true},
		{label: "E1", id: ids[2], kind: onEphemeral, directory: "/workspace", networking: "unrestricted", attached: true, state: "none"},
	}
	laptop.attached, box.attached = s.computers[0], s.computers[1]
	s.logf("seed %d: Session %s with laptop %s (%s networking), box %s and E1 %s", seed, session, ids[0], laptopNetworking, ids[1], ids[2])
	s.walk()
	if !s.stopped {
		s.archiveAndCheck()
	}
	t.Logf("the mixed storm of seed %d: %d turns, %d calls, %d compactions, in %s", seed, s.turns, len(s.calls), s.compactions, time.Since(s.started).Round(time.Millisecond))
}

func (s *mixedStorm) logf(format string, args ...any) {
	s.lines = append(s.lines, fmt.Sprintf("%7.3fs ", time.Since(s.started).Seconds())+fmt.Sprintf(format, args...))
}

func (s *mixedStorm) problem(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	s.problems = append(s.problems, text)
	s.logf("PROBLEM %s", text)
}

func (s *mixedStorm) callProblem(call *mixedCall, format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	call.problems = append(call.problems, text)
	s.logf("PROBLEM of %s: %s", call.token, text)
}

func (s *mixedStorm) stop(err error) {
	s.stopped = true
	s.problem("the storm stopped at turn %d: %v", s.turns, err)
}

func (s *mixedStorm) register(name, isolation string) *mixedInstance {
	id, credential, key := s.c.registerInstance(s.v.key, name, isolation)
	inst := &mixedInstance{name: name, isolation: isolation, id: id, credential: credential, key: key}
	s.instances = append(s.instances, inst)
	s.connectInstance(inst)
	return inst
}

func (s *mixedStorm) connectInstance(inst *mixedInstance) {
	inst.generation++
	label := fmt.Sprintf("%s#%d", inst.name, inst.generation)
	var m *connectedMachine
	if inst.isolation == "permissive" {
		m = s.c.connectContainerAs(label, inst.id, inst.credential, inst.key)
	} else {
		m = s.c.connectMachineAs(label, inst.id, inst.credential, inst.key)
	}
	inst.machine = &mixedMachine{label: label, instance: inst.id, m: m}
	inst.online = true
	s.machines = append(s.machines, inst.machine)
}

func (s *mixedStorm) persistentEntry(inst *mixedInstance, directory string) (map[string]any, string) {
	entry := map[string]any{"instance_id": inst.id, "working_directory": directory}
	if inst.isolation == "permissive" {
		return entry, ""
	}
	switch s.random.IntN(3) {
	case 1:
		entry["networking"] = map[string]any{"type": "blocked"}
	case 2:
		entry["networking"] = map[string]any{"type": "unrestricted"}
		return entry, "unrestricted"
	}
	return entry, "blocked"
}

func (s *mixedStorm) attached() []*mixedComputer {
	var found []*mixedComputer
	for _, computer := range s.computers {
		if computer.attached {
			found = append(found, computer)
		}
	}
	return found
}

func (s *mixedStorm) removed() []*mixedComputer {
	var found []*mixedComputer
	for _, computer := range s.computers {
		if computer.removed {
			found = append(found, computer)
		}
	}
	return found
}

func (s *mixedStorm) reachable() []*mixedComputer {
	var found []*mixedComputer
	for _, computer := range s.attached() {
		if computer.kind == onEphemeral || computer.instance.online {
			found = append(found, computer)
		}
	}
	return found
}

func (s *mixedStorm) pick(computers []*mixedComputer) *mixedComputer {
	return computers[s.random.IntN(len(computers))]
}

func (s *mixedStorm) walk() {
	for n := 1; n <= mixedStormTurns && !s.stopped; n++ {
		s.turns = n
		if err := s.disturb(n); err != nil {
			s.stop(err)
			return
		}
		compactNext := n >= 2 && n < mixedStormTurns && s.compactions < mixedStormCompactions && s.random.IntN(7) == 0
		calls := s.drawCalls(n)
		var ending []*mixedBackground
		for _, bg := range s.backgrounds {
			if bg.endsAfter == n && bg.ended.IsZero() {
				ending = append(ending, bg)
			}
		}
		if err := s.runTurn(n, calls, compactNext && len(ending) == 0); err != nil {
			s.stop(err)
			return
		}
		for at, bg := range ending {
			if err := s.endBackground(bg, compactNext && at == len(ending)-1); err != nil {
				s.stop(err)
				return
			}
		}
		s.compactDue = compactNext
	}
	if s.running != nil && !s.stopped {
		if err := s.endBackground(s.running, false); err != nil {
			s.stop(err)
		}
	}
}

func (s *mixedStorm) killRuntime(why string) {
	s.v.killRuntime()
	s.v.startRuntime()
	for _, computer := range s.computers {
		if computer.added {
			computer.coldSinceAdded = true
		}
		if computer.removed {
			computer.coldSinceRemoved = true
		}
	}
	s.logf("the Runtime was killed and another started (%s)", why)
}

func (s *mixedStorm) hotOrCold(what string) {
	if s.random.IntN(2) == 0 {
		s.killRuntime("right after " + what)
		return
	}
	s.logf("the Runtime lives on after %s", what)
}

func (s *mixedStorm) disturb(n int) error {
	for _, computer := range s.computers {
		computer.expect, computer.expectCounted, computer.requested = "", false, false
	}
	if n == 1 {
		s.logf("turn %d: no disturbance", n)
		return nil
	}
	if s.compactDue {
		s.compactDue, s.compacting = false, true
		s.compactions++
		s.logf("turn %d: the turn before reported usage at the ceiling, so this turn compacts first", n)
		return nil
	}
	type disturbance struct {
		weight int
		can    bool
		do     func() error
	}
	quiet := func(computers []*mixedComputer, ok func(*mixedComputer) bool) []*mixedComputer {
		var found []*mixedComputer
		for _, computer := range computers {
			if computer.running == nil && ok(computer) {
				found = append(found, computer)
			}
		}
		return found
	}
	var detached []*mixedInstance
	var offline []*mixedInstance
	for _, inst := range s.instances {
		if inst.attached == nil && (inst.previous == nil || s.closed(inst.previous)) {
			detached = append(detached, inst)
		}
		if !inst.online {
			offline = append(offline, inst)
		}
	}
	ephemeralCount := len(quiet(s.attached(), func(c *mixedComputer) bool { return c.kind == onEphemeral }))
	removable := quiet(s.attached(), func(*mixedComputer) bool { return true })
	goesOffline := quiet(s.attached(), func(c *mixedComputer) bool { return c.kind != onEphemeral && c.instance.online })
	sleeps := quiet(s.attached(), func(c *mixedComputer) bool { return c.kind == onEphemeral && c.state == "connected" })
	options := []disturbance{
		{2, true, func() error { s.logf("turn %d: no disturbance", n); return nil }},
		{2, ephemeralCount < 4, func() error { return s.addEphemeral(n) }},
		{2, len(detached) > 0, func() error { return s.addPersistent(n, detached[s.random.IntN(len(detached))]) }},
		{3, len(removable) > 0 && len(s.attached()) >= 3, func() error { return s.remove(n, s.pick(removable)) }},
		{2, true, func() error { s.killRuntime(fmt.Sprintf("before turn %d", n)); return nil }},
		{2, len(goesOffline) > 0, func() error { return s.offline(n, s.pick(goesOffline)) }},
		{3, len(offline) > 0, func() error { return s.online(n, offline[s.random.IntN(len(offline))]) }},
		{2, len(sleeps) > 0, func() error { return s.sleep(n, s.pick(sleeps)) }},
		{2, len(sleeps) > 0, func() error { return s.gone(n, s.pick(sleeps)) }},
	}
	total := 0
	for _, option := range options {
		if option.can {
			total += option.weight
		}
	}
	roll := s.random.IntN(total)
	for _, option := range options {
		if !option.can {
			continue
		}
		if roll < option.weight {
			return option.do()
		}
		roll -= option.weight
	}
	return nil
}

func (s *mixedStorm) computersPath() string { return "/v1/sessions/" + s.session + "/computers" }

func (s *mixedStorm) checkAdded(object map[string]any, kind, isolation, directory, networking string) {
	shown, _ := object["networking"].(map[string]any)
	var shownNetworking any
	if shown != nil {
		shownNetworking = shown["type"]
	}
	var wantNetworking any
	if networking != "" {
		wantNetworking = networking
	}
	if got, want := []any{object["kind"], object["isolation"], object["working_directory"], shownNetworking, object["association_state"]}, []any{kind, isolation, directory, wantNetworking, "attached"}; !reflect.DeepEqual(got, want) {
		s.problem("the added computer %v reads as %v; want %v", object["id"], got, want)
	}
	for _, computer := range s.computers {
		if computer.id == object["id"] {
			s.problem("the addition answered the computer id %v, which the Session had before as %s", object["id"], computer.label)
		}
	}
}

func (s *mixedStorm) closed(computer *mixedComputer) bool {
	answer := s.c.call(http.MethodGet, s.computersPath()+"/"+computer.id, apiKey(s.v.key), nil)
	return answer.status == http.StatusNotFound
}

func (s *mixedStorm) addEphemeral(n int) error {
	s.added++
	directory := fmt.Sprintf("/srv/e%d", s.added)
	entry := map[string]any{"working_directory": directory}
	networking := "unrestricted"
	switch s.random.IntN(3) {
	case 1:
		entry["networking"], networking = map[string]any{"type": "blocked"}, "blocked"
	case 2:
		entry["networking"] = map[string]any{"type": "unrestricted"}
	}
	answer := s.c.call(http.MethodPost, s.computersPath(), withIdempotencyKey(s.v.key, fmt.Sprintf("addition-%d", s.added)), entry)
	if answer.status != http.StatusCreated {
		return fmt.Errorf("add an ephemeral computer = %d %s", answer.status, answer.body)
	}
	object := answer.json(s.t)
	s.checkAdded(object, "ephemeral", "permissive", directory, networking)
	computer := &mixedComputer{label: fmt.Sprintf("E%d", s.added+1), id: object["id"].(string), kind: onEphemeral, directory: directory, networking: networking, attached: true, added: true, state: "none"}
	s.computers = append(s.computers, computer)
	s.focus = computer
	s.logf("turn %d: added the ephemeral computer %s %s in %s with %s networking", n, computer.label, computer.id, directory, networking)
	s.hotOrCold("the addition of " + computer.label)
	return nil
}

func (s *mixedStorm) addPersistent(n int, inst *mixedInstance) error {
	s.added++
	directory := fmt.Sprintf("/home/dev/w%d", s.added)
	kind, isolation := onMachine, "sandboxed"
	if inst.isolation == "permissive" {
		directory, kind, isolation = fmt.Sprintf("/srv/box%d", s.added), onContainer, "permissive"
	}
	entry, networking := s.persistentEntry(inst, directory)
	answer := s.c.call(http.MethodPost, s.computersPath(), withIdempotencyKey(s.v.key, fmt.Sprintf("addition-%d", s.added)), entry)
	if answer.status != http.StatusCreated {
		return fmt.Errorf("add the instance %s = %d %s", inst.name, answer.status, answer.body)
	}
	object := answer.json(s.t)
	s.checkAdded(object, "persistent", isolation, directory, networking)
	computer := &mixedComputer{label: fmt.Sprintf("%s-%d", inst.name, s.added), id: object["id"].(string), kind: kind, instance: inst, directory: directory, networking: networking, attached: true, added: true}
	inst.attached = computer
	s.computers = append(s.computers, computer)
	s.focus = computer
	s.logf("turn %d: added the instance %s as %s %s in %s (%s networking, online %v)", n, inst.name, computer.label, computer.id, directory, networking, inst.online)
	s.hotOrCold("the addition of " + computer.label)
	return nil
}

func (s *mixedStorm) remove(n int, computer *mixedComputer) error {
	answer := s.c.call(http.MethodDelete, s.computersPath()+"/"+computer.id, apiKey(s.v.key), nil)
	if answer.status != http.StatusAccepted && answer.status != http.StatusNoContent {
		return fmt.Errorf("remove the computer %s = %d %s", computer.label, answer.status, answer.body)
	}
	computer.attached, computer.removed, computer.coldSinceRemoved = false, true, false
	if computer.instance != nil {
		computer.instance.attached, computer.instance.previous = nil, computer
	}
	s.focus = computer
	s.logf("turn %d: removed the computer %s %s (%d)", n, computer.label, computer.id, answer.status)
	s.hotOrCold("the removal of " + computer.label)
	return nil
}

func (s *mixedStorm) offline(n int, computer *mixedComputer) error {
	computer.instance.machine.m.losesItsLease()
	computer.instance.online = false
	s.focus = computer
	s.logf("turn %d: the machine %s of %s went offline", n, computer.instance.machine.label, computer.label)
	return nil
}

func (s *mixedStorm) online(n int, inst *mixedInstance) error {
	s.connectInstance(inst)
	if inst.attached != nil {
		s.focus = inst.attached
	}
	s.logf("turn %d: the instance %s is online again as %s", n, inst.name, inst.machine.label)
	return nil
}

func (s *mixedStorm) sleep(n int, computer *mixedComputer) error {
	computer.machine.m.losesItsLease()
	computer.state = "asleep"
	s.focus = computer
	s.logf("turn %d: the ephemeral machine %s of %s fell asleep", n, computer.machine.label, computer.label)
	return nil
}

func (s *mixedStorm) gone(n int, computer *mixedComputer) error {
	if deleted := s.c.call(http.MethodDelete, "/v1/instances/"+computer.current, apiKey(s.v.key), nil); deleted.status != http.StatusNoContent {
		return fmt.Errorf("deregister the ephemeral instance %s of %s = %d %s", computer.current, computer.label, deleted.status, deleted.body)
	}
	computer.machine.m.machine.Close()
	s.deregistered[computer.current] = true
	computer.state = "gone"
	s.focus = computer
	s.replacements++
	s.logf("turn %d: the ephemeral machine %s of %s is gone (instance %s deregistered)", n, computer.machine.label, computer.label, computer.current)
	return s.until("the Session shows the computer "+computer.label+" replaced", func() bool {
		return s.replacementsShown() >= s.replacements
	})
}

func (s *mixedStorm) replacementsShown() int {
	query := url.Values{"limit": {"100"}, "types[]": {"session.computer_replaced"}}
	answer := s.c.call(http.MethodGet, "/v1/sessions/"+s.session+"/events?"+query.Encode(), apiKey(s.v.key), nil)
	if answer.status != http.StatusOK {
		s.t.Fatalf("list the Session's replacements of computers: %d %s", answer.status, answer.body)
	}
	listed, _ := answer.json(s.t)["data"].([]any)
	return len(listed)
}

func (s *mixedStorm) until(what string, done func() bool) error {
	deadline := time.Now().Add(mixedStormTurnLimit)
	for !done() {
		if time.Now().After(deadline) {
			return fmt.Errorf("%s within %s", what, mixedStormTurnLimit)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

func (s *mixedStorm) drawCalls(n int) []*mixedCall {
	var calls []*mixedCall
	reachable := s.reachable()
	if len(reachable) >= 2 && s.random.IntN(5) < 2 {
		first := s.pick(reachable)
		var others, otherKinds []*mixedComputer
		for _, computer := range reachable {
			if computer != first {
				others = append(others, computer)
				if computer.kind != first.kind {
					otherKinds = append(otherKinds, computer)
				}
			}
		}
		second := s.pick(others)
		if len(otherKinds) > 0 {
			second = s.pick(otherKinds)
		}
		a, b := s.newCall(n, "exec_command", first, first.id, false), s.newCall(n, "exec_command", second, second.id, false)
		a.pair, b.pair, a.partner, b.partner = 1, 2, b, a
		calls = append(calls, a, b)
	}
	if s.running == nil && n < mixedStormTurns && len(reachable) > 0 && s.random.IntN(10) < 3 {
		computer := s.pick(reachable)
		bg := &mixedBackground{number: 1000 + len(s.backgrounds), reads: s.random.IntN(2) == 0, endsAfter: n + 1 + s.random.IntN(2)}
		if bg.reads {
			bg.readTurn = n + 1
		}
		bg.call = s.newBackground(n, computer, bg)
		s.backgrounds = append(s.backgrounds, bg)
		s.running, computer.running = bg, bg
		calls = append(calls, bg.call)
	}
	if bg := s.running; bg != nil && bg.reads && bg.readTurn == n {
		calls = append(calls, s.newStdin(n, bg))
	}
	reviewed, asked := 0, 0
	for _, call := range calls {
		if call.gate == "reviewer" {
			reviewed++
		}
	}
	total := max(1+s.random.IntN(4), len(calls)+1)
	for len(calls) < total {
		calls = append(calls, s.freeCall(n, &reviewed, &asked))
	}
	return calls
}

func (s *mixedStorm) freeCall(n int, reviewed, asked *int) *mixedCall {
	tool := "exec_command"
	switch roll := s.random.IntN(20); {
	case roll >= 15:
		tool = "view_image"
	case roll >= 9:
		tool = "edit"
	}
	var computer *mixedComputer
	named := ""
	removed := s.removed()
	switch roll := s.random.IntN(100); {
	case s.focus != nil:
		computer, s.focus = s.focus, nil
	case roll < 10 && len(removed) > 0:
		computer = s.pick(removed)
	case roll < 18 || len(s.attached()) == 0:
		s.tokens++
		named = fmt.Sprintf("comp_nowhere%04d", s.tokens)
	default:
		computer = s.pick(s.attached())
	}
	if computer != nil {
		named = computer.id
	}
	escalated := tool == "exec_command" && s.random.IntN(5) < 2
	machineCall := computer != nil && computer.attached
	if escalated && machineCall && computer.kind == onMachine {
		if *asked > 0 || *reviewed >= mixedStormMostReviews {
			escalated = false
		} else {
			*reviewed++
		}
	}
	if tool == "edit" && machineCall {
		if *reviewed > 0 {
			tool = "view_image"
		} else {
			*asked++
		}
	}
	return s.newCall(n, tool, computer, named, escalated)
}

func (s *mixedStorm) token() string {
	s.tokens++
	return fmt.Sprintf("tok-%04d", s.tokens)
}

func (s *mixedStorm) newCall(n int, tool string, computer *mixedComputer, named string, escalated bool) *mixedCall {
	token := s.token()
	call := &mixedCall{token: token, tool: tool, turn: n, computer: computer, named: named, escalated: escalated, shade: uint8(20 + s.tokens%200)}
	switch tool {
	case "exec_command":
		call.args = map[string]any{"cmd": "run " + token, "computer_id": named}
		if escalated {
			call.args["sandbox_permissions"], call.args["justification"] = "require_escalated", "needs more for "+token
		}
	case "edit":
		call.args = map[string]any{"path": "notes/" + token + ".txt", "old_string": "a", "new_string": "b", "computer_id": named}
	case "view_image":
		call.args = map[string]any{"path": "shots/" + token + ".png", "computer_id": named}
	}
	s.expect(call)
	s.calls = append(s.calls, call)
	s.byToken[token] = call
	return call
}

func (s *mixedStorm) newBackground(n int, computer *mixedComputer, bg *mixedBackground) *mixedCall {
	call := s.newCall(n, "exec_command", computer, computer.id, false)
	call.background = bg
	call.result = fmt.Sprintf("ok Wall time: N seconds\nProcess running with session ID %d\nStdout:\nup %s\n", bg.number, call.token)
	return call
}

func (s *mixedStorm) newStdin(n int, bg *mixedBackground) *mixedCall {
	call := &mixedCall{token: s.token(), tool: "write_stdin", turn: n, computer: bg.call.computer, named: bg.call.computer.id, target: "attached",
		args: map[string]any{"session_id": bg.number}, permission: "allow", dispatch: true, reads: bg, cells: []string{cellStdin}}
	call.result = fmt.Sprintf("ok Wall time: N seconds\nProcess running with session ID %d\nStdout:\nstill %s\n", bg.number, call.token)
	bg.stdin = call
	s.calls = append(s.calls, call)
	return call
}

func (s *mixedStorm) policyOf(computer *mixedComputer, escalated bool) map[string]any {
	if computer.kind != onMachine || escalated {
		return map[string]any{"schema_version": float64(1), "filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read_write"}}}, "network": map[string]any{"mode": "direct"}}
	}
	rules := []any{map[string]any{"path": "/", "access": "read"}, map[string]any{"path": computer.directory, "access": "read_write"}}
	if computer.directory == "/" {
		rules = []any{map[string]any{"path": "/", "access": "read_write"}}
	}
	mode := "disabled"
	if computer.networking == "unrestricted" {
		mode = "direct"
	}
	return map[string]any{"schema_version": float64(1), "filesystem": map[string]any{"rules": rules}, "network": map[string]any{"mode": mode}}
}

func (s *mixedStorm) expect(call *mixedCall) {
	computer := call.computer
	if computer == nil || !computer.attached {
		call.permission = "deny"
		call.result = "error Unknown computer_id " + call.named + ": it is not one of this session's computers."
		switch {
		case computer == nil:
			call.target = "unknown"
			call.cells = []string{cellUnknown}
		case computer.coldSinceRemoved:
			call.target = "removed"
			call.cells = []string{cellRemoved, cellRemovedCold}
		default:
			call.target = "removed"
			call.cells = []string{cellRemoved, cellRemovedHot}
		}
		return
	}
	call.target = "attached"
	kind := computer.kind
	approved := false
	var cell string
	switch {
	case call.tool == "exec_command" && call.escalated && kind == onMachine:
		call.gate = "reviewer"
		call.rationale = "Judged " + call.token + "."
		if s.random.IntN(2) == 0 {
			call.answer = "deny"
			call.permission = "deny"
			call.result = "error " + deniedBecause("exec_command", call.rationale)
			call.cells = []string{"exec_command escalated on " + kind + ", reviewer denies"}
			return
		}
		call.answer, call.permission, approved = "allow", "allow", true
		cell = "exec_command escalated on " + kind + ", reviewer allows"
	case call.tool == "exec_command" && call.escalated:
		call.permission = "allow"
		cell = "exec_command escalated on " + kind + ", run open without a gate"
	case call.tool == "exec_command":
		call.permission = "allow"
		cell = "exec_command plain on " + kind
	case call.tool == "edit":
		call.gate, call.permission = "developer", "ask"
		if s.random.IntN(2) == 0 {
			call.answer = "deny"
			call.result = "error The user denied this tool call."
			if s.random.IntN(2) == 0 {
				call.words = "Not " + call.token + " now."
				call.result = "error " + call.words
			}
			call.cells = []string{"edit on " + kind + ", developer denies"}
			return
		}
		call.answer = "allow"
		cell = "edit on " + kind + ", developer allows"
	default:
		call.permission = "allow"
		cell = "view_image on " + kind
	}
	call.policy = s.policyOf(computer, approved)
	if computer.added && computer.coldSinceAdded {
		call.cells = append(call.cells, cellAddedCold)
	} else if computer.added {
		call.cells = append(call.cells, cellAddedHot)
	}
	if s.compacting {
		call.cells = append(call.cells, cellCompacted)
	}
	if kind != onEphemeral && !computer.instance.online {
		call.result = "error The tool call was not executed: computer offline"
		call.cells = append(call.cells, cellOffline)
		return
	}
	call.dispatch = true
	call.cells = append(call.cells, cell)
	if kind == onEphemeral && computer.state != "connected" {
		computer.expect = "new"
		if computer.state == "asleep" {
			computer.expect = "wake"
		}
		if !computer.expectCounted {
			computer.expectCounted = true
			switch computer.state {
			case "asleep":
				call.cells = append(call.cells, cellWake)
			case "gone":
				call.cells = append(call.cells, cellReclaim)
			}
		}
	}
	switch call.tool {
	case "exec_command":
		call.input = map[string]any{"cmd": call.args["cmd"], "cwd": computer.directory, "on_wait_expiry": "detach"}
		call.result = "ok Wall time: N seconds\nProcess exited with code 0\nStdout:\nout " + call.token + "\n"
	case "edit":
		call.input = map[string]any{"path": call.args["path"], "old_string": "a", "new_string": "b"}
		call.result = "ok Edited " + call.args["path"].(string) + "\nReplacements: 1\nBytes written: 5"
	case "view_image":
		call.input = map[string]any{"path": call.args["path"]}
		call.result = "ok <image>"
	}
}

func mixedCalledID(n int) string   { return fmt.Sprintf("turn %03d calls", n) }
func mixedAnsweredID(n int) string { return fmt.Sprintf("turn %03d answered", n) }

func (s *mixedStorm) runTurn(n int, calls []*mixedCall, reportsTheCeiling bool) error {
	s.turnCalls, s.held = calls, nil
	described := make([]string, len(calls))
	for i, call := range calls {
		described[i] = call.String()
		if call.gate != "" {
			described[i] += " " + call.gate + " " + call.answer
		}
	}
	s.logf("turn %d calls: %s", n, strings.Join(described, "; "))
	marker := fmt.Sprintf("[turn %03d]", n)
	if s.compacting {
		prompt := firstSummaryPrompt
		if s.compactions > 1 {
			prompt = laterSummaryPrompt
		}
		s.v.provider.expect(providerExpectation{ID: fmt.Sprintf("turn %03d summary", n), Route: "anthropic-messages", Contains: prompt,
			Answer: textReply(fmt.Sprintf("## Objective\nKeep the work up to turn %d.", n))})
	}
	events := []providerReplyEvent{{Type: "text", Text: fmt.Sprintf("Turn %d.", n)}}
	for _, call := range calls {
		events = append(events, callOf(call.tool, call.args))
		if call.gate == "reviewer" {
			answer := verdict(call.answer, "low", call.rationale)
			if call.answer == "deny" {
				answer = denying(call.rationale)
			}
			s.v.provider.expect(providerExpectation{ID: "review of " + call.token, Route: reviewerRoute, Credential: openaiPlatformKey,
				Review: &providerReview{Action: quoted(call.args)}, Answer: answer})
		}
	}
	s.v.provider.expect(providerExpectation{ID: mixedCalledID(n), Route: "anthropic-messages", Contains: marker, Answer: providerAnswer{Kind: "reply", Events: events}})
	final := textReply(fmt.Sprintf("Turn %d done.", n))
	if reportsTheCeiling {
		final.Usage = &providerUsage{InputTokens: mixedStormCeilingUsage, OutputTokens: 20}
	}
	s.v.provider.expect(providerExpectation{ID: mixedAnsweredID(n), Route: "anthropic-messages", Contains: marker, Answer: final})
	s.knowTheRests()
	s.c.sendMessage(s.v.key, s.session, marker+" go on")
	err := s.drive(fmt.Sprintf("turn %d rests", n))
	s.compacting = false
	for _, call := range calls {
		if !call.dispatch || call.computer == nil {
			continue
		}
		if call.computer.kind == onEphemeral {
			call.want = call.computer.machine
		} else {
			call.want = call.computer.instance.machine
		}
	}
	for _, computer := range s.computers {
		if computer.expect != "" && !computer.requested {
			for _, call := range calls {
				if call.computer == computer && call.dispatch {
					s.callProblem(call, "no machine was asked for the ephemeral computer %s, whose machine was %s; want one request %q", computer.label, computer.state, computer.expect)
				}
			}
		}
	}
	return err
}

func (s *mixedStorm) refresh() {
	query := url.Values{"limit": {"100"}, "order": {"desc"}, "types[]": {"agent.tool_use,session.status_idle"}}
	answer := s.c.call(http.MethodGet, "/v1/sessions/"+s.session+"/events?"+query.Encode(), apiKey(s.v.key), nil)
	if answer.status != http.StatusOK {
		s.t.Fatalf("list the Session's latest events: %d %s", answer.status, answer.body)
	}
	listed, _ := answer.json(s.t)["data"].([]any)
	s.recent = s.recent[:0]
	for at := len(listed) - 1; at >= 0; at-- {
		event, _ := listed[at].(map[string]any)
		s.recent = append(s.recent, event)
	}
}

func (s *mixedStorm) recentOf(kind string) []map[string]any {
	var found []map[string]any
	for _, event := range s.recent {
		if event["type"] == kind {
			found = append(found, event)
		}
	}
	return found
}

func (s *mixedStorm) newRests() int {
	count := 0
	for _, event := range s.recentOf("session.status_idle") {
		id, _ := event["id"].(string)
		if reason, _ := event["stop_reason"].(map[string]any); reason["type"] == "end_turn" && !s.knownRests[id] {
			count++
		}
	}
	return count
}

func (s *mixedStorm) knowTheRests() {
	s.refresh()
	for _, event := range s.recentOf("session.status_idle") {
		id, _ := event["id"].(string)
		s.knownRests[id] = true
	}
}

func (s *mixedStorm) drive(what string) error {
	deadline := time.Now().Add(mixedStormTurnLimit)
	for {
		s.takeInstructions()
		s.releaseHeld()
		if err := s.serveRequests(); err != nil {
			return err
		}
		s.refresh()
		s.answerGates()
		if rested := s.newRests(); rested > 1 {
			return fmt.Errorf("%s: %d turns came to rest; want one", what, rested)
		} else if rested == 1 {
			return nil
		}
		if time.Now().After(deadline) {
			last := transcript(s.recent)
			return fmt.Errorf("%s within %s; the Session last showed %q", what, mixedStormTurnLimit, last[max(0, len(last)-8):])
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (s *mixedStorm) takeInstructions() {
	for _, machine := range s.machines {
		for {
			select {
			case event := <-machine.m.tools:
				var envelope struct {
					Type      string         `json:"type"`
					MessageID string         `json:"message_id"`
					Payload   map[string]any `json:"payload"`
				}
				if err := json.Unmarshal(event.Data, &envelope); err != nil {
					s.problem("the machine %s was sent an instruction that is no JSON: %v", machine.label, err)
					continue
				}
				s.instructed(machine, toolInstruction{event: event, kind: envelope.Type, message: envelope.MessageID, payload: envelope.Payload})
				continue
			default:
			}
			break
		}
	}
}

func (s *mixedStorm) instructed(machine *mixedMachine, instruction toolInstruction) {
	delivery := &mixedDelivery{machine: machine, kind: instruction.kind, payload: instruction.payload, at: time.Now()}
	switch instruction.kind {
	case "tool.execute":
		input, _ := instruction.payload["input"].(map[string]any)
		call := s.byToken[mixedToken.FindString(quoted(input))]
		if call == nil {
			s.problem("the machine %s was sent %v %v, which no call of the storm made", machine.label, instruction.payload["tool"], input)
			s.respond(machine, instruction, nil, delivery)
			return
		}
		call.deliveries = append(call.deliveries, delivery)
		s.logf("%s reached %s: %v %v under %s", call.token, machine.label, instruction.payload["tool"], input, quoted(instruction.payload["sandbox_policy"]))
		switch {
		case len(call.deliveries) > 1:
			s.callProblem(call, "the machine %s was sent the call again", machine.label)
		case call.background != nil:
			bg := call.background
			played := enginetest.CaseRanThenEnded
			if bg.reads {
				played = enginetest.CaseOutputRead
			}
			bg.r, bg.machine = machine.m.plays(played, instruction), machine
			bg.r.keepsRunning("up " + call.token + "\n")
			bg.reported = time.Now()
			delivery.answered = bg.reported
		case call.pair != 0:
			s.held = append(s.held, &mixedHeld{call: call, machine: machine, instruction: instruction, delivery: delivery})
		default:
			s.respond(machine, instruction, call, delivery)
		}
	case "tool.stdin":
		for _, bg := range s.backgrounds {
			if bg.r == nil || bg.r.started.payload["task_id"] != instruction.payload["task_id"] {
				continue
			}
			call := bg.stdin
			if call == nil {
				s.problem("the machine %s was sent input to the command %d, which no call wrote to", machine.label, bg.number)
				return
			}
			call.deliveries = append(call.deliveries, delivery)
			s.logf("%s reached %s: input to the command %d under %s", call.token, machine.label, bg.number, quoted(instruction.payload["sandbox_policy"]))
			if machine != bg.machine || len(call.deliveries) > 1 {
				s.callProblem(call, "the input reached %s; want it once at %s, where the command %d runs", machine.label, bg.machine.label, bg.number)
				return
			}
			bg.r.answers(instruction, "running", "still "+call.token+"\n", nil, nil)
			delivery.answered = time.Now()
			return
		}
		s.problem("the machine %s was sent input to the task %v, which runs no command of the storm", machine.label, instruction.payload["task_id"])
	default:
		s.problem("the machine %s was sent %s %v; want no such instruction", machine.label, instruction.kind, instruction.payload)
	}
}

func (s *mixedStorm) respond(machine *mixedMachine, instruction toolInstruction, call *mixedCall, delivery *mixedDelivery) {
	token, shade := "", uint8(1)
	if call != nil {
		token, shade = call.token, call.shade
	}
	switch instruction.payload["tool"] {
	case "edit":
		machine.m.edits(instruction)
	case "view_image":
		machine.m.views(instruction, picture(s.t, shade), nil)
	default:
		machine.m.ends(instruction, 0, "out "+token+"\n", "")
	}
	delivery.answered = time.Now()
}

func (s *mixedStorm) releaseHeld() {
	for _, held := range s.held {
		if held.released {
			continue
		}
		partner := held.call.partner
		reached := len(partner.deliveries) > 0
		if held.call.pair == 2 && reached || held.call.pair == 1 && reached && !partner.deliveries[0].answered.IsZero() {
			held.released = true
			s.respond(held.machine, held.instruction, held.call, held.delivery)
			s.logf("%s answered at %s", held.call.token, held.machine.label)
		}
	}
}

func (s *mixedStorm) computerOf(id string) *mixedComputer {
	for _, computer := range s.computers {
		if computer.id == id {
			return computer
		}
	}
	return nil
}

func (s *mixedStorm) serveRequests() error {
	for _, request := range s.c.instanceRequests(s.v.key) {
		if s.seen[request.id] {
			continue
		}
		s.seen[request.id] = true
		s.logf("a machine is asked for: %+v", request)
		computer := s.computerOf(request.computer)
		var concerned []*mixedCall
		for _, call := range s.turnCalls {
			if call.computer != nil && call.computer.id == request.computer {
				concerned = append(concerned, call)
			}
		}
		wanted := computer != nil && computer.kind == onEphemeral && computer.expect == request.kind && !computer.requested &&
			request.session == s.session && (request.kind != "wake" || request.instance == computer.current)
		if !wanted {
			text := fmt.Sprintf("a machine was asked for as %+v", request)
			if computer != nil {
				text += fmt.Sprintf(" for the %s %s, whose machine is %q online %v; want %q", computer.kind, computer.label, computer.state, computer.instance != nil && computer.instance.online, computer.expect)
			}
			for _, call := range concerned {
				s.callProblem(call, "%s", text)
			}
			if len(concerned) == 0 {
				s.problem("%s, for no call of the turn", text)
			}
			return fmt.Errorf("%s", text)
		}
		computer.requested = true
		claimed := s.c.claim(s.v.key, request.id, "worker-1")
		if claimed.directory != computer.directory || claimed.networking != computer.networking ||
			request.kind == "wake" && claimed.instance != computer.current || request.kind == "new" && s.ephemerals[claimed.instance] {
			for _, call := range concerned {
				s.callProblem(call, "the claim of the %s request for %s gave the instance %s in %q with %q networking; want %s in %q with %q networking",
					request.kind, computer.label, claimed.instance, claimed.directory, claimed.networking, map[bool]string{true: "its instance " + computer.current, false: "a new instance"}[request.kind == "wake"], computer.directory, computer.networking)
			}
		}
		label := fmt.Sprintf("sandbox of %s (%s)", computer.label, request.kind)
		machine := &mixedMachine{label: label, instance: claimed.instance, m: s.c.connectMachineAs(label, claimed.instance, claimed.credential, claimed.connectionKey)}
		s.machines = append(s.machines, machine)
		computer.machine, computer.current, computer.state = machine, claimed.instance, "connected"
		s.ephemerals[claimed.instance] = true
		s.logf("claimed %s for %s and connected it", claimed.instance, computer.label)
	}
	return nil
}

func (s *mixedStorm) callOfUse(event map[string]any) *mixedCall {
	input, _ := event["input"].(map[string]any)
	if event["name"] == "write_stdin" {
		for _, bg := range s.backgrounds {
			if number, _ := input["session_id"].(float64); bg.stdin != nil && int(number) == bg.number {
				return bg.stdin
			}
		}
		return nil
	}
	return s.byToken[mixedToken.FindString(quoted(input))]
}

func (s *mixedStorm) answerGates() {
	for _, event := range s.recentOf("agent.tool_use") {
		id, _ := event["id"].(string)
		if s.answered[id] || event["evaluated_permission"] != "ask" {
			continue
		}
		s.answered[id] = true
		call := s.callOfUse(event)
		answer, words := "deny", (*string)(nil)
		if call == nil || call.gate != "developer" {
			s.problem("the developer was asked about the call %s %v, which no gate of the storm asks the developer about", event["name"], event["input"])
		} else {
			answer = call.answer
			if call.words != "" {
				words = &call.words
			}
		}
		if sent := s.c.answerCall(s.v.key, s.session, id, answer, words); sent.status != http.StatusOK {
			s.problem("the developer's %s of %s = %d %s", answer, id, sent.status, sent.body)
		}
		s.logf("the developer answered %s: %s", id, answer)
	}
}

func (s *mixedStorm) endBackground(bg *mixedBackground, reportsTheCeiling bool) error {
	s.turnCalls, s.held = nil, nil
	if bg.r == nil {
		return fmt.Errorf("the command %d of %s never reached a machine", bg.number, bg.call.token)
	}
	reply := textReply(fmt.Sprintf("Command %d ended.", bg.number))
	if reportsTheCeiling {
		reply.Usage = &providerUsage{InputTokens: mixedStormCeilingUsage, OutputTokens: 20}
	}
	s.v.provider.expect(providerExpectation{ID: fmt.Sprintf("told the end of %d", bg.number), Route: "anthropic-messages",
		Contains: fmt.Sprintf("Process with session ID %d has ended.", bg.number), Answer: reply})
	s.knowTheRests()
	bg.r.ends(2, 0, "bye "+bg.call.token+"\n")
	bg.ended = time.Now()
	s.running, bg.call.computer.running = nil, nil
	s.logf("the command %d of %s on %s ended", bg.number, bg.call.token, bg.machine.label)
	return s.drive(fmt.Sprintf("the turn the end of the command %d began rests", bg.number))
}

func (s *mixedStorm) archiveAndCheck() {
	c := s.c
	c.archive(s.v.key, s.session)
	s.logf("archived the Session")
	for instance := range s.ephemerals {
		if s.deregistered[instance] {
			continue
		}
		if err := s.until("the ephemeral instance "+instance+" is unused after the archive", func() bool {
			return c.instanceShows(s.v.key, instance)[3] == true
		}); err != nil {
			s.problem("%v: it reads %v", err, c.instanceShows(s.v.key, instance))
		}
	}
	for _, inst := range s.instances {
		if shown := c.instanceShows(s.v.key, inst.id); shown[3] != false || shown[0] != "persistent" {
			s.problem("after the archive the persistent instance %s reads %v; want it persistent and not unused", inst.name, shown)
		}
	}
	if left := c.instanceRequests(s.v.key); len(left) != 0 {
		s.problem("after the archive the instance requests %v are open; want none", left)
	}
	for what, query := range map[string]string{
		"calls not resolved or cancelled": `SELECT count(*) FROM session_tool_calls WHERE session_id=$1 AND status NOT IN ('resolved','cancelled')`,
		"instructions not ended":          `SELECT count(*) FROM session_tool_dispatches WHERE session_id=$1 AND state NOT IN ('ended','reported')`,
		"machine results not consumed":    `SELECT count(*) FROM session_runtime_tool_results WHERE session_id=$1 AND execution_state <> 'consumed'`,
		"commands still running":          `SELECT count(*) FROM session_background_tasks WHERE session_id=$1 AND status = 'running'`,
	} {
		if left := c.count(query, s.session); left != 0 {
			s.problem("after the archive the Session has %d %s; want none", left, what)
		}
	}
	if got, want := len(c.summariesOf(s.session)), s.compactions; got != want {
		s.problem("the Session stored the summaries %q; want %d swapped in", c.summariesOf(s.session), want)
	}
	s.takeInstructions()
}

type askedBlock struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	ToolUseID string          `json:"tool_use_id"`
	IsError   bool            `json:"is_error"`
	Content   json.RawMessage `json:"content"`
}

func (s *mixedStorm) modelSaw(call *mixedCall, body string) []string {
	var request struct {
		Messages []struct {
			Content []askedBlock `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		return []string{"unreadable request: " + err.Error()}
	}
	var blocks []askedBlock
	for _, message := range request.Messages {
		blocks = append(blocks, message.Content...)
	}
	var uses []string
	for _, block := range blocks {
		if block.Type != "tool_use" {
			continue
		}
		var input map[string]any
		_ = json.Unmarshal(block.Input, &input)
		mine := mixedToken.FindString(string(block.Input)) == call.token
		if call.reads != nil {
			number, _ := input["session_id"].(float64)
			mine = block.Name == "write_stdin" && int(number) == call.reads.number
		}
		if mine {
			uses = append(uses, block.ID)
		}
	}
	if len(uses) != 1 {
		return []string{fmt.Sprintf("%d calls", len(uses))}
	}
	var seen []string
	for _, block := range blocks {
		if block.Type == "tool_result" && block.ToolUseID == uses[0] {
			outcome := "ok"
			if block.IsError {
				outcome = "error"
			}
			seen = append(seen, outcome+" "+wallTime.ReplaceAllString(resultContent(block.Content), "Wall time: N seconds"))
		}
	}
	return seen
}

func (s *mixedStorm) modelShouldSee(call *mixedCall) string {
	outcome, text, _ := strings.Cut(call.result, " ")
	if text == "<image>" {
		return fmt.Sprintf("%s image image/png sha256:%x", outcome, sha256.Sum256(picture(s.t, call.shade)))
	}
	return outcome + " " + quoted(text)
}

func (s *mixedStorm) judge() {
	t, c := s.t, s.c
	if s.session == "" {
		return
	}
	state, err := s.v.provider.state()
	if err != nil {
		t.Errorf("the fake provider's state: %v", err)
	}
	answeredTurns := map[string]string{}
	reviews := map[string]int{}
	for _, arrival := range state.Arrivals {
		if strings.HasSuffix(arrival.Expectation, " answered") {
			answeredTurns[arrival.Expectation] = arrival.Body
		}
		if arrival.Role == "reviewer" && arrival.Review != nil {
			reviews[mixedToken.FindString(arrival.Review.Action)]++
		}
	}
	events := c.sessionEvents(s.v.key, s.session)
	uses := map[*mixedCall][]map[string]any{}
	results := map[string][]map[string]any{}
	confirmations := map[string]int{}
	used := map[string]bool{}
	for _, event := range events {
		switch event["type"] {
		case "agent.tool_use":
			id, _ := event["id"].(string)
			used[id] = true
			if call := s.callOfUse(event); call != nil {
				uses[call] = append(uses[call], event)
			} else {
				s.problem("the Session shows the call %s %v, which no turn of the storm made", event["name"], event["input"])
			}
		case "agent.tool_result":
			id, _ := event["tool_use_id"].(string)
			results[id] = append(results[id], event)
		case "user.tool_confirmation":
			id, _ := event["tool_use_id"].(string)
			confirmations[id]++
		}
	}
	for id, listed := range results {
		if !used[id] {
			s.problem("the Session shows %d results of %s, which is no call it shows", len(listed), id)
		}
	}
	for _, bg := range s.backgrounds {
		if bg.r == nil || bg.ended.IsZero() {
			continue
		}
		for _, call := range s.calls {
			if call.computer == bg.call.computer || len(call.deliveries) != 1 || call.deliveries[0].answered.IsZero() {
				continue
			}
			if delivery := call.deliveries[0]; delivery.machine != bg.machine && delivery.at.After(bg.reported) && delivery.answered.Before(bg.ended) {
				bg.call.cells = append(bg.call.cells, cellOverlapRunning)
				break
			}
		}
	}
	for _, call := range s.calls {
		if call.pair != 1 {
			continue
		}
		second := call.partner
		if len(call.deliveries) == 1 && len(second.deliveries) == 1 {
			a, b := call.deliveries[0], second.deliveries[0]
			if a.answered.IsZero() || b.answered.IsZero() || !a.at.Before(b.answered) || a.answered.Before(b.answered) {
				s.callProblem(call, "with %s it did not overlap: it reached its machine at %s and was answered at %s, %s reached its machine at %s and was answered at %s",
					second.token, a.at.Format(time.StampMicro), a.answered.Format(time.StampMicro), second.token, b.at.Format(time.StampMicro), b.answered.Format(time.StampMicro))
			} else if call.computer.kind != second.computer.kind {
				call.cells = append(call.cells, cellOverlapKinds)
			}
		}
	}
	for _, call := range s.calls {
		problems := slices.Clone(call.problems)
		fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
		listed := uses[call]
		if len(listed) != 1 {
			fail("the Session shows it %d times; want once", len(listed))
		}
		if len(listed) >= 1 {
			use := listed[0]
			id, _ := use["id"].(string)
			if use["evaluated_permission"] != call.permission {
				fail("it was judged %v; want %s", use["evaluated_permission"], call.permission)
			}
			got := results[id]
			if len(got) != 1 {
				fail("the Session shows %d results of it; want one", len(got))
			} else if line := timeless(transcript(got))[0]; line != "agent.tool_result "+call.result {
				fail("its result is %q; want %q", line, "agent.tool_result "+call.result)
			}
			if want := map[bool]int{true: 1, false: 0}[call.gate == "developer"]; confirmations[id] != want {
				fail("the developer answered it %d times; want %d", confirmations[id], want)
			}
		}
		if want := map[bool]int{true: 1, false: 0}[call.gate == "reviewer"]; call.reads == nil && reviews[call.token] != want {
			fail("the Approval Reviewer was asked about it %d times; want %d", reviews[call.token], want)
		}
		var reached []string
		for _, delivery := range call.deliveries {
			reached = append(reached, delivery.machine.label)
		}
		switch {
		case !call.dispatch && len(call.deliveries) != 0:
			fail("it reached the machines %q; want none", reached)
		case call.dispatch && len(call.deliveries) != 1:
			want := "its computer's machine"
			if call.want != nil {
				want = call.want.label
			}
			fail("it reached the machines %q; want once %s", reached, want)
		case call.dispatch:
			delivery := call.deliveries[0]
			if call.want == nil || delivery.machine != call.want {
				fail("it reached %s; want the machine of %s", delivery.machine.label, call.computer.label)
			}
			if call.reads != nil {
				if delivery.kind != "tool.stdin" || delivery.payload["sandbox_policy"] != nil {
					fail("it reached its machine as %s under %v; want an input under no policy of its own", delivery.kind, delivery.payload["sandbox_policy"])
				}
				break
			}
			if !reflect.DeepEqual(delivery.payload["sandbox_policy"], call.policy) {
				fail("it reached its machine under the policy %s; want %s", quoted(delivery.payload["sandbox_policy"]), quoted(call.policy))
			}
			if !reflect.DeepEqual(delivery.payload["input"], call.input) {
				fail("it reached its machine with the input %s; want %s", quoted(delivery.payload["input"]), quoted(call.input))
			}
			if delivery.payload["tool"] != call.tool {
				fail("it reached its machine as the tool %v; want %s", delivery.payload["tool"], call.tool)
			}
		}
		if body, asked := answeredTurns[mixedAnsweredID(call.turn)]; !asked {
			fail("the model was not asked after the calls of turn %d", call.turn)
		} else if seen, want := s.modelSaw(call, body), s.modelShouldSee(call); len(seen) != 1 || seen[0] != want {
			fail("the model was given the results %q of it; want once %q", seen, want)
		}
		if len(problems) != 0 {
			t.Errorf("seed %d, call %s: %s", s.seed, call, strings.Join(problems, "; "))
			continue
		}
		for _, cell := range call.cells {
			s.reached[cell]++
		}
	}
	for _, problem := range s.problems {
		t.Errorf("seed %d: %s", s.seed, problem)
	}
}
