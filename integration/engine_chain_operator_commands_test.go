package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

func (c *engineChain) refused(args ...string) string {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	output, err := c.command(ctx, nil, nil, args...)
	if err == nil {
		c.t.Fatalf("tetral-server %s succeeded; want it refused\n%s", strings.Join(args, " "), output)
	}
	return output
}

func (c *engineChain) replaceSecret(name, value string) func() {
	c.t.Helper()
	path := filepath.Join(c.home, "secrets", name)
	held, err := os.ReadFile(path) //nolint:gosec
	if err != nil {
		c.t.Fatal(err)
	}
	if value == "" {
		err = os.Remove(path)
	} else {
		err = os.WriteFile(path, []byte(value+"\n"), 0o600) //nolint:gosec
	}
	if err != nil {
		c.t.Fatal(err)
	}
	return func() {
		if err := os.WriteFile(path, held, 0o600); err != nil { //nolint:gosec
			c.t.Fatal(err)
		}
	}
}

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	if err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		inside, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		target := filepath.Join(to, inside)
		if entry.IsDir() {
			return os.Mkdir(target, info.Mode().Perm())
		}
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm()) //nolint:gosec
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTheOperatorCommandsAnswerFromTheHomesDatabaseKeysAndObjectsAndARestoredHomeThatLacksAKeyOrAnObjectIsRefused(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c

	status := c.run("status")
	for _, want := range []string{"tetral-server ", "schema: ready", "agent-controller   ready", "gateway            ready", "script-host        ready", "runtime-1          ready", "entry              ready"} {
		if !strings.Contains(status, want) {
			t.Fatalf("status of the running home is %q; want it to hold %q", status, want)
		}
	}
	if one := c.run("status", "--wait", "5", "runtime-1"); !strings.Contains(one, "runtime-1          ready") || strings.Contains(one, "entry") {
		t.Fatalf("status of the one Runtime is %q; want it alone", one)
	}
	if refused := c.refused("status", "nothing"); !strings.Contains(refused, "nothing names no process of this home") {
		t.Fatalf("status of an unknown process was refused with %q", refused)
	}
	if refused := c.refused("exec", "entry"); !strings.Contains(refused, "entry of "+c.home+" already runs") {
		t.Fatalf("exec of a process that start already runs was refused with %q", refused)
	}
	if listed := c.run("workspace", "list"); listed != "first\n" {
		t.Fatalf("workspace list = %q; want the one workspace", listed)
	}
	if migrated := c.run("migrate"); !strings.Contains(migrated, "the one this version writes") {
		t.Fatalf("migrate under the running processes = %q", migrated)
	}

	created := c.run("api-key", "create", "first", "deploy")
	keyID := regexp.MustCompile(`ak_[0-9A-Za-z]+`).FindString(created)
	lines := strings.Split(strings.TrimSpace(created), "\n")
	deployKey := lines[len(lines)-1]
	if keyID == "" || !strings.HasPrefix(deployKey, "tetral_") || deployKey == v.key {
		t.Fatalf("api-key create printed %d lines without a key ID and a new key", len(lines))
	}
	if answer := c.call(http.MethodGet, "/v1/agents", apiKey(deployKey), nil); answer.status != http.StatusOK {
		t.Fatalf("the created key lists the Agents as %d %s; want 200", answer.status, answer.body)
	}
	listed := c.run("api-key", "list", "first")
	if !strings.Contains(listed, keyID) || !strings.Contains(listed, "deploy") || strings.Contains(listed, deployKey) || strings.Count(listed, "\n") != 2 {
		t.Fatalf("api-key list holds the created key %v among %d lines and the key itself %v; want its ID, its name, two keys and never the key", strings.Contains(listed, keyID), strings.Count(listed, "\n"), strings.Contains(listed, deployKey))
	}
	c.run("api-key", "revoke", "first", keyID)
	if got := refusal(t, c.callMeantToBeRefused(http.MethodGet, "/v1/agents", apiKey(deployKey), nil)); got != "401 authentication_error" {
		t.Fatalf("the revoked key lists the Agents as %s; want 401 authentication_error", got)
	}
	if listed := c.run("api-key", "list", "first"); strings.Contains(listed, keyID) {
		t.Fatalf("api-key list still holds the revoked key: %q", listed)
	}
	if refused := c.refused("api-key", "revoke", "first", keyID); !strings.Contains(refused, "holds no live API key") {
		t.Fatalf("a second revoke was refused with %q", refused)
	}
	if refused := c.refused("api-key", "create", "nowhere", "deploy"); !strings.Contains(refused, "there is no workspace nowhere") {
		t.Fatalf("a key for a missing workspace was refused with %q", refused)
	}

	const said, reply = "words only the developer may read", "a reply only the developer may read"
	const canary = "CANARY8c41d0a97e5f4b12c6"
	session := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "broken", Contains: said, Answer: providerAnswer{Kind: "error", Status: 500,
		Message: "the request with Authorization: Bearer " + canary + " and the keys tetral_sk_" + canary + " and sk-ant-api03-" + canary + " broke the provider"}})
	v.provider.answers("only", said, reply)
	c.sendMessage(v.key, session, said)
	c.awaitTranscript(v.key, session, 60*time.Second, with([]string{"session.thread_created", "user.message " + said, "session.status_running"},
		with(failedRequest(), "session.status_rescheduled", "span.model_request_start", "agent.message "+reply, "span.model_request_end is_error=false", "session.status_idle end_turn")...)...)
	drive, _ := objectOf(t, "create a drive", c.call(http.MethodPost, "/v1/drives", apiKey(v.key), map[string]any{}), http.StatusCreated)["id"].(string)
	const uploaded = "bytes the restore must still hold"
	objectOf(t, "upload a file", c.callForm("/v1/drives/"+drive+"/files", v.key, map[string]string{"path": "notes/a.txt"}, map[string][]byte{"file": []byte(uploaded)}), http.StatusCreated)

	exported := c.run("export", session)
	var export struct {
		Workspace string           `json:"workspace_id"`
		Session   map[string]any   `json:"session"`
		Threads   []map[string]any `json:"threads"`
		Inputs    []map[string]any `json:"inputs"`
		Bindings  []map[string]any `json:"bindings"`
		Events    []map[string]any `json:"events"`
		Records   []string         `json:"records"`
	}
	if err := json.Unmarshal([]byte(exported), &export); err != nil {
		t.Fatalf("the export is not one JSON document: %v", err)
	}
	types := map[string]bool{}
	for _, event := range export.Events {
		kind, _ := event["type"].(string)
		types[kind] = true
		if size, _ := event["payload_bytes"].(float64); size <= 0 {
			t.Fatalf("the exported event %v names no payload size", event)
		}
	}
	if export.Workspace != "first" || export.Session["id"] != session || len(export.Threads) != 1 || !types["user.message"] || !types["agent.message"] || len(export.Records) == 0 {
		t.Fatalf("the export names the workspace %q, the Session %v, %d threads, the event types %v and %d records; want the Session, its thread, both messages and its records", export.Workspace, export.Session["id"], len(export.Threads), types, len(export.Records))
	}
	var inputs []string
	for _, input := range export.Inputs {
		inputs = append(inputs, fmt.Sprintf("%v %v tries=%v", input["input_kind"], input["status"], input["delivery_tries"]))
	}
	if want := []string{"messages committed tries=1"}; !reflect.DeepEqual(inputs, want) || len(export.Bindings) != 1 || export.Bindings[0]["runtime_id"] != "runtime-1" {
		t.Fatalf("the export names the inputs %q and the bindings %v; want %q and the one binding to runtime-1", inputs, export.Bindings, want)
	}
	for _, record := range export.Records {
		if !strings.Contains(record, session) {
			t.Fatalf("the export holds a record that does not name the Session: %.200s", record)
		}
	}
	for _, private := range []string{said, reply, v.key, anthropicPlatformKey, canary} {
		if strings.Contains(exported, private) {
			t.Fatalf("the export holds %q, which only the developer or the provider may read", private)
		}
	}
	c.noLogOrOutputHolds("a secret of the provider's failure", canary)
	if failed := c.recordsOf("provider_request_streamed_failed"); !strings.Contains(failed, session) || !strings.Contains(failed, `"provider.status_code":500`) {
		t.Fatalf("the Gateway's record of the provider's failure is %q; want the Session and the status", failed)
	}
	if refused := c.refused("export", "sesn_unknown"); !strings.Contains(refused, "no workspace holds the Session sesn_unknown") {
		t.Fatalf("the export of an unknown Session was refused with %q", refused)
	}

	const whole = "the restored home can serve"
	if verified := c.run("verify-restore"); !strings.Contains(verified, whole) || !strings.Contains(verified, "all 2 stored secrets") || !strings.Contains(verified, "all 1 objects of 1 workspaces") {
		t.Fatalf("verify-restore of the whole home = %q; want both provider keys opened and the file's object found", verified)
	}
	c.stop()
	if status := c.refused("status"); !strings.Contains(status, "schema: ready") || !strings.Contains(status, "entry              down") || !strings.Contains(status, "5 of 5 processes are not ready") {
		t.Fatalf("status of the stopped home is %q; want the schema ready and every process down", status)
	}

	var objectKey string
	if err := c.admin.QueryRow(`SELECT blob_key FROM drive_contents`).Scan(&objectKey); err != nil {
		t.Fatal(err)
	}
	otherKey := func() string {
		value := make([]byte, 32)
		if _, err := rand.Read(value); err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(value)
	}

	restored := newEngineChainOn(t, c.bin, c.databaseURL, c.admin)
	restored.portBase, restored.entry, restored.env = c.portBase, c.entry, c.env
	if err := os.Mkdir(restored.home, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"settings.json", "runtimes", "secrets", "objects"} {
		copyTree(t, filepath.Join(c.home, part), filepath.Join(restored.home, part))
	}
	restoredHolds := func() []string {
		entries, err := os.ReadDir(restored.home)
		if err != nil {
			t.Fatal(err)
		}
		var held []string
		for _, entry := range entries {
			info, err := entry.Info()
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, fmt.Sprintf("%s %o", entry.Name(), info.Mode().Perm()))
		}
		return held
	}
	backedUp := []string{"objects 700", "runtimes 700", "secrets 700", "settings.json 600"}
	nothingStarted := func(after string) {
		t.Helper()
		status := restored.refused("status")
		if held := restoredHolds(); !slices.Equal(held, backedUp) || !strings.Contains(status, "5 of 5 processes are not ready") {
			t.Fatalf("after %s the restored home holds %v and its status is %q; want only the backed-up %v and no process started", after, held, status, backedUp)
		}
	}
	restoredObject := filepath.Join(restored.home, "objects", filepath.FromSlash(objectKey))
	if err := os.Rename(restoredObject, restoredObject+".away"); err != nil {
		t.Fatal(err)
	}
	if refused := restored.refused("verify-restore"); !strings.Contains(refused, "1 of the 1 objects the database names are not in the object store") || !strings.Contains(refused, objectKey) {
		t.Fatalf("verify-restore of the restored home without the file's object was refused with %q; want the object named", refused)
	}
	nothingStarted("a verify-restore refused for a missing object")
	if err := os.Rename(restoredObject+".away", restoredObject); err != nil {
		t.Fatal(err)
	}
	putBack := restored.replaceSecret("vault.key", otherKey())
	if refused := restored.refused("verify-restore"); !strings.Contains(refused, "the database was made with another key than vault.key") {
		t.Fatalf("verify-restore of the restored home with another vault.key was refused with %q; want the key named", refused)
	}
	nothingStarted("a verify-restore refused for another vault.key")
	putBack()
	if verified := restored.run("verify-restore"); !strings.Contains(verified, whole) || !strings.Contains(verified, "all 2 stored secrets") || !strings.Contains(verified, "all 1 objects of 1 workspaces are in the folder "+filepath.Join(restored.home, "objects")) {
		t.Fatalf("verify-restore of the home restored from settings.json, runtimes, secrets and objects alone = %q; want it whole, with the object in its own folder", verified)
	}
	nothingStarted("a verify-restore that passed")
	if migrated := restored.run("migrate"); !strings.Contains(migrated, "the one this version writes") {
		t.Fatalf("migrate of the restored home = %q", migrated)
	}
	if held, want := restoredHolds(), []string{"data 700", "logs 700", "objects 700", "run 700", "runtimes 700", "secrets 700", "settings.json 600"}; !slices.Equal(held, want) {
		t.Fatalf("after its first migrate the restored home holds %v; want %v, the folders it lacked made owner-only", held, want)
	}
	restored.start()
	if read := restored.call(http.MethodGet, "/v1/drives/"+drive+"/files/content?path=notes/a.txt", apiKey(v.key), nil); read.status != http.StatusOK || string(read.body) != uploaded {
		t.Fatalf("the restored home serves the file as %d %q; want the bytes uploaded before the backup", read.status, read.body)
	}
	restored.stop()

	objectPath := filepath.Join(c.home, "objects", filepath.FromSlash(objectKey))
	if err := os.Rename(objectPath, objectPath+".away"); err != nil {
		t.Fatalf("the object %s is not in the home's folder: %v", objectKey, err)
	}
	if refused := c.refused("verify-restore"); !strings.Contains(refused, "1 of the 1 objects the database names are not in the object store") || !strings.Contains(refused, objectKey) {
		t.Fatalf("verify-restore without the file's object was refused with %q; want the object named", refused)
	}
	if err := os.Rename(objectPath+".away", objectPath); err != nil {
		t.Fatal(err)
	}

	otherPublic, otherPrivate, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	for _, broken := range []struct {
		files map[string]string
		want  []string
	}{
		{map[string]string{"vault.key": otherKey()}, []string{"vault.key opens 0 of the 2 stored secrets", "the database was made with another key than vault.key"}},
		{map[string]string{"role.pub": roletoken.EncodePublicKey(otherPublic)}, []string{"role.pub is not the public half of role.key"}},
		{map[string]string{"role.key": roletoken.EncodePrivateKey(otherPrivate), "role.pub": roletoken.EncodePublicKey(otherPublic)}, []string{"the database was made with another key than role.key and role.pub"}},
		{map[string]string{"binding.key": ""}, []string{"the secret binding.key cannot be read"}},
		{map[string]string{"binding.key": otherKey()}, []string{"the database was made with another key than binding.key"}},
		{map[string]string{"page-token.key": "short"}, []string{"page-token.key is shorter than a key this version writes"}},
		{map[string]string{"page-token.key": otherKey()}, []string{"the database was made with another key than page-token.key"}},
	} {
		var restores []func()
		for name, value := range broken.files {
			restores = append(restores, c.replaceSecret(name, value))
		}
		refused := c.refused("verify-restore")
		for _, want := range broken.want {
			if !strings.Contains(refused, want) {
				t.Fatalf("verify-restore with other %v was refused with %q; want %q", slices.Sorted(maps.Keys(broken.files)), refused, want)
			}
		}
		for _, restore := range restores {
			restore()
		}
	}
	if _, err := c.admin.Exec(`DELETE FROM installation_keys WHERE name = 'binding'`); err != nil {
		t.Fatal(err)
	}
	if refused := c.refused("verify-restore"); !strings.Contains(refused, "the database records no fingerprint of binding.key") {
		t.Fatalf("verify-restore of a database that records no fingerprint of binding.key was refused with %q", refused)
	}
	c.run("init")
	if verified := c.run("verify-restore"); !strings.Contains(verified, whole) {
		t.Fatalf("verify-restore of the home put back = %q", verified)
	}
	var output bytes.Buffer
	supervised := exec.Command(filepath.Join(c.bin, "tetral-server"), "--home", c.home, "exec", "agent-controller") //nolint:gosec
	supervised.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}, c.env...)
	supervised.Stdout, supervised.Stderr = &output, &output
	if err := supervised.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- supervised.Wait() }()
	t.Cleanup(func() { _ = supervised.Process.Kill() })
	ready := "http://" + c.address(11) + "/ready"
	c.eventually("the process exec became is ready", 60*time.Second, func() (bool, string) {
		select {
		case err := <-ended:
			t.Fatalf("the process under exec ended before it was ready: %v\n%.2000s", err, output.String())
		default:
		}
		answer, err := http.Get(ready) //nolint:gosec,noctx
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK, strconv.Itoa(answer.StatusCode)
	})
	name, err := os.ReadFile("/proc/" + strconv.Itoa(supervised.Process.Pid) + "/comm") //nolint:gosec
	if err != nil || strings.TrimSpace(string(name)) != "tetral-agent-co" {
		t.Fatalf("the process tetral-server exec started is %q (%v); want the Agent Controller itself under the same PID", name, err)
	}
	if refused := c.refused("exec", "agent-controller"); !strings.Contains(refused, "agent-controller of "+c.home+" already runs") {
		t.Fatalf("a second exec of the same process was refused with %q", refused)
	}
	if refused := c.refused("start"); !strings.Contains(refused, "agent-controller of "+c.home+" already runs") {
		t.Fatalf("start over a process that exec became was refused with %q", refused)
	}
	if left := c.refused("status"); !strings.Contains(left, "agent-controller   ready") || !strings.Contains(left, "entry              down") {
		t.Fatalf("after the refused start the home's status is %q; want the Agent Controller alone", left)
	}
	if err := supervised.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ended:
		if err != nil {
			t.Fatalf("the Agent Controller under exec ended with %v; want a clean end at SIGTERM\n%.2000s", err, output.String())
		}
	case <-time.After(90 * time.Second):
		t.Fatal("the Agent Controller under exec did not end within 90 seconds of SIGTERM")
	}
	if !strings.Contains(output.String(), `"service.name":"agent-controller"`) || !strings.Contains(output.String(), `"process.pid":`+strconv.Itoa(supervised.Process.Pid)+",") {
		t.Fatalf("the Agent Controller under exec wrote its records elsewhere than the output its supervisor reads: %.500s", output.String())
	}
	asked := time.Now()
	if waited := c.refused("status", "--wait", "45", "--pid", strconv.Itoa(supervised.Process.Pid), "agent-controller"); !strings.Contains(waited, "has ended") || time.Since(asked) > 20*time.Second {
		t.Fatalf("status waited %s for a process that had ended and said %q; want it to stop waiting at once", time.Since(asked), waited)
	}
	if refused := c.refused("exec", "nothing"); !strings.Contains(refused, "nothing names no process of this home") {
		t.Fatalf("exec of an unknown process was refused with %q", refused)
	}
}
