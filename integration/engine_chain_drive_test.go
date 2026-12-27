package integration

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

func sha256Of(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func skillArchive(t *testing.T, name, description string) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := zip.NewWriter(&archive)
	file, err := writer.Create(name + "/SKILL.md")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(file, "---\nname: %s\ndescription: %s\n---\nWrite the notes of each release.\n", name, description); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

func TestADriveKeepsEveryVersionItsDeveloperAndAMachineCommitAndItsChangeStreamGivesEachCommit(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	header := apiKey(v.key)
	done := func(what string, answer publicAnswer, want int) publicAnswer {
		t.Helper()
		if answer.status != want {
			t.Fatalf("%s = %d %s; want %d", what, answer.status, answer.body, want)
		}
		return answer
	}
	object := func(what string, answer publicAnswer, want int) map[string]any {
		t.Helper()
		return done(what, answer, want).json(t)
	}
	data := func(what string, answer publicAnswer) []any {
		t.Helper()
		items, _ := object(what, answer, http.StatusOK)["data"].([]any)
		return items
	}
	field := func(items []any, name string) []any {
		var values []any
		for _, item := range items {
			values = append(values, item.(map[string]any)[name])
		}
		return values
	}

	drive, _ := object("create the drive", c.call(http.MethodPost, "/v1/drives", header, map[string]any{
		"skills_path": "team/skills", "metadata": map[string]any{"team": "docs", "stage": "draft"},
	}), http.StatusCreated)["id"].(string)
	drivePath := "/v1/drives/" + drive
	updated := object("update the drive", c.call(http.MethodPost, drivePath, header, map[string]any{"metadata": map[string]any{"stage": nil, "owner": "ops"}}), http.StatusOK)
	if want := map[string]any{"team": "docs", "owner": "ops"}; !reflect.DeepEqual(updated["metadata"], want) {
		t.Fatalf("the updated drive holds the metadata %v; want %v", updated["metadata"], want)
	}
	if read := object("read the drive", c.call(http.MethodGet, drivePath, header, nil), http.StatusOK); !reflect.DeepEqual(read, updated) {
		t.Fatalf("the drive reads as %v; want what its update answered, %v", read, updated)
	}
	if listed := data("list the drives", c.call(http.MethodGet, "/v1/drives", header, nil)); !reflect.DeepEqual(field(listed, "id"), []any{drive}) {
		t.Fatalf("the drives listed are %v; want only %s", field(listed, "id"), drive)
	}

	created := object("create the Session", c.call(http.MethodPost, "/v1/sessions", header, map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"drives":    []any{map[string]any{"drive_id": drive, "access": "read_write"}},
		"computers": []any{map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"}},
	}), http.StatusOK)
	session, _ := created["id"].(string)
	computers, _ := created["computers"].([]any)
	if len(computers) != 1 {
		t.Fatalf("the created Session holds computers %v; want the laptop", created["computers"])
	}
	onTheLaptop, _ := computers[0].(map[string]any)["id"].(string)
	binding := laptop.preparedFor(session)

	upload := func(path, content string, fields map[string]string, want int) map[string]any {
		t.Helper()
		form := map[string]string{"path": path}
		for name, value := range fields {
			form[name] = value
		}
		return object("upload "+path, c.callForm(drivePath+"/files", v.key, form, map[string][]byte{"file": []byte(content)}), want)
	}
	const firstWords, secondWords, machineWords = "the first words", "the second words", "the machine's words"
	changes := c.followStream(v.key, drivePath+"/changes/stream")
	first := upload("notes/a.txt", firstWords, map[string]string{"must_not_exist": "true"}, http.StatusCreated)
	if first["content_sha256"] != sha256Of(firstWords) {
		t.Fatalf("the first upload answered %v; want the content's SHA-256", first)
	}
	firstChange := map[string]any{"drive_id": drive, "seq": float64(1)}
	if notice := changes.await("drive.changed", 1)[0]; !reflect.DeepEqual(notice, firstChange) {
		t.Fatalf("the first upload notified %v; want %v", notice, firstChange)
	}
	snapshot := c.followStream(v.key, drivePath+"/changes/stream")
	if opened := snapshot.await("drive.changed", 1)[0]; !reflect.DeepEqual(opened, firstChange) {
		t.Fatalf("the change stream opened with %v; want the drive's last seq, 1", opened)
	}
	versionsStored := c.count(`SELECT count(*) FROM drive_versions WHERE drive_id=$1`, drive)
	changesStored := c.count(`SELECT count(*) FROM drive_changes WHERE drive_id=$1`, drive)
	if versionsStored != 1 || changesStored != 1 {
		t.Fatalf("the first upload stored %d versions and %d changes; want one of each", versionsStored, changesStored)
	}
	changedTo := func(seq int) {
		t.Helper()
		c.eventually(fmt.Sprintf("the change stream at seq %d", seq), 30*time.Second, func() (bool, string) {
			frames := changes.seen("drive.changed")
			return frames[len(frames)-1]["seq"] == float64(seq), fmt.Sprint(frames)
		})
	}
	noticedTo := func(seq int64) {
		t.Helper()
		c.eventually(fmt.Sprintf("the laptop noticed seq %d", seq), 30*time.Second, func() (bool, string) {
			noticed := laptop.noticesOf(drive)
			return len(noticed) > 0 && noticed[len(noticed)-1] == seq, fmt.Sprint(noticed)
		})
	}
	second := upload("notes/a.txt", secondWords, map[string]string{"expected_content_sha256": sha256Of(firstWords)}, http.StatusCreated)
	changedTo(2)
	noticedTo(2)
	if again := upload("notes/a.txt", secondWords, nil, http.StatusOK); !reflect.DeepEqual(again, second) {
		t.Fatalf("an upload of the content the file holds answered %v; want the current version %v", again, second)
	}

	files := data("list the files", c.call(http.MethodGet, drivePath+"/files", header, nil))
	if want := []any{map[string]any{"path": "notes/a.txt", "size_bytes": float64(len(secondWords)), "content_sha256": sha256Of(secondWords), "version_id": second["version_id"], "executable": false}}; !reflect.DeepEqual(files, want) {
		t.Fatalf("the drive lists the files %v; want %v", files, want)
	}
	if read := done("read the file", c.call(http.MethodGet, drivePath+"/files/content?path=notes/a.txt", header, nil), http.StatusOK); string(read.body) != secondWords {
		t.Fatalf("the file reads %q; want %q", read.body, secondWords)
	}
	versions := data("list the file's versions", c.call(http.MethodGet, drivePath+"/files/versions?path=notes/a.txt", header, nil))
	if ids := field(versions, "version_id"); len(ids) != 2 || !slices.Contains(ids, first["version_id"]) || !slices.Contains(ids, second["version_id"]) {
		t.Fatalf("the file's versions are %v; want %v and %v", ids, first["version_id"], second["version_id"])
	}
	firstVersion := object("read the first version", c.call(http.MethodGet, drivePath+"/versions/"+first["version_id"].(string), header, nil), http.StatusOK)
	if writer, _ := firstVersion["writer"].(map[string]any); firstVersion["operation"] != "created" || firstVersion["redacted"] != false || writer["type"] != "api_actor" {
		t.Fatalf("the first version reads as %v; want a created, unredacted version written by the API key", firstVersion)
	}
	if read := done("read the first version's content", c.call(http.MethodGet, drivePath+"/versions/"+first["version_id"].(string)+"/content", header, nil), http.StatusOK); string(read.body) != firstWords {
		t.Fatalf("the first version reads %q; want %q", read.body, firstWords)
	}
	if usage := object("read the drives' usage", c.call(http.MethodGet, "/v1/drives/usage", header, nil), http.StatusOK); usage["files"] != float64(1) || usage["bytes"] != float64(len(secondWords)) {
		t.Fatalf("the drives' usage is %v; want the one current file of %d bytes", usage, len(secondWords))
	}

	skill := object("publish a Skill", c.callForm(drivePath+"/skills", v.key, nil, map[string][]byte{"archive": skillArchive(t, "release-notes", "Writes release notes.")}), http.StatusCreated)
	if want := map[string]any{"name": "release-notes", "description": "Writes release notes.", "error": nil}; !reflect.DeepEqual(skill, want) {
		t.Fatalf("the published Skill is %v; want %v", skill, want)
	}
	if listed := data("list the Skills", c.call(http.MethodGet, drivePath+"/skills", header, nil)); !reflect.DeepEqual(listed, []any{skill}) {
		t.Fatalf("the drive lists the Skills %v; want only %v", listed, skill)
	}
	if read := object("read the Skill", c.call(http.MethodGet, drivePath+"/skills/release-notes", header, nil), http.StatusOK); !reflect.DeepEqual(read, skill) {
		t.Fatalf("the Skill reads as %v; want %v", read, skill)
	}
	changedTo(3)
	noticedTo(3)

	transfer := func(what, method, target string, header http.Header, body []byte) enginetest.Response {
		t.Helper()
		answer, err := laptop.machine.CLI.Request(laptop.ctx, method, target, header, body)
		if err != nil || answer.Status != http.StatusOK {
			t.Fatalf("the laptop's %s = %d %s: %v", what, answer.Status, answer.Body, err)
		}
		return answer
	}
	decoded := func(answer enginetest.Response) map[string]any {
		t.Helper()
		var body map[string]any
		if err := json.Unmarshal(answer.Body, &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	query := url.Values{"protocol_version": {"1"}, "connection_id": {laptop.machine.ConnectionID}, "binding_id": {binding}}
	transferPath := "/v1/client/drives/" + drive
	listed := decoded(transfer("list of files", http.MethodGet, transferPath+"/files?"+query.Encode(), nil, nil))
	if paths := field(listed["files"].([]any), "path"); listed["start_seq"] != float64(3) || !reflect.DeepEqual(paths, []any{"notes/a.txt", "team/skills/release-notes/SKILL.md"}) {
		t.Fatalf("the laptop's list of files is %v; want the file and the Skill from seq 3", listed)
	}
	fromTheStart := url.Values{"after_seq": {"0"}}
	for name, values := range query {
		fromTheStart[name] = values
	}
	records := decoded(transfer("list of changes", http.MethodGet, transferPath+"/changes?"+fromTheStart.Encode(), nil, nil))["records"].([]any)
	var told []string
	for _, record := range records {
		r := record.(map[string]any)
		told = append(told, fmt.Sprintf("%v.%v %v %v", r["seq"], r["index"], r["operation"], r["path"]))
	}
	if want := []string{"1.0 created notes/a.txt", "2.0 modified notes/a.txt", "3.0 created team/skills/release-notes/SKILL.md"}; !reflect.DeepEqual(told, want) {
		t.Fatalf("the laptop's list of changes is %q; want %q", told, want)
	}
	uploaded := decoded(transfer("upload", http.MethodPut, transferPath+"/content/"+sha256Of(machineWords)+"?"+query.Encode(),
		http.Header{"Content-Type": {"application/octet-stream"}}, []byte(machineWords)))
	if uploaded["content_sha256"] != sha256Of(machineWords) || uploaded["size_bytes"] != float64(len(machineWords)) {
		t.Fatalf("the laptop's upload answered %v; want its SHA-256 and %d bytes", uploaded, len(machineWords))
	}
	committed := decoded(transfer("commit", http.MethodPost, transferPath+"/commits", http.Header{"Content-Type": {"application/json"}},
		protocol.Encode(protocol.CommitRequest{ConnectionID: laptop.machine.ConnectionID, BindingID: binding, Changes: []protocol.CommitChange{
			protocol.WriteChange{Path: "from-the-machine.txt", BaseSHA256: protocol.Null[string](), ContentSHA256: sha256Of(machineWords)},
		}})))
	results, _ := committed["results"].([]any)
	if committed["seq"] != float64(4) || len(results) != 1 || results[0].(map[string]any)["status"] != "accepted" {
		t.Fatalf("the laptop's commit answered %v; want seq 4 with its change accepted", committed)
	}
	machineVersion, _ := results[0].(map[string]any)["version_id"].(string)
	if downloaded := transfer("download", http.MethodGet, transferPath+"/content/"+sha256Of(secondWords)+"?"+query.Encode(), nil, nil); string(downloaded.Body) != secondWords {
		t.Fatalf("the laptop downloaded %q; want %q", downloaded.Body, secondWords)
	}
	changedTo(4)
	noticedTo(4)

	const allOfIt, heldBack = "4611686018427387904", "words the laptop writes while the disk is full"
	stopped := c.expectsErrors(everyProcess, "disk.growth_stopped")
	full := c.startSeparateEntry("TETRAL_DISK_WARN_FREE_BYTES="+allOfIt, "TETRAL_DISK_STOP_FREE_BYTES="+allOfIt, "TETRAL_BLOB_DIRECTORY="+filepath.Join(c.home, "objects"))
	stopped.in(full.name)
	throughTheFullDisk := *laptop.machine.CLI
	throughTheFullDisk.BaseURL = "http://" + full.address
	contents := c.count(`SELECT count(*) FROM drive_contents`)
	heldBackPath := transferPath + "/content/" + sha256Of(heldBack) + "?" + query.Encode()
	refused, err := throughTheFullDisk.Request(laptop.ctx, http.MethodPut, heldBackPath, http.Header{"Content-Type": {"application/octet-stream"}}, []byte(heldBack))
	if err != nil || refused.Status != http.StatusTooManyRequests || refused.Header.Get("Retry-After") != "60" || decoded(refused)["code"] != "rate_limited" {
		t.Fatalf("the laptop's upload through the entry whose disk is full = %d %s with Retry-After %q: %v; want 429 rate_limited with Retry-After 60", refused.Status, refused.Body, refused.Header.Get("Retry-After"), err)
	}
	if after, holding := c.count(`SELECT count(*) FROM drive_contents`), c.homeFilesHolding(heldBack); after != contents || len(holding) != 0 {
		t.Fatalf("the refused upload left %d stored contents where %d were and the files %v holding its words", after, contents, holding)
	}
	for what, target := range map[string]string{"list of files": transferPath + "/files?" + query.Encode(), "download": transferPath + "/content/" + sha256Of(machineWords) + "?" + query.Encode()} {
		if read, err := throughTheFullDisk.Request(laptop.ctx, http.MethodGet, target, nil, nil); err != nil || read.Status != http.StatusOK {
			t.Fatalf("the laptop's %s through the entry whose disk is full = %d %s: %v; want it served", what, read.Status, read.Body, err)
		}
	}
	resumed := decoded(transfer("upload with room again", http.MethodPut, heldBackPath, http.Header{"Content-Type": {"application/octet-stream"}}, []byte(heldBack)))
	if resumed["content_sha256"] != sha256Of(heldBack) || resumed["size_bytes"] != float64(len(heldBack)) {
		t.Fatalf("the laptop's upload with room again answered %v; want its SHA-256 and %d bytes", resumed, len(heldBack))
	}
	if after := c.count(`SELECT count(*) FROM drive_contents`); after != contents+1 {
		t.Fatalf("the upload with room again left %d stored contents where %d were; want the one it uploaded added", after, contents)
	}

	if read := done("read the laptop's file", c.call(http.MethodGet, drivePath+"/files/content?path=from-the-machine.txt", header, nil), http.StatusOK); string(read.body) != machineWords {
		t.Fatalf("the laptop's file reads %q; want %q", read.body, machineWords)
	}
	ofTheMachine := object("read the laptop's version", c.call(http.MethodGet, drivePath+"/versions/"+machineVersion, header, nil), http.StatusOK)
	if want := map[string]any{"type": "session_actor", "session_id": session, "computer_id": onTheLaptop}; !reflect.DeepEqual(ofTheMachine["writer"], want) {
		t.Fatalf("the laptop's version was written by %v; want %v", ofTheMachine["writer"], want)
	}
	listedChanges := data("list the drive's changes", c.call(http.MethodGet, drivePath+"/changes?after=2", header, nil))
	if seqs := field(listedChanges, "seq"); !reflect.DeepEqual(seqs, []any{float64(3), float64(4)}) {
		t.Fatalf("the drive's changes after seq 2 are of the seqs %v; want 3 and 4", seqs)
	}

	redacted := object("redact the first version", c.call(http.MethodPost, drivePath+"/versions/"+first["version_id"].(string)+"/redact", header, nil), http.StatusOK)
	if by, _ := redacted["redacted_by"].(map[string]any); redacted["redacted"] != true || by["type"] != "api_actor" {
		t.Fatalf("the redacted version reads as %v; want it redacted by the API key", redacted)
	}
	done("read the redacted version's content", c.call(http.MethodGet, drivePath+"/versions/"+first["version_id"].(string)+"/content", header, nil), http.StatusNotFound)
	restore := func(what, asOf string) map[string]any {
		t.Helper()
		return object(what, c.call(http.MethodPost, drivePath+"/restore", header, map[string]any{"path_prefix": "notes", "as_of": asOf}), http.StatusOK)
	}
	if result := restore("restore the notes as of the first version", firstVersion["created_at"].(string)); !reflect.DeepEqual(result, map[string]any{
		"seq": nil, "restored": float64(0), "redacted_paths": []any{"notes/a.txt"}, "removed_paths": []any{},
	}) {
		t.Fatalf("a restore to the redacted version answered %v; want no commit and the path named as redacted", result)
	}
	deleted := object("delete the file", c.call(http.MethodDelete, drivePath+"/files?path=notes/a.txt&expected_content_sha256="+sha256Of(secondWords), header, nil), http.StatusOK)
	changedTo(5)
	if read := done("read the deleted file", c.call(http.MethodGet, drivePath+"/files/content?path=notes/a.txt", header, nil), http.StatusNotFound); read.status != http.StatusNotFound {
		t.Fatalf("the deleted file %s reads %d", deleted["version_id"], read.status)
	}
	if result := restore("restore the notes as of the laptop's commit", ofTheMachine["created_at"].(string)); !reflect.DeepEqual(result, map[string]any{
		"seq": float64(6), "restored": float64(1), "redacted_paths": []any{}, "removed_paths": []any{},
	}) {
		t.Fatalf("a restore to the laptop's commit answered %v; want seq 6 restoring the one file", result)
	}
	changedTo(6)
	if read := done("read the restored file", c.call(http.MethodGet, drivePath+"/files/content?path=notes/a.txt", header, nil), http.StatusOK); string(read.body) != secondWords {
		t.Fatalf("the restored file reads %q; want %q", read.body, secondWords)
	}

	done("delete the Skill", c.call(http.MethodDelete, drivePath+"/skills/release-notes", header, nil), http.StatusNoContent)
	changedTo(7)
	if listed := data("list the Skills", c.call(http.MethodGet, drivePath+"/skills", header, nil)); len(listed) != 0 {
		t.Fatalf("after its deletion the drive lists the Skills %v", listed)
	}

	type driveState struct {
		files, versions, changes, seq int
		listed                        []string
	}
	stateOfTheDrive := func() driveState {
		t.Helper()
		state := driveState{
			files:    c.count(`SELECT count(*) FROM drive_files WHERE drive_id=$1`, drive),
			versions: c.count(`SELECT count(*) FROM drive_versions WHERE drive_id=$1`, drive),
			changes:  c.count(`SELECT count(*) FROM drive_changes WHERE drive_id=$1`, drive),
			seq:      c.count(`SELECT last_seq FROM drives WHERE drive_id=$1`, drive),
		}
		for _, path := range field(decoded(transfer("list of files", http.MethodGet, transferPath+"/files?"+query.Encode(), nil, nil))["files"].([]any), "path") {
			state.listed = append(state.listed, path.(string))
		}
		return state
	}
	commitOf := func(changes ...protocol.CommitChange) []byte {
		return protocol.Encode(protocol.CommitRequest{ConnectionID: laptop.machine.ConnectionID, BindingID: binding, Changes: changes})
	}
	asJSON := http.Header{"Content-Type": {"application/json"}}
	var copies []protocol.CommitChange
	var copied []string
	for i := range 100 {
		copied = append(copied, fmt.Sprintf("copies/%03d.txt", i))
		copies = append(copies, protocol.WriteChange{Path: copied[i], BaseSHA256: protocol.Null[string](), ContentSHA256: sha256Of(machineWords)})
	}
	atTheFloor := stateOfTheDrive()
	refusedCommit, err := throughTheFullDisk.Request(laptop.ctx, http.MethodPost, transferPath+"/commits", asJSON, commitOf(copies...))
	if err != nil || refusedCommit.Status != http.StatusServiceUnavailable || refusedCommit.Header.Get("Retry-After") != "60" {
		t.Fatalf("the laptop's commit of %d new paths of content the drive holds through the entry whose disk is full = %d %s with Retry-After %q: %v; want 503 with Retry-After 60",
			len(copies), refusedCommit.Status, refusedCommit.Body, refusedCommit.Header.Get("Retry-After"), err)
	}
	if after := stateOfTheDrive(); !reflect.DeepEqual(after, atTheFloor) {
		t.Fatalf("the commit the entry whose disk is full refused took the drive from %+v to %+v; want it unchanged", atTheFloor, after)
	}
	var recorded []any
	c.eventually("the record of the commit the entry whose disk is full refused", 10*time.Second, func() (bool, string) {
		recorded = nil
		answered := false
		for _, record := range c.logRecords(full.name) {
			if record["http.route"] == "/v1/client/drives/{drive_id}/commits" {
				recorded = append(recorded, record["msg"])
				answered = answered || record["msg"] == "http.request.completed" && record["http.response.status_code"] == float64(http.StatusServiceUnavailable)
			}
		}
		return answered, fmt.Sprint(recorded)
	})
	if want := []any{"http.request.completed"}; !reflect.DeepEqual(recorded, want) {
		t.Fatalf("the entry whose disk is full recorded the commit it refused as %v; want only %v, since a refusal at the floor is no internal error", recorded, want)
	}
	settled, err := throughTheFullDisk.Request(laptop.ctx, http.MethodPost, transferPath+"/commits", asJSON, commitOf(protocol.DeleteChange{Path: "from-the-machine.txt", BaseSHA256: sha256Of(machineWords)}))
	afterTheDeletion, want := stateOfTheDrive(), atTheFloor
	want.files, want.versions, want.changes, want.seq = want.files-1, want.versions+1, want.changes+1, want.seq+1
	want.listed = slices.DeleteFunc(slices.Clone(want.listed), func(path string) bool { return path == "from-the-machine.txt" })
	if err != nil || settled.Status != http.StatusOK || decoded(settled)["seq"] != float64(want.seq) || !reflect.DeepEqual(afterTheDeletion, want) {
		t.Fatalf("the laptop's commit of a deletion through the entry whose disk is full = %d %s: %v, and took the drive from %+v to %+v; want it to land as seq %d with %+v",
			settled.Status, settled.Body, err, atTheFloor, afterTheDeletion, want.seq, want)
	}
	changedTo(want.seq)
	landed := decoded(transfer("commit of the same new paths with room again", http.MethodPost, transferPath+"/commits", asJSON, commitOf(copies...)))
	accepted := 0
	for _, result := range landed["results"].([]any) {
		if result.(map[string]any)["status"] == "accepted" {
			accepted++
		}
	}
	afterTheCopies, want := stateOfTheDrive(), afterTheDeletion
	want.files, want.versions, want.changes, want.seq = want.files+len(copies), want.versions+len(copies), want.changes+len(copies), want.seq+1
	want.listed = slices.Sorted(slices.Values(append(slices.Clone(want.listed), copied...)))
	if landed["seq"] != float64(want.seq) || accepted != len(copies) || !reflect.DeepEqual(afterTheCopies, want) {
		t.Fatalf("the same commit with room again answered seq %v with %d of %d changes accepted and took the drive from %+v to %+v; want it to land once, as seq %d with %+v",
			landed["seq"], accepted, len(copies), afterTheDeletion, afterTheCopies, want.seq, want)
	}

	changedTo(want.seq)
	done("take the drive from the Session", c.call(http.MethodDelete, "/v1/sessions/"+session+"/drives/"+drive, header, nil), http.StatusNoContent)
	if drives := object("read the Session", c.call(http.MethodGet, "/v1/sessions/"+session, header, nil), http.StatusOK)["drives"]; !reflect.DeepEqual(drives, []any{}) {
		t.Fatalf("the Session holds the drives %v after the drive was taken from it", drives)
	}
	done("delete the drive", c.call(http.MethodDelete, drivePath, header, nil), http.StatusNoContent)
	done("read the deleted drive", c.call(http.MethodGet, drivePath, header, nil), http.StatusNotFound)
	if listed := data("list the drives", c.call(http.MethodGet, "/v1/drives", header, nil)); len(listed) != 0 {
		t.Fatalf("after its deletion the drives listed are %v", listed)
	}
	var seqs []float64
	for _, frame := range changes.seen("drive.changed") {
		seqs = append(seqs, frame["seq"].(float64))
	}
	if expected := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9}; !slices.Equal(seqs, expected) {
		t.Fatalf("the live change stream gave the seqs %v; want %v", seqs, expected)
	}
}
