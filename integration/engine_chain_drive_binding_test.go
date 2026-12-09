package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

type driveOfTheLaptop struct {
	c       *engineChain
	key     string
	laptop  *connectedMachine
	drive   string
	binding string
}

func (d driveOfTheLaptop) upload(path, content string) map[string]any {
	d.c.t.Helper()
	return objectOf(d.c.t, "upload "+path, d.c.callForm("/v1/drives/"+d.drive+"/files", d.key, map[string]string{"path": path}, map[string][]byte{"file": []byte(content)}), http.StatusCreated)
}

func (d driveOfTheLaptop) transfer(method, route string) enginetest.Response {
	d.c.t.Helper()
	query := url.Values{"protocol_version": {"1"}, "connection_id": {d.laptop.machine.ConnectionID}, "binding_id": {d.binding}}
	answer, err := d.laptop.machine.CLI.Request(d.laptop.ctx, method, "/v1/client/drives/"+d.drive+route+"?"+query.Encode(), nil, nil)
	if err != nil {
		d.c.t.Fatalf("the laptop's request %s %s: %v", method, route, err)
	}
	return answer
}

func (d driveOfTheLaptop) listedFiles() (any, []string) {
	d.c.t.Helper()
	answer := d.transfer(http.MethodGet, "/files")
	if answer.Status != http.StatusOK {
		d.c.t.Fatalf("the laptop's list of the files of %s = %d %s", d.drive, answer.Status, answer.Body)
	}
	var listed struct {
		StartSeq any `json:"start_seq"`
		Files    []struct {
			Path string `json:"path"`
		} `json:"files"`
	}
	if err := json.Unmarshal(answer.Body, &listed); err != nil {
		d.c.t.Fatal(err)
	}
	paths := []string{}
	for _, file := range listed.Files {
		paths = append(paths, file.Path)
	}
	return listed.StartSeq, paths
}

func (c *engineChain) createDrive(key string) string {
	c.t.Helper()
	drive, _ := objectOf(c.t, "create a drive", c.call(http.MethodPost, "/v1/drives", apiKey(key), map[string]any{}), http.StatusCreated)["id"].(string)
	return drive
}

func (c *engineChain) addDrive(key, session, drive string) {
	c.t.Helper()
	objectOf(c.t, "add the drive "+drive, c.call(http.MethodPost, "/v1/sessions/"+session+"/drives", apiKey(key), map[string]any{"drive_id": drive, "access": "read_write"}), http.StatusCreated)
}

func TestADriveAddedWhileItsMachinesStreamIsOpenIsMountedListedAndNoticedAtItsNextCommitAndOneNeverCommittedGetsNoNoticeAtResume(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, _ := c.createSessionOn(v.key, v.agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	committed := driveOfTheLaptop{c: c, key: v.key, laptop: laptop, drive: c.createDrive(v.key), binding: laptop.preparedFor(session)}
	committed.upload("notes/a.txt", "the first words")
	if noticed := laptop.noticesOf(committed.drive); len(noticed) != 0 {
		t.Fatalf("before it was added the laptop was told of the drive's seqs %v; want none", noticed)
	}

	c.addDrive(v.key, session, committed.drive)
	c.eventually("the laptop mounts the added drive", 30*time.Second, func() (bool, string) {
		mounted := laptop.mountedDrives()
		return slices.ContainsFunc(mounted, func(drives []string) bool { return slices.Equal(drives, []string{committed.drive + " read_write"}) }), fmt.Sprint(mounted)
	})
	if seq, paths := committed.listedFiles(); seq != float64(1) || !slices.Equal(paths, []string{"notes/a.txt"}) {
		t.Fatalf("the laptop's first list of the added drive's files is %v from seq %v; want notes/a.txt from seq 1", paths, seq)
	}
	committed.upload("notes/b.txt", "the second words")
	c.eventually("the laptop is told of the added drive's next commit", 30*time.Second, func() (bool, string) {
		noticed := laptop.noticesOf(committed.drive)
		return len(noticed) > 0 && noticed[len(noticed)-1] == 2, fmt.Sprint(noticed)
	})

	laptop.machine.Close()
	laptop.served.Wait()
	toldBefore := len(laptop.noticesOf(committed.drive))
	mountedBefore := len(laptop.mountedDrives())
	empty := driveOfTheLaptop{c: c, key: v.key, laptop: laptop, drive: c.createDrive(v.key), binding: committed.binding}
	c.addDrive(v.key, session, empty.drive)
	laptop.resumesItsStream()
	both := []string{committed.drive + " read_write", empty.drive + " read_write"}
	slices.Sort(both)
	c.eventually("the laptop is sent the drives with the one never committed after its stream resumed", 30*time.Second, func() (bool, string) {
		mounted := laptop.mountedDrives()
		if len(mounted) <= mountedBefore {
			return false, fmt.Sprint(mounted)
		}
		last := slices.Clone(mounted[len(mounted)-1])
		slices.Sort(last)
		return slices.Equal(last, both), fmt.Sprint(mounted)
	})
	if noticed := laptop.noticesOf(committed.drive); len(noticed) != toldBefore+1 || noticed[len(noticed)-1] != 2 {
		t.Fatalf("across the resume the laptop was told of the committed drive's seqs %v; want one more notice, of seq 2, after the first %d", noticed, toldBefore)
	}
	if noticed := laptop.noticesOf(empty.drive); len(noticed) != 0 {
		t.Fatalf("at the resume the laptop was told of the never committed drive's seqs %v; want none", noticed)
	}
	if seq, paths := empty.listedFiles(); seq != float64(0) || len(paths) != 0 {
		t.Fatalf("the laptop lists the never committed drive's files %v from seq %v; want none from seq 0", paths, seq)
	}
}

func TestAContentHeldByTwoPathsIsDownloadedUntilTheLastVersionHoldingItIsRemoved(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	drive := c.createDrive(v.key)
	created := objectOf(t, "create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"drives":    []any{map[string]any{"drive_id": drive, "access": "read_write"}},
		"computers": []any{map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"}},
	}), http.StatusOK)
	session, _ := created["id"].(string)
	d := driveOfTheLaptop{c: c, key: v.key, laptop: laptop, drive: drive, binding: laptop.preparedFor(session)}
	const shared = "the words both paths hold"
	firstOf := map[string]string{}
	for _, path := range []string{"a.txt", "b.txt"} {
		version := d.upload(path, shared)
		firstOf[path], _ = version["version_id"].(string)
	}
	downloaded := func() enginetest.Response {
		t.Helper()
		return d.transfer(http.MethodGet, "/content/"+sha256Of(shared))
	}
	replace := func(path string) {
		t.Helper()
		for at := range 11 {
			d.upload(path, fmt.Sprintf("%s, replaced %d times", path, at+1))
		}
		versions, _ := objectOf(t, "list the versions of "+path, c.call(http.MethodGet, "/v1/drives/"+drive+"/files/versions?path="+path+"&limit=100", apiKey(v.key), nil), http.StatusOK)["data"].([]any)
		if len(versions) != 11 {
			t.Fatalf("after eleven replacements %s keeps %d versions; want the current one and ten old ones", path, len(versions))
		}
		if got := refusal(t, c.call(http.MethodGet, "/v1/drives/"+drive+"/versions/"+firstOf[path], apiKey(v.key), nil)); got != "404 not_found_error" {
			t.Fatalf("the removed first version of %s = %s; want 404 not_found_error", path, got)
		}
	}

	replace("a.txt")
	if answer := downloaded(); answer.Status != http.StatusOK || string(answer.Body) != shared {
		t.Fatalf("with b.txt still holding it the laptop's download of the content = %d %q; want 200 %q", answer.Status, answer.Body, shared)
	}
	replace("b.txt")
	answer := downloaded()
	refused, err := answer.Error()
	if err != nil || answer.Status != http.StatusNotFound || refused.Code != protocol.ErrorContentNotFound {
		t.Fatalf("with no version holding it the laptop's download of the content = %d %s (%v); want 404 content_not_found", answer.Status, answer.Body, err)
	}
}
