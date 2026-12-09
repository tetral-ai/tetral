package integration

import (
	"net/http"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
)

const platformText = "You are Tetral Agent. You work through your tools on the computers of this session, which are listed below.\n\n" +
	"Files you write on a computer outside a drive stay on that computer. An ephemeral sandbox belongs to this session and can be replaced; its local files and running commands are then gone. A persistent machine or container outlives this session. Files in a drive are shared by every computer of this session and are kept after it ends. Save work that must last, or that the user should receive, into a drive when this session has one.\n\n" +
	"Messages from the platform tell you when a computer, a drive or your tools change."

func TestTheFirstTurnsSystemPromptStaysAndEachChangeIsToldToTheModelOnceByAHotAndByAColdRuntime(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	done := func(what string, answer publicAnswer, want int) map[string]any {
		t.Helper()
		if answer.status != want {
			t.Fatalf("%s = %d %s; want %d", what, answer.status, answer.body, want)
		}
		return answer.json(t)
	}
	drive, _ := done("create the drive", c.call(http.MethodPost, "/v1/drives", apiKey(v.key), map[string]any{
		"skills_path": "team/skills", "memory": map[string]any{"path": "notes/memory", "instructions": "Write every date as ISO 8601."},
	}), http.StatusCreated)["id"].(string)
	created := done("create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"drives": []any{map[string]any{"drive_id": drive, "access": "read_only"}},
		"computers": []any{
			map[string]any{"instance_id": laptop.instance, "working_directory": "/Users/me/project",
				"drive_exclude": []any{map[string]any{"drive_id": drive, "paths": []any{"datasets/", "tmp/"}}}},
			map[string]any{},
		},
	}), http.StatusOK)
	session, _ := created["id"].(string)
	computers, _ := created["computers"].([]any)
	if len(computers) != 2 {
		t.Fatalf("the created Session holds computers %v; want two", created["computers"])
	}
	onTheLaptop, _ := computers[0].(map[string]any)["id"].(string)
	inTheSandbox, _ := computers[1].(map[string]any)["id"].(string)
	sessionPath := "/v1/sessions/" + session
	setAccess := func(access string) {
		t.Helper()
		done("change the Session's access to the drive", c.call(http.MethodPost, sessionPath+"/drives/"+drive, apiKey(v.key), map[string]any{"access": access}), http.StatusOK)
	}
	turn := func(id, message, reply string) askedModel {
		t.Helper()
		v.provider.answers(id, message, reply)
		c.sendMessage(v.key, session, message)
		return v.provider.reached(id, "finished", 30*time.Second).asked(t)
	}
	loads := func() int { return len(v.controller.callsOf("LoadContext")) }

	first := turn("first", "the first message", "the first reply")
	system := []string{
		platformText,
		"Drives of this session:\n" +
			"- $TETRAL_DRIVES/" + drive + " (read-only). Memory folder: $TETRAL_DRIVES/" + drive + "/notes/memory/. Skills folder: $TETRAL_DRIVES/" + drive + "/team/skills/.\n" +
			"  Memory instructions: Write every date as ISO 8601.\n" +
			"When a Skill may help, look in these Skills folders for one that fits, and use it if it does.\n" +
			"$TETRAL_DRIVES is set in your commands' environment; edit and view_image take the absolute path, which a command such as echo \"$TETRAL_DRIVES\" prints.",
		"Computers of this session:\n" +
			"- " + onTheLaptop + ": persistent machine, working directory /Users/me/project, networking blocked; commands run in a sandbox; " + drive + ": datasets/, tmp/ are not on this computer\n" +
			"- " + inTheSandbox + ": ephemeral sandbox, working directory /workspace, networking unrestricted; commands run unsandboxed",
	}
	history := []string{"user: the first message"}
	if !reflect.DeepEqual(first.system, system) || !reflect.DeepEqual(first.history, history) {
		t.Fatalf("the first turn asked the model under %q with %q; want %q with %q", first.system, first.history, system, history)
	}
	events := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	setAccess("read_write")
	header := apiKey(v.key)
	header.Set("Idempotency-Key", "another-ephemeral-computer")
	added, _ := done("add a computer", c.call(http.MethodPost, sessionPath+"/computers", header, map[string]any{"working_directory": "/srv", "networking": map[string]any{"type": "blocked"}}), http.StatusCreated)["id"].(string)
	laptop.reportDriveSync(session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
	c.eventually("the notice of the computer and the drive sync report held by the Runtime", 30*time.Second, func() (bool, string) {
		inbox := c.inbox(session)
		return len(inbox) == 3 && inbox[1].kind == "machine_message" && inbox[1].status == "accepted" && inbox[2].kind == "drive_sync" && inbox[2].status == "accepted", c.rowsOf(session)
	})
	if shown, _ := c.sessionShows(v.key, session); shown != "idle" {
		t.Fatalf("with a notice and a drive sync report alone the Session shows %q; want idle", shown)
	}

	second := turn("second", "the second message", "the second reply")
	history = append(history, "assistant: the first reply",
		"user: Computer added: "+added+": ephemeral sandbox, working directory /srv, networking blocked; commands run unsandboxed",
		"user: Drive sync of earlier writes on computer "+onTheLaptop+": saved 2 written and 1 deleted files to the drives",
		"user: Your drives changed. Access changed: $TETRAL_DRIVES/"+drive+" is now read-write.",
		"user: the second message")
	if !reflect.DeepEqual(second.system, system) || !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the second turn asked the model under %q with %q; want the first turn's prompt with %q", second.system, second.history, history)
	}
	events = append(events, answered("the second message", "the second reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)
	if got := loads(); got != 1 {
		t.Fatalf("the Runtime that kept the thread read it %d times; want only its first read", got)
	}

	v.runtime.signal(syscall.SIGTERM)
	v.runtime.awaitExit(30 * time.Second)
	setAccess("read_only")
	laptop.reportDriveSync(session, "sync_2", protocol.DriveSyncOutcome{Committed: 5, Deleted: 0, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
	v.startRuntime()

	third := turn("third", "the third message", "the third reply")
	history = append(history, "assistant: the second reply",
		"user: Your drives changed. Access changed: $TETRAL_DRIVES/"+drive+" is now read-only.",
		"user: Drive sync of earlier writes on computer "+onTheLaptop+": saved 5 written and 0 deleted files to the drives",
		"user: the third message")
	if !reflect.DeepEqual(third.system, system) || !reflect.DeepEqual(third.history, history) {
		t.Fatalf("the turn of a Runtime that read the thread from what is stored asked the model under %q with %q; want the first turn's prompt with %q", third.system, third.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(events, answered("the third message", "the third reply")...)...)
	if got := loads(); got != 2 {
		t.Fatalf("the thread was read %d times; want once by each Runtime", got)
	}
	for _, row := range c.inbox(session) {
		if row.status != "committed" {
			t.Fatalf("after every turn the stored inputs are %+v; want each committed", c.inbox(session))
		}
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want once for each message and never for a notice or a drive sync report alone", len(arrivals))
	}
}
