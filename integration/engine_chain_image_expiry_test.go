package integration

import (
	"encoding/base64"
	"reflect"
	"testing"
	"time"
)

func TestAnImageAToolViewedIsListedAndStreamedAsItsBytesWhileItLivesAndAsExpiredOnceItsLifetimeHasPassed(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	stream := c.follow(v.key, session)
	first, second := picture(t, 200), picture(t, 90)
	view := func(path string) providerAnswer {
		return providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("view_image", map[string]any{"path": path, "computer_id": computers[0]})}}
	}
	results := func() []any {
		var contents []any
		for _, event := range c.sessionEvents(v.key, session) {
			if event["type"] == "agent.tool_result" {
				contents = append(contents, event["content"])
			}
		}
		return contents
	}
	streamed := func(count int) []any {
		var contents []any
		for _, event := range stream.await("agent.tool_result", count) {
			contents = append(contents, event["content"])
		}
		return contents
	}
	bytesOf := func(data []byte) any {
		return []any{map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(data)}}}
	}
	expired := []any{map[string]any{"type": "text", "text": "[image expired]"}}

	v.provider.expect(providerExpectation{ID: "views a", Contains: "look at a", Answer: view("/home/dev/project/a.png")})
	v.provider.expect(providerExpectation{ID: "saw a", Contains: "look at a", Answer: textReply("A line.")})
	c.sendMessage(v.key, session, "look at a")
	viewed := laptop.views(laptop.nextTool(30*time.Second), first, nil)
	v.provider.reached("saw a", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if listed, sent := results(), streamed(1); !reflect.DeepEqual(listed, []any{bytesOf(first)}) || !reflect.DeepEqual(sent, listed) {
		t.Fatalf("while the image lives its result is listed as %.600v and streamed as %.600v; want the image's bytes in both", listed, sent)
	}
	laptop.sendsAgain(viewed)
	if got, want := c.imagesOfTheSession(session), "0 staged, 1 stored"; got != want {
		t.Fatalf("after the laptop sent its report of the image again the Session holds %s images; want %s", got, want)
	}

	stored := v.controller.hold("SettleMachineCallResult", beforeTheCall, func([]byte) bool { return true })
	t.Cleanup(stored.release)
	v.provider.expect(providerExpectation{ID: "views b", Contains: "look at b", Answer: view("/home/dev/project/b.png")})
	v.provider.expect(providerExpectation{ID: "saw b", Contains: "look at b", Answer: textReply("Another line.")})
	c.sendMessage(v.key, session, "look at b")
	laptop.views(laptop.nextTool(30*time.Second), second, nil)
	stored.await(30 * time.Second)
	aged, err := c.admin.Exec(`UPDATE session_attachments SET created_at = created_at - interval '2 hours' WHERE session_id = $1`, session)
	if err != nil {
		t.Fatal(err)
	}
	if rows, _ := aged.RowsAffected(); rows != 2 {
		t.Fatalf("the Session holds %d stored images before the second result is written; want the two that were viewed", rows)
	}
	stored.release()
	v.provider.reached("saw b", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	if listed := results(); !reflect.DeepEqual(listed, []any{expired, expired}) {
		t.Fatalf("after the lifetime of both images their results are listed as %.600v; want each as the text that the image expired", listed)
	}
	if sent := streamed(2); !reflect.DeepEqual(sent, []any{bytesOf(first), expired}) {
		t.Fatalf("the stream gave the results %.600v; want the first with its bytes, as it was sent while the image lived, and the second as the text that the image expired", sent)
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Fatalf("the Session shows the errors %q; want none", got)
	}
}
