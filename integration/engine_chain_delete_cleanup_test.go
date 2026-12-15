package integration

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (c *engineChain) deletionCleanup(session string, picture []byte) string {
	c.t.Helper()
	var finished bool
	var attachments int
	if err := c.admin.QueryRow(`SELECT delete_cleanup_finished_at IS NOT NULL, (SELECT count(*) FROM session_attachments WHERE session_id=$1) FROM sessions WHERE id=$1`, session).Scan(&finished, &attachments); err != nil {
		c.t.Fatal(err)
	}
	_, bound := c.binding(session)
	return fmt.Sprintf("finished=%v bound=%v attachments=%d stored=%d", finished, bound, attachments, len(c.homeFilesHolding(string(picture))))
}

func TestADeletionWhoseCleanupCallIsLostStaysOwedAndIsSentAgainUnderTheSameOperationUntilTheRuntimeAnswers(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	for _, row := range []struct {
		name    string
		point   holdPoint
		answers []string
	}{
		{"never reached the Runtime", beforeTheCall, []string{"none", "completed"}},
		{"the Runtime completed unanswered", beforeItsAnswer, []string{"completed", "completed"}},
	} {
		session := c.createSession(v.key, v.agent)
		block, _ := pictureBlock(t, 16, 9)
		picture, err := base64.StdEncoding.DecodeString(block["source"].(map[string]any)["data"].(string))
		if err != nil {
			t.Fatal(err)
		}
		text := "a picture whose cleanup " + row.name
		v.provider.answers(row.name, text, "the reply to "+text)
		c.sendContent(v.key, session, textBlock(text), block)
		c.awaitAnswered(v.key, session, text+"|<image>", "the reply to "+text)
		held, _ := c.binding(session)

		cleaning := func(request []byte) bool {
			return decoded(t, request, &agentruntimev1.CleanupSessionRequest{}).GetSessionId() == session
		}
		lost := toRuntime.hold("CleanupSession", row.point, cleaning)
		again := toRuntime.hold("CleanupSession", beforeTheCall, cleaning)
		if deleted := c.call(http.MethodDelete, "/v1/sessions/"+session, apiKey(v.key), nil); deleted.status != http.StatusOK {
			t.Fatalf("delete the Session whose cleanup %s = %d %s; want 200", row.name, deleted.status, deleted.body)
		}
		lost.await(30 * time.Second)
		lost.lose()
		again.await(afterTheLongestPause)
		if got, want := c.deletionCleanup(session, picture), "finished=false bound=true attachments=1 stored=1"; got != want {
			t.Fatalf("while the cleanup that %s is sent again: %s; want %s", row.name, got, want)
		}
		again.release()
		c.eventually("the cleanup that "+row.name+" finished with the binding and the picture gone", 30*time.Second, func() (bool, string) {
			state := c.deletionCleanup(session, picture)
			return state == "finished=true bound=false attachments=0 stored=0", state
		})

		var calls []relayedCall
		for _, call := range toRuntime.callsOf("CleanupSession") {
			if cleaning(call.request) {
				calls = append(calls, call)
			}
		}
		var answers []string
		for _, call := range calls {
			answer := "none"
			if len(call.answers) == 1 {
				outcome := decoded(t, call.answers[0], &agentruntimev1.CleanupSessionResponse{})
				switch {
				case outcome.GetCompleted() != nil:
					answer = "completed"
				case outcome.GetDuplicate() != nil:
					answer = "duplicate"
				default:
					answer = fmt.Sprint(outcome)
				}
			}
			answers = append(answers, answer)
		}
		if !reflect.DeepEqual(answers, row.answers) {
			t.Fatalf("the cleanup calls of the Session whose cleanup %s were answered %v; want %v", row.name, answers, row.answers)
		}
		first := decoded(t, calls[0].request, &agentruntimev1.CleanupSessionRequest{})
		if got, want := []any{first.GetBindingId(), first.GetBindingGeneration(), first.GetReason()}, []any{held.bindingID, held.generation, agentruntimev1.CleanupSessionReason_CLEANUP_SESSION_REASON_OPERATOR_REQUESTED}; !reflect.DeepEqual(got, want) || first.GetCleanupOperationId() == "" {
			t.Fatalf("the first cleanup call of the Session whose cleanup %s named %v under the operation %q; want %v under one operation", row.name, got, first.GetCleanupOperationId(), want)
		}
		if second := decoded(t, calls[1].request, &agentruntimev1.CleanupSessionRequest{}); !proto.Equal(first, second) {
			t.Fatalf("the cleanup of the Session whose cleanup %s was sent again as %v; want the first call, %v", row.name, second, first)
		}
	}
}
