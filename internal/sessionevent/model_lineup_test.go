package sessionevent

import (
	"context"
	"errors"
	"testing"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type countingStore struct{ appended int }

func (s *countingStore) AppendClientEvents(context.Context, workspace.ID, string, []preparedEvent, appendIdempotency, appendSettings) (*appendOutcome, error) {
	s.appended++
	return &appendOutcome{}, nil
}

func TestASessionThatMayUseAModelNoLongerOfferedTakesOnlyAnInterruptAndNothingOfARefusedRequestIsStored(t *testing.T) {
	message := IncomingEvent{Type: EventTypeUserMessage, Content: []ContentBlock{{Type: "text", Text: "hello"}}}
	interrupt := IncomingEvent{Type: EventTypeUserInterrupt}
	for _, tc := range []struct {
		name    string
		out     string
		events  []IncomingEvent
		refused bool
	}{
		{"a message to a Session of a retired model", "zai/glm-5.3", []IncomingEvent{message}, true},
		{"an interrupt with a message", "zai/glm-5.3", []IncomingEvent{interrupt, message}, true},
		{"an interrupt alone", "zai/glm-5.3", []IncomingEvent{interrupt}, false},
		{"a message to a Session whose models are offered", "", []IncomingEvent{message}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &countingStore{}
			asked := 0
			service := NewService(store, WithModelOutOfTheLineup(func(_ context.Context, ws workspace.ID, session string) (string, error) {
				asked++
				if ws != "wksp_a" || session != "sesn_a" {
					t.Fatalf("asked about %s %s", ws, session)
				}
				return tc.out, nil
			}))
			_, err := service.AppendClientEvents(context.Background(), "wksp_a", "sesn_a", "", AppendRequest{Events: tc.events})
			var validation *ValidationError
			if refused := errors.As(err, &validation); refused != tc.refused {
				t.Fatalf("refused = %v (%v); want %v", refused, err, tc.refused)
			}
			if tc.refused && validation.Message != "the model zai/glm-5.3 of this Session is no longer offered; the Session stays readable and takes only an interrupt" {
				t.Fatalf("the refusal says %q", validation.Message)
			}
			if want := map[bool]int{true: 0, false: 1}[tc.refused]; store.appended != want {
				t.Fatalf("the store was asked %d times; want %d", store.appended, want)
			}
			if tc.out != "" && !tc.refused && asked != 0 {
				t.Fatalf("an interrupt alone asked for the Session's models %d times", asked)
			}
		})
	}
}
