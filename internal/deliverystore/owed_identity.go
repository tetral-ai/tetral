package deliverystore

import "github.com/tetral-ai/tetral/internal/runtimecontrol"

func (owed OwedWork) inputIdentity() runtimecontrol.InputIdentity {
	return runtimecontrol.InputIdentity{
		WorkspaceID:     owed.WorkspaceID,
		SessionID:       owed.SessionID,
		SessionThreadID: owed.SessionThreadID,
		RuntimeInputID:  owed.RuntimeInputID,
		InputKind:       owed.InputKind,
		EventIDs:        owed.EventIDs,
		SequenceFrom:    owed.SequenceFrom,
		SequenceTo:      owed.SequenceTo,
	}
}
