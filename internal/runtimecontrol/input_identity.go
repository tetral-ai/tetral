package runtimecontrol

type InputIdentity struct {
	WorkspaceID     string
	SessionID       string
	SessionThreadID string
	RuntimeInputID  string
	InputKind       string
	EventIDs        []string
	SequenceFrom    int64
	SequenceTo      int64
}
