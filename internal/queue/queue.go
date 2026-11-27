package queue

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/storage"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	JobIDPrefix    = "qjob_"
	LeaseTokenSize = 16
)

const (
	KindRuntimeInput         = "runtime_input"
	KindRuntimeRecovery      = "runtime_recovery"
	KindRuntimeConfigUpdate  = "runtime_config_update"
	KindCleanupSession       = "cleanup_session"
	KindSessionDeleteCleanup = "session_delete_cleanup"

	MaxRuntimeInputEventRefsPerJob = 512

	MaxQueueJobPayloadBytes         = 64 * 1024
	MaxQueueLeaseOwnerBytes         = 256
	MaxQueuePartitionKeyBytes       = 512
	MaxQueueDedupeKeyBytes          = 1280
	MaxQueueJobIDBytes              = len(JobIDPrefix) + 16
	MaxQueueJobKindBytes            = len(KindSessionDeleteCleanup)
	MaxQueueJobStatusBytes          = len(StatusDeadLettered)
	MaxQueueTimestampBytes          = 35
	MaxQueueLeaseTokenBytes         = len("qlt_") + 2*LeaseTokenSize
	MaxQueueTraceContextBytes       = 55
	maxProtoFieldTagBytes           = 2
	maxProtoStringLengthBytes       = 3
	maxProtoInt32Bytes              = 10
	queueLeaseRepeatedTagBytes      = 1
	queueLeaseJobLengthBytes        = 3
	QueueLeaseResponseFixedOverhead = 64 * 1024
	jobRunnerLeaseRetryHintBytes    = 6
)

const (
	MinJobRunnerLeaseDuration = 5 * time.Second
	MaxJobRunnerLeaseDuration = 300 * time.Second

	jobRunnerCallBudget            = 1000 * time.Millisecond
	jobRunnerCallTurns             = 16
	jobRunnerCallRawCandidates     = 128
	jobRunnerCallLeaseTransactions = 16
	jobRunnerTenantWindow          = 32
	jobRunnerStatementTimeout      = 40 * time.Millisecond
	jobRunnerLockTimeout           = 10 * time.Millisecond
	jobRunnerActiveRetryAfter      = 100 * time.Millisecond
	jobRunnerIdleRetryAfter        = 1000 * time.Millisecond
	jobRunnerCleanupInterval       = time.Second
	jobRunnerCleanupKeys           = 128
	jobRunnerCleanupTimeout        = 200 * time.Millisecond
)

type QueueJobFieldBound struct {
	Name            string
	MaxValueBytes   int
	Numeric         bool
	SeparatePayload bool
}

func queueJobFieldBounds() []QueueJobFieldBound {
	return []QueueJobFieldBound{
		{Name: "id", MaxValueBytes: MaxQueueJobIDBytes},
		{Name: "workspace_id", MaxValueBytes: workspace.MaxWorkspaceIDBytes},
		{Name: "kind", MaxValueBytes: MaxQueueJobKindBytes},
		{Name: "partition_key", MaxValueBytes: MaxQueuePartitionKeyBytes},
		{Name: "dedupe_key", MaxValueBytes: MaxQueueDedupeKeyBytes},
		{Name: "payload_version", MaxValueBytes: maxProtoInt32Bytes, Numeric: true},
		{Name: "payload_json", MaxValueBytes: MaxQueueJobPayloadBytes, SeparatePayload: true},
		{Name: "status", MaxValueBytes: MaxQueueJobStatusBytes},
		{Name: "priority", MaxValueBytes: maxProtoInt32Bytes, Numeric: true},
		{Name: "available_at", MaxValueBytes: MaxQueueTimestampBytes},
		{Name: "leased_by", MaxValueBytes: MaxQueueLeaseOwnerBytes},
		{Name: "lease_token", MaxValueBytes: MaxQueueLeaseTokenBytes},
		{Name: "leased_at", MaxValueBytes: MaxQueueTimestampBytes},
		{Name: "leased_until", MaxValueBytes: MaxQueueTimestampBytes},
		{Name: "attempt_count", MaxValueBytes: maxProtoInt32Bytes, Numeric: true},
		{Name: "max_attempts", MaxValueBytes: maxProtoInt32Bytes, Numeric: true},
		{Name: "trace_context", MaxValueBytes: MaxQueueTraceContextBytes},
	}
}

func QueueJobFieldBounds() []QueueJobFieldBound {
	return queueJobFieldBounds()
}

func QueueJobFieldEnvelopeBytes(bound QueueJobFieldBound) int {
	if bound.Numeric {
		return maxProtoFieldTagBytes + bound.MaxValueBytes
	}
	valueBytes := bound.MaxValueBytes
	if bound.SeparatePayload {
		valueBytes = 0
	}
	return maxProtoFieldTagBytes + maxProtoStringLengthBytes + valueBytes
}

func queueJobEnvelopeAllowance() int {
	total := queueLeaseRepeatedTagBytes + queueLeaseJobLengthBytes
	for _, bound := range queueJobFieldBounds() {
		total += QueueJobFieldEnvelopeBytes(bound)
	}
	return total
}

func QueueJobEnvelopeAllowance() int {
	return queueJobEnvelopeAllowance()
}

const (
	StatusPending      = "pending"
	StatusLeased       = "leased"
	StatusAcknowledged = "acknowledged"
	StatusCancelled    = "cancelled"
	StatusDeadLettered = "dead_lettered"
)

const DefaultMaxAttempts = 10

const MaintenanceBatchLimit = 100

const (
	JobRunnerTerminalRetentionAge   = 24 * time.Hour
	JobRunnerDeadLetterRetentionAge = 7 * 24 * time.Hour
	JobRunnerRetentionStateLimit    = 256
)

var JobRunnerTerminalStates = []string{StatusAcknowledged, StatusCancelled, StatusDeadLettered}

type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

type IntegrityError struct {
	Message string
}

func (e *IntegrityError) Error() string { return e.Message }

var ErrJobRunnerSchedulerClosed = errors.New("queue: job runner scheduler is closed")

type Job struct {
	ID                     string
	WorkspaceID            workspace.ID
	Kind                   string
	PartitionKey           string
	QueuePartitionSequence int64
	DedupeKey              string
	PayloadVersion         int
	PayloadJSON            json.RawMessage
	Status                 string
	Priority               int
	AvailableAt            time.Time
	LeasedBy               string
	LeaseToken             string
	LeasedAt               *time.Time
	LeasedUntil            *time.Time
	AttemptCount           int
	MaxAttempts            int
	CreatedAt              time.Time
	UpdatedAt              time.Time
	TraceContext           string
	ReadyAt                time.Time
}

const (
	DeliveryScopePartition = "partition"
	DeliveryScopeThread    = "thread"
	DeliveryScopeSession   = "session"

	ControlClassOrdinary  = "ordinary"
	ControlClassInterrupt = "interrupt"
	ControlClassAgentMail = "agent_mail"
)

type MetricsSnapshot struct {
	Kind             string
	PendingJobs      int
	ReadyJobs        int
	LeasedJobs       int
	RetryPendingJobs int
	DeadLetteredJobs int
	ReadyLagSeconds  float64
}

type EnqueueRequest struct {
	ID               string
	WorkspaceID      workspace.ID
	Kind             string
	PartitionKey     string
	DedupeKey        string
	PayloadVersion   int
	PayloadJSON      json.RawMessage
	Priority         int
	MaxAttempts      int
	AvailableAt      time.Time
	Now              time.Time
	CausalSessionID  string
	DeliveryScope    string
	DeliveryThreadID string
	ControlClass     string
}

type LeaseJobRunnerJobsRequest struct {
	LeaseOwner    string
	MaxJobs       int
	LeaseDuration time.Duration
}

type LeaseJobRunnerJobsResult struct {
	Jobs                      []*Job
	RetryAfter                time.Duration
	LockTimeouts              int
	StatementTimeouts         int
	DiscoveryTimeoutOperation string
	DiscoveryTimeoutKind      string
	StopFailure               error
}

type ReleaseUnstartedJobRequest struct {
	WorkspaceID workspace.ID
	JobID       string
	LeaseToken  string
}

type HeartbeatRequest struct {
	WorkspaceID   workspace.ID
	JobID         string
	LeaseToken    string
	LeaseDuration time.Duration
}

type HeartbeatResult struct {
	Updated     bool
	LeasedUntil time.Time
}

type ExactLeaseRequest struct {
	WorkspaceID  workspace.ID
	JobID        string
	LeaseToken   string
	Kind         string
	PartitionKey string
	DedupeKey    string
}

type CancelLeasedRuntimeInputRequest struct {
	Lease          ExactLeaseRequest
	SessionID      string
	RuntimeInputID string
	InputKind      string
	Now            time.Time
}

type DeferLeasedRuntimeInputRequest struct {
	Lease          ExactLeaseRequest
	SessionID      string
	RuntimeInputID string
	InputKind      string
	Now            time.Time
}

type InterruptFenceRequest struct {
	Lease                   ExactLeaseRequest
	SessionID               string
	SessionThreadID         string
	InterruptRuntimeInputID string
	Now                     time.Time
}

type AckRequest struct {
	WorkspaceID workspace.ID
	JobID       string
	LeaseToken  string
	Now         time.Time
}

type RetryRequest struct {
	WorkspaceID  workspace.ID
	JobID        string
	LeaseToken   string
	ErrorKind    string
	ErrorMessage string
	Now          time.Time
}

type DeferRequest struct {
	WorkspaceID workspace.ID
	JobID       string
	LeaseToken  string
	Now         time.Time
}

type DeadLetterRequest struct {
	WorkspaceID  workspace.ID
	JobID        string
	LeaseToken   string
	ErrorKind    string
	ErrorMessage string
	Now          time.Time
}

type ReplaceMalformedRuntimeInputCustodyRequest struct {
	WorkspaceID    workspace.ID
	SessionID      string
	RuntimeInputID string
	JobID          string
	LeaseToken     string
	Now            time.Time
}

type ReplaceMalformedRuntimeInputCustodyResult struct {
	DeadLettered bool
	Replaced     bool
}

type CancelRequest struct {
	WorkspaceID            workspace.ID
	SessionID              string
	SessionThreadID        string
	InterruptFenceSequence int64
	Now                    time.Time
}

type ReclaimExpiredLeasesRequest struct {
	WorkspaceID  workspace.ID
	Kind         string
	Limit        int
	ErrorKind    string
	ErrorMessage string
}

type TargetedCancelRequest struct {
	WorkspaceID  workspace.ID
	JobID        string
	Kind         string
	PartitionKey string
	DedupeKey    string
	Now          time.Time
}

type EmptyPartitionCounterSweepRequest struct {
	Limit int
}

type JobRunnerTerminalRetentionRequest struct {
	Now time.Time
}

type JobRunnerTerminalRetentionResult struct {
	Deleted         int
	Malformed       int
	ExhaustedStates int
}

func NewJobID() string {
	return id.New(JobIDPrefix)
}

func NewLeaseToken() (string, error) {
	bytes := make([]byte, LeaseTokenSize)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return "qlt_" + hex.EncodeToString(bytes), nil
}

func NormalizeEnqueueRequest(request EnqueueRequest) (EnqueueRequest, error) {
	if request.WorkspaceID == "" {
		return EnqueueRequest{}, &ValidationError{Message: "workspace_id is required"}
	}
	if len(request.WorkspaceID) > workspace.MaxWorkspaceIDBytes {
		return EnqueueRequest{}, &ValidationError{Message: "workspace_id exceeds the maximum queue transport size"}
	}
	if request.Kind == "" {
		return EnqueueRequest{}, &ValidationError{Message: "kind is required"}
	}
	if request.PartitionKey == "" {
		return EnqueueRequest{}, &ValidationError{Message: "partition_key is required"}
	}
	if len(request.PartitionKey) > MaxQueuePartitionKeyBytes {
		return EnqueueRequest{}, &ValidationError{Message: "partition_key exceeds the maximum queue transport size"}
	}
	if len(request.DedupeKey) > MaxQueueDedupeKeyBytes {
		return EnqueueRequest{}, &ValidationError{Message: "dedupe_key exceeds the maximum queue transport size"}
	}
	if len(request.PayloadJSON) == 0 {
		return EnqueueRequest{}, &ValidationError{Message: "payload_json is required"}
	}
	if len(request.PayloadJSON) > MaxQueueJobPayloadBytes {
		return EnqueueRequest{}, &ValidationError{Message: "payload_json exceeds the maximum queue job payload size"}
	}
	if request.ID == "" {
		request.ID = NewJobID()
	} else if len(request.ID) > MaxQueueJobIDBytes {
		return EnqueueRequest{}, &ValidationError{Message: "id exceeds the maximum queue transport size"}
	}
	if request.PayloadVersion == 0 {
		request.PayloadVersion = 1
	}
	if request.PayloadVersion < 0 {
		return EnqueueRequest{}, &ValidationError{Message: "payload_version must be positive"}
	}
	if request.MaxAttempts < 0 {
		return EnqueueRequest{}, &ValidationError{Message: "max_attempts must not be negative"}
	}
	if request.Now.IsZero() {
		request.Now = storage.Now()
	}
	request.Now = request.Now.UTC()
	if request.AvailableAt.IsZero() {
		request.AvailableAt = request.Now
	}
	request.AvailableAt = request.AvailableAt.UTC()
	if err := validateCanonicalQueueShape(request); err != nil {
		return EnqueueRequest{}, err
	}
	if err := deriveQueueDeliveryAuthority(&request); err != nil {
		return EnqueueRequest{}, err
	}
	return request, nil
}

func deriveQueueDeliveryAuthority(request *EnqueueRequest) error {
	request.CausalSessionID = ""
	request.DeliveryScope = DeliveryScopePartition
	request.DeliveryThreadID = ""
	request.ControlClass = ControlClassOrdinary

	if request.Kind != KindRuntimeInput && request.Kind != KindRuntimeRecovery &&
		request.Kind != KindRuntimeConfigUpdate && request.Kind != KindCleanupSession &&
		request.Kind != KindSessionDeleteCleanup {
		return nil
	}
	rawPayload, err := decodePayloadObject(request.PayloadJSON)
	if err != nil {
		return err
	}
	payload := payloadTokens(rawPayload)
	sessionID, err := requiredPayloadToken(payload, "session_id")
	if err != nil {
		return err
	}
	request.CausalSessionID = sessionID
	switch request.Kind {
	case KindRuntimeInput, KindRuntimeRecovery:
		threadID, err := requiredPayloadToken(payload, "session_thread_id")
		if err != nil {
			return err
		}
		request.DeliveryScope = DeliveryScopeThread
		request.DeliveryThreadID = threadID
		if request.Kind == KindRuntimeInput && payload["input_kind"] == "interrupt_control" {
			request.ControlClass = ControlClassInterrupt
		} else if request.Kind == KindRuntimeInput && payload["input_kind"] == "agent_mail" {
			request.ControlClass = ControlClassAgentMail
		}
	case KindRuntimeConfigUpdate, KindCleanupSession, KindSessionDeleteCleanup:
		request.DeliveryScope = DeliveryScopeSession
	}
	return nil
}

func MaxJobRunnerLeaseJobs() int {
	return (sessionrpc.MaxQueueLeaseGRPCMessageBytes - QueueLeaseResponseFixedOverhead - jobRunnerLeaseRetryHintBytes) /
		(MaxQueueJobPayloadBytes + QueueJobEnvelopeAllowance())
}

func ValidateJobRunnerLeaseBatchSize(maxJobs int) error {
	if maxJobs <= 0 {
		return &ValidationError{Message: "max_jobs must be positive"}
	}
	if maximum := MaxJobRunnerLeaseJobs(); maxJobs > maximum {
		return &ValidationError{Message: fmt.Sprintf("max_jobs must not exceed %d under the queue lease message capacity", maximum)}
	}
	return nil
}

func ValidateJobRunnerLeaseDuration(duration time.Duration) error {
	if duration < MinJobRunnerLeaseDuration || duration > MaxJobRunnerLeaseDuration {
		return jobRunnerLeaseDurationError()
	}
	return nil
}

func JobRunnerLeaseDurationFromMillis(millis int64) (time.Duration, error) {
	if millis < MinJobRunnerLeaseDuration.Milliseconds() || millis > MaxJobRunnerLeaseDuration.Milliseconds() {
		return 0, jobRunnerLeaseDurationError()
	}
	return time.Duration(millis) * time.Millisecond, nil
}

func jobRunnerLeaseDurationError() error {
	return &ValidationError{Message: fmt.Sprintf("lease_duration_ms must be between %d and %d",
		MinJobRunnerLeaseDuration.Milliseconds(), MaxJobRunnerLeaseDuration.Milliseconds())}
}

func ValidateLeaseJobRunnerJobsRequest(request LeaseJobRunnerJobsRequest) error {
	if err := ValidateLeaseOwner(request.LeaseOwner); err != nil {
		return err
	}
	if err := ValidateJobRunnerLeaseBatchSize(request.MaxJobs); err != nil {
		return err
	}
	return ValidateJobRunnerLeaseDuration(request.LeaseDuration)
}

func ValidateLeaseOwner(leaseOwner string) error {
	if leaseOwner == "" {
		return &ValidationError{Message: "lease_owner is required"}
	}
	if len(leaseOwner) > MaxQueueLeaseOwnerBytes {
		return &ValidationError{Message: "lease_owner exceeds the maximum queue transport size"}
	}
	return nil
}

func validateFencedRequest(workspaceID workspace.ID, jobID string, leaseToken string) error {
	if workspaceID == "" {
		return &ValidationError{Message: "workspace_id is required"}
	}
	if jobID == "" {
		return &ValidationError{Message: "job_id is required"}
	}
	if leaseToken == "" {
		return &ValidationError{Message: "lease_token is required"}
	}
	return nil
}

func validateCancelRequest(request CancelRequest) error {
	if request.WorkspaceID == "" {
		return &ValidationError{Message: "workspace_id is required"}
	}
	if request.SessionID == "" {
		return &ValidationError{Message: "session_id is required"}
	}
	if request.SessionThreadID == "" {
		return &ValidationError{Message: "session_thread_id is required"}
	}
	if request.InterruptFenceSequence <= 0 {
		return &ValidationError{Message: "interrupt_fence_sequence must be positive"}
	}
	return nil
}

func validateReclaimExpiredLeasesRequest(request ReclaimExpiredLeasesRequest) error {
	if request.Limit < 0 {
		return &ValidationError{Message: "limit must not be negative"}
	}
	return nil
}

func FormatPartitionKey(prefix string, workspaceID workspace.ID, resourceID string) string {
	if prefix == "" || workspaceID == "" || resourceID == "" {
		return ""
	}
	return prefix + ":" + string(workspaceID) + ":" + resourceID
}

func FormatSessionPartitionKey(workspaceID workspace.ID, sessionID string) string {
	return FormatPartitionKey("session", workspaceID, sessionID)
}

func FormatRuntimeInputDedupeKey(workspaceID workspace.ID, sessionID string, runtimeInputID string) string {
	if workspaceID == "" || sessionID == "" || runtimeInputID == "" {
		return ""
	}
	return "runtime_input:" + string(workspaceID) + ":" + sessionID + ":" + runtimeInputID
}

func FormatRuntimeRecoveryDedupeKey(workspaceID workspace.ID, sessionID string, sourceEventID string) string {
	return formatQueueDedupeKey(KindRuntimeRecovery, workspaceID, sessionID, sourceEventID)
}

func NewRuntimeRecoveryEnqueueRequest(workspaceID workspace.ID, sessionID string, sessionThreadID string, sourceEventID string, now time.Time) (EnqueueRequest, error) {
	payload, err := json.Marshal(struct {
		SessionID       string `json:"session_id"`
		SessionThreadID string `json:"session_thread_id"`
		SourceEventID   string `json:"source_event_id"`
	}{sessionID, sessionThreadID, sourceEventID})
	if err != nil {
		return EnqueueRequest{}, err
	}
	return EnqueueRequest{
		ID: NewJobID(), WorkspaceID: workspaceID, Kind: KindRuntimeRecovery,
		PartitionKey:   FormatSessionPartitionKey(workspaceID, sessionID),
		DedupeKey:      FormatRuntimeRecoveryDedupeKey(workspaceID, sessionID, sourceEventID),
		PayloadVersion: 1, PayloadJSON: payload, MaxAttempts: DefaultMaxAttempts, Now: now,
	}, nil
}

func FormatRuntimeHandoffDedupeKey(workspaceID workspace.ID, sessionID, sessionThreadID, handoffID string) string {
	return formatQueueDedupeKey(KindRuntimeRecovery, workspaceID, sessionID, "handoff:"+sessionThreadID+":"+handoffID)
}

func NewRuntimeHandoffEnqueueRequest(workspaceID workspace.ID, sessionID, sessionThreadID, handoffID string, now time.Time) (EnqueueRequest, error) {
	payload, err := json.Marshal(struct {
		SessionID       string `json:"session_id"`
		SessionThreadID string `json:"session_thread_id"`
		HandoffID       string `json:"handoff_id"`
	}{sessionID, sessionThreadID, handoffID})
	if err != nil {
		return EnqueueRequest{}, err
	}
	return EnqueueRequest{ID: NewJobID(), WorkspaceID: workspaceID, Kind: KindRuntimeRecovery,
		PartitionKey: FormatSessionPartitionKey(workspaceID, sessionID), DedupeKey: FormatRuntimeHandoffDedupeKey(workspaceID, sessionID, sessionThreadID, handoffID),
		PayloadVersion: 1, PayloadJSON: payload, MaxAttempts: DefaultMaxAttempts, Now: now}, nil
}

func FormatTaskNotificationRuntimeInputID(taskID string) string {
	if taskID == "" {
		return ""
	}
	return "task_notification:" + taskID
}

func NewTaskNotificationRuntimeInputEnqueueRequest(workspaceID workspace.ID, sessionID string, sessionThreadID string, taskID string, now time.Time) (EnqueueRequest, error) {
	runtimeInputID := FormatTaskNotificationRuntimeInputID(taskID)
	payload, err := json.Marshal(struct {
		WorkspaceID     string   `json:"workspace_id"`
		SessionID       string   `json:"session_id"`
		SessionThreadID string   `json:"session_thread_id"`
		RuntimeInputID  string   `json:"runtime_input_id"`
		EventIDs        []string `json:"event_ids"`
		SequenceFrom    int64    `json:"sequence_from"`
		SequenceTo      int64    `json:"sequence_to"`
		InputKind       string   `json:"input_kind"`
	}{string(workspaceID), sessionID, sessionThreadID, runtimeInputID, []string{}, 0, 0, "task_notification"})
	if err != nil {
		return EnqueueRequest{}, err
	}
	return EnqueueRequest{
		ID: NewJobID(), WorkspaceID: workspaceID, Kind: KindRuntimeInput,
		PartitionKey:   FormatSessionPartitionKey(workspaceID, sessionID),
		DedupeKey:      FormatRuntimeInputDedupeKey(workspaceID, sessionID, runtimeInputID),
		PayloadVersion: 1, PayloadJSON: payload, MaxAttempts: DefaultMaxAttempts, Now: now,
	}, nil
}

func FormatRuntimeConfigUpdateDedupeKey(workspaceID workspace.ID, sessionID string, configGeneration string) string {
	return formatQueueDedupeKey(KindRuntimeConfigUpdate, workspaceID, sessionID, configGeneration)
}

func FormatCleanupSessionDedupeKey(workspaceID workspace.ID, sessionID string, cleanupJobID string) string {
	return formatQueueDedupeKey(KindCleanupSession, workspaceID, sessionID, cleanupJobID)
}

func FormatSessionDeleteCleanupDedupeKey(workspaceID workspace.ID, sessionID string, deleteCleanupID string) string {
	return formatQueueDedupeKey(KindSessionDeleteCleanup, workspaceID, sessionID, deleteCleanupID)
}

func formatQueueDedupeKey(kind string, workspaceID workspace.ID, ownerID string, itemID string) string {
	if kind == "" || workspaceID == "" || ownerID == "" || itemID == "" {
		return ""
	}
	return kind + ":" + string(workspaceID) + ":" + ownerID + ":" + itemID
}

func validateCanonicalQueueShape(request EnqueueRequest) error {
	if !isKnownKind(request.Kind) {
		return &ValidationError{Message: "unknown queue job kind: " + request.Kind}
	}
	if request.DedupeKey == "" {
		return &ValidationError{Message: "dedupe_key is required for " + request.Kind}
	}
	rawPayload, err := decodePayloadObject(request.PayloadJSON)
	if err != nil {
		return err
	}
	payload := payloadTokens(rawPayload)
	if request.Kind != KindRuntimeRecovery {
		workspaceID, ok := payload["workspace_id"]
		if !ok || workspaceID == "" {
			return &ValidationError{Message: "payload_json missing workspace_id"}
		}
		if workspaceID != string(request.WorkspaceID) {
			return &ValidationError{Message: "payload workspace_id must match queue workspace_id"}
		}
	}
	switch request.Kind {
	case KindRuntimeRecovery:
		recovery, err := DecodeRuntimeRecoveryPayload(request.PayloadJSON)
		if err != nil {
			return err
		}
		dedupe := FormatRuntimeRecoveryDedupeKey(request.WorkspaceID, recovery.SessionID, recovery.SourceEventID)
		if recovery.HandoffID != "" {
			dedupe = FormatRuntimeHandoffDedupeKey(request.WorkspaceID, recovery.SessionID, recovery.SessionThreadID, recovery.HandoffID)
		}
		return requireCanonicalKeys(request, FormatSessionPartitionKey(request.WorkspaceID, recovery.SessionID), dedupe)

	case KindRuntimeInput:
		runtimeInputKeys := []string{"workspace_id", "session_id", "session_thread_id", "runtime_input_id", "event_ids", "sequence_from", "sequence_to", "input_kind"}
		if err := validatePayloadKeys(rawPayload, runtimeInputKeys...); err != nil {
			return err
		}
		sessionID, runtimeInputID, err := requiredPayloadTokens(payload, "session_id", "runtime_input_id")
		if err != nil {
			return err
		}
		if _, _, err := requiredPayloadTokens(payload, "session_thread_id", "input_kind"); err != nil {
			return err
		}
		inputKind := payload["input_kind"]
		if !isRuntimeInputKind(inputKind) {
			return &ValidationError{Message: "runtime_input input_kind is invalid"}
		}
		var eventIDs []string
		if inputKind == "task_notification" || inputKind == "agent_mail" || IsNonStartingRuntimeInputKind(inputKind) {
			eventIDs, err = payloadStringArray(rawPayload, "event_ids", true)
			if err != nil {
				return err
			}
			if value := payload["sequence_from"]; value != "" {
				if _, err := parsePayloadInt64(value, "sequence_from"); err != nil {
					return err
				}
			}
			if value := payload["sequence_to"]; value != "" {
				if _, err := parsePayloadInt64(value, "sequence_to"); err != nil {
					return err
				}
			}
		} else {
			eventIDs, err = requiredPayloadStringArray(rawPayload, "event_ids")
			if err != nil {
				return err
			}
			if _, err := requiredPayloadInt64(payload, "sequence_from"); err != nil {
				return err
			}
			if _, err := requiredPayloadInt64(payload, "sequence_to"); err != nil {
				return err
			}
		}
		if len(eventIDs) > MaxRuntimeInputEventRefsPerJob {
			return &ValidationError{Message: "runtime_input event_ids exceeds the maximum event reference count"}
		}
		if (inputKind == "agent_mail" || IsNonStartingRuntimeInputKind(inputKind)) && (len(eventIDs) != 0 || payload["sequence_from"] != "0" || payload["sequence_to"] != "0") {
			return &ValidationError{Message: inputKind + " must be a bare runtime-input poke"}
		}
		return requireCanonicalKeys(request, FormatSessionPartitionKey(request.WorkspaceID, sessionID), FormatRuntimeInputDedupeKey(request.WorkspaceID, sessionID, runtimeInputID))
	case KindRuntimeConfigUpdate:
		if err := validatePayloadKeys(rawPayload, "workspace_id", "session_id", "config_generation"); err != nil {
			return err
		}
		sessionID, err := requiredPayloadToken(payload, "session_id")
		if err != nil {
			return err
		}
		configGeneration, err := requiredPayloadInt64(payload, "config_generation")
		if err != nil || configGeneration <= 0 {
			return &ValidationError{Message: "payload_json missing config_generation"}
		}
		return requireCanonicalKeys(request, FormatSessionPartitionKey(request.WorkspaceID, sessionID), FormatRuntimeConfigUpdateDedupeKey(request.WorkspaceID, sessionID, strconv.FormatInt(configGeneration, 10)))
	case KindCleanupSession:
		if err := validatePayloadKeys(rawPayload, "workspace_id", "session_id", "cleanup_job_id"); err != nil {
			return err
		}
		sessionID, cleanupJobID, err := requiredPayloadTokens(payload, "session_id", "cleanup_job_id")
		if err != nil {
			return err
		}
		return requireCanonicalKeys(request, FormatSessionPartitionKey(request.WorkspaceID, sessionID), FormatCleanupSessionDedupeKey(request.WorkspaceID, sessionID, cleanupJobID))
	case KindSessionDeleteCleanup:
		if err := validatePayloadKeys(rawPayload, "workspace_id", "session_id", "delete_cleanup_id"); err != nil {
			return err
		}
		sessionID, deleteCleanupID, err := requiredPayloadTokens(payload, "session_id", "delete_cleanup_id")
		if err != nil {
			return err
		}
		return requireCanonicalKeys(request, FormatSessionPartitionKey(request.WorkspaceID, sessionID), FormatSessionDeleteCleanupDedupeKey(request.WorkspaceID, sessionID, deleteCleanupID))
	default:
		return &ValidationError{Message: "unknown queue job kind: " + request.Kind}
	}
}

func requireCanonicalKeys(request EnqueueRequest, wantPartitionKey string, wantDedupeKey string) error {
	if request.PartitionKey != wantPartitionKey {
		return &ValidationError{Message: fmt.Sprintf("%s partition_key must be %q", request.Kind, wantPartitionKey)}
	}
	if request.DedupeKey != wantDedupeKey {
		return &ValidationError{Message: fmt.Sprintf("%s dedupe_key must be %q", request.Kind, wantDedupeKey)}
	}
	return nil
}

func decodePayloadObject(payloadJSON json.RawMessage) (map[string]json.RawMessage, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(payloadJSON, &raw); err != nil {
		return nil, &ValidationError{Message: "payload_json must be a JSON object"}
	}
	if raw == nil {
		return nil, &ValidationError{Message: "payload_json must be a JSON object"}
	}
	return raw, nil
}

func payloadTokens(raw map[string]json.RawMessage) map[string]string {
	tokens := make(map[string]string, len(raw))
	for key, value := range raw {
		token, ok := payloadToken(value)
		if ok {
			tokens[key] = token
		}
	}
	return tokens
}

func validatePayloadKeys(raw map[string]json.RawMessage, allowed ...string) error {
	allowedSet := map[string]bool{}
	for _, key := range allowed {
		allowedSet[key] = true
	}
	for key := range raw {
		if !allowedSet[key] {
			return &ValidationError{Message: "payload_json contains unsupported field " + key}
		}
	}
	return nil
}

func payloadToken(raw json.RawMessage) (string, bool) {
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, text != ""
	}
	var number json.Number
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&number); err == nil {
		token := number.String()
		return token, token != ""
	}
	return "", false
}

func requiredPayloadTokens(payload map[string]string, first string, second string) (string, string, error) {
	firstValue, err := requiredPayloadToken(payload, first)
	if err != nil {
		return "", "", err
	}
	secondValue, err := requiredPayloadToken(payload, second)
	if err != nil {
		return "", "", err
	}
	return firstValue, secondValue, nil
}

func requiredPayloadToken(payload map[string]string, key string) (string, error) {
	value, ok := payload[key]
	if !ok || value == "" {
		return "", &ValidationError{Message: "payload_json missing " + key}
	}
	return value, nil
}

func requiredPayloadInt64(payload map[string]string, key string) (int64, error) {
	value, ok := payload[key]
	if !ok || value == "" {
		return 0, &ValidationError{Message: "payload_json missing " + key}
	}
	return parsePayloadInt64(value, key)
}

func parsePayloadInt64(value string, key string) (int64, error) {
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, &ValidationError{Message: "payload_json field " + key + " must be an integer"}
	}
	return parsed, nil
}

func requiredPayloadStringArray(raw map[string]json.RawMessage, key string) ([]string, error) {
	return payloadStringArray(raw, key, false)
}

func payloadStringArray(raw map[string]json.RawMessage, key string, allowEmpty bool) ([]string, error) {
	value, ok := raw[key]
	if !ok {
		return nil, &ValidationError{Message: "payload_json missing " + key}
	}
	var values []string
	if err := json.Unmarshal(value, &values); err != nil {
		return nil, &ValidationError{Message: "payload_json field " + key + " must be a string array"}
	}
	if len(values) == 0 && !allowEmpty {
		return nil, &ValidationError{Message: "payload_json field " + key + " must not be empty"}
	}
	for _, item := range values {
		if item == "" {
			return nil, &ValidationError{Message: "payload_json field " + key + " must not contain empty values"}
		}
	}
	return values, nil
}

var knownKinds = []string{
	KindRuntimeInput, KindRuntimeRecovery, KindRuntimeConfigUpdate, KindCleanupSession, KindSessionDeleteCleanup,
}

func isKnownKind(kind string) bool {
	return slices.Contains(knownKinds, kind)
}

func isRuntimeInputKind(inputKind string) bool {
	switch inputKind {
	case "messages", "interrupt_control", "tool_confirmation", "task_notification", "agent_mail", "approval_review", "rejection",
		RuntimeInputKindMachineMessage, RuntimeInputKindDriveSync:
		return true
	default:
		return false
	}
}

const (
	RuntimeInputKindMachineMessage = "machine_message"
	RuntimeInputKindDriveSync      = "drive_sync"
)

func IsNonStartingRuntimeInputKind(inputKind string) bool {
	return slices.Contains(NonStartingRuntimeInputKinds(), inputKind)
}

func NonStartingRuntimeInputKinds() []string {
	return []string{RuntimeInputKindMachineMessage, RuntimeInputKindDriveSync}
}

func IsValidationError(err error) bool {
	var validation *ValidationError
	return errors.As(err, &validation)
}
