package session

import (
	"fmt"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Status string

const (
	StatusIdle         Status = "idle"
	StatusRunning      Status = "running"
	StatusTerminated   Status = "terminated"
	StatusRescheduling Status = "rescheduling"
)

type ThreadRole string

const (
	ThreadRoleMain             ThreadRole = "main"
	ThreadRoleSubagent         ThreadRole = "subagent"
	ThreadRoleApprovalReviewer ThreadRole = "approval_reviewer"
)

type ThreadVisibility string

const (
	ThreadVisibilityPublic   ThreadVisibility = "public"
	ThreadVisibilityInternal ThreadVisibility = "internal"
)

type ThreadStatus string

const (
	ThreadStatusRunning          ThreadStatus = "running"
	ThreadStatusIdle             ThreadStatus = "idle"
	ThreadStatusRequiresAction   ThreadStatus = "requires_action"
	ThreadStatusClosedForRuntime ThreadStatus = "closed_for_runtime"
	ThreadStatusRescheduling     ThreadStatus = "rescheduling"
	ThreadStatusTerminated       ThreadStatus = "terminated"
	ThreadStatusFailed           ThreadStatus = "failed"
)

type LifecycleState string

const (
	LifecycleStateAdmitted  LifecycleState = "admitted"
	LifecycleStateActive    LifecycleState = "active"
	LifecycleStateArchiving LifecycleState = "archiving"
	LifecycleStateArchived  LifecycleState = "archived"
	LifecycleStateDeleted   LifecycleState = "deleted"
)

type ResourceType string

const (
	ResourceTypeGitHubRepository ResourceType = "github_repository"
)

type ApprovalMode string

const (
	ApprovalModeFullAccess     ApprovalMode = "full_access"
	ApprovalModeAskForApproval ApprovalMode = "ask_for_approval"
	ApprovalModeApproveForMe   ApprovalMode = "approve_for_me"
)

type Session struct {
	ID                 string
	Type               string
	WorkspaceID        workspace.ID
	Title              *string
	Metadata           map[string]string
	Status             Status
	LifecycleState     LifecycleState
	ConfigGeneration   int64
	ApprovalMode       ApprovalMode
	RuntimeAgentConfig *RuntimeAgentConfig
	ArchivedAt         *time.Time
	AgentID            string
	AgentVersionID     string
	AgentVersion       int
	VaultIDs           []string
	Usage              Usage
	RunningSince       *time.Time
	ActiveSecondsTotal float64
	TerminatedAt       *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
	Resources          []*Resource
	Computers          []computer.Object
	Drives             []DriveBinding
}

type DriveBinding struct {
	DriveID string `json:"drive_id"`
	Access  string `json:"access"`
}

func normalizeApprovalMode(mode ApprovalMode) (ApprovalMode, error) {
	if mode == "" {
		return ApprovalModeAskForApproval, nil
	}
	if err := validateSessionApprovalMode(mode); err != nil {
		return "", err
	}
	return mode, nil
}

func validateSessionApprovalMode(mode ApprovalMode) error {
	switch mode {
	case ApprovalModeFullAccess, ApprovalModeAskForApproval, ApprovalModeApproveForMe:
		return nil
	default:
		return &ValidationError{Message: "approval_mode must be one of full_access, ask_for_approval, approve_for_me"}
	}
}

type Thread struct {
	ID              string
	WorkspaceID     workspace.ID
	SessionID       string
	ParentThreadID  *string
	Role            ThreadRole
	Visibility      ThreadVisibility
	Status          ThreadStatus
	AgentType       string
	Title           *string
	TaskName        *string
	IsTrunk         bool
	StorageSequence int64
	CreatedAt       time.Time
	LastActiveAt    time.Time
	ClosedAt        *time.Time
	ArchivedAt      *time.Time
	UpdatedAt       time.Time
	Usage           Usage
}

type Resource struct {
	ID              string
	SessionID       string
	WorkspaceID     workspace.ID
	StorageSequence int64
	Type            ResourceType
	CreatedAt       time.Time
	UpdatedAt       time.Time
	DetachedAt      *time.Time

	GitHubRepository *GitHubRepositoryResource
}

type GitHubRepositoryResource struct {
	URL                         string
	MountPath                   string
	RequestedMountPath          *string
	ComputerID                  string
	CheckoutType                string
	CheckoutRef                 string
	GitIdentity                 *GitIdentity
	AuthorizationTokenEncrypted []byte `json:"-"`
}

type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

type ValidationError struct {
	Message string
	Detail  string
}

func (e *ValidationError) Error() string { return e.Message }

type ConflictError struct {
	Message        string
	InvalidRequest bool
}

func (e *ConflictError) Error() string { return e.Message }

type PermissionError struct {
	Message string
}

func (e *PermissionError) Error() string { return e.Message }

func validateStatus(status Status) error {
	switch status {
	case StatusIdle, StatusRunning, StatusTerminated, StatusRescheduling:
		return nil
	default:
		return &ValidationError{Message: fmt.Sprintf("invalid session status %q", status)}
	}
}

func validateThreadRole(role ThreadRole) error {
	switch role {
	case ThreadRoleMain, ThreadRoleSubagent, ThreadRoleApprovalReviewer:
		return nil
	default:
		return &ValidationError{Message: fmt.Sprintf("invalid session thread role %q", role)}
	}
}

func validateThreadVisibility(visibility ThreadVisibility) error {
	switch visibility {
	case ThreadVisibilityPublic, ThreadVisibilityInternal:
		return nil
	default:
		return &ValidationError{Message: fmt.Sprintf("invalid session thread visibility %q", visibility)}
	}
}

func validateThreadStatus(status ThreadStatus) error {
	switch status {
	case ThreadStatusRunning, ThreadStatusIdle, ThreadStatusRequiresAction, ThreadStatusClosedForRuntime, ThreadStatusRescheduling, ThreadStatusTerminated, ThreadStatusFailed:
		return nil
	default:
		return &ValidationError{Message: fmt.Sprintf("invalid session thread status %q", status)}
	}
}

func publicThreadStatus(status ThreadStatus) (Status, error) {
	if err := validateThreadStatus(status); err != nil {
		return "", err
	}
	switch status {
	case ThreadStatusRunning:
		return StatusRunning, nil
	case ThreadStatusRescheduling:
		return StatusRescheduling, nil
	case ThreadStatusTerminated, ThreadStatusFailed:
		return StatusTerminated, nil
	default:
		return StatusIdle, nil
	}
}

func validateLifecycleState(state LifecycleState) error {
	switch state {
	case LifecycleStateAdmitted, LifecycleStateActive, LifecycleStateArchiving, LifecycleStateArchived, LifecycleStateDeleted:
		return nil
	default:
		return &ValidationError{Message: fmt.Sprintf("invalid session lifecycle state %q", state)}
	}
}
