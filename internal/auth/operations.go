package auth

import "slices"

type Operation string

const (
	WorkspaceFullAccess                            = "workspace_full_access"
	PolicyVersion                        int64     = 1
	OperationAgentVersionsList           Operation = "agent_versions.list"
	OperationAgentsArchive               Operation = "agents.archive"
	OperationAgentsCreate                Operation = "agents.create"
	OperationAgentsList                  Operation = "agents.list"
	OperationAgentsRead                  Operation = "agents.read"
	OperationAgentsUpdate                Operation = "agents.update"
	OperationAPIKeysCreate               Operation = "api_keys.create"
	OperationAPIKeysDelete               Operation = "api_keys.delete"
	OperationAPIKeysList                 Operation = "api_keys.list" //nolint:gosec
	OperationCredentialsArchive          Operation = "credentials.archive"
	OperationCredentialsCreate           Operation = "credentials.create"
	OperationCredentialsDelete           Operation = "credentials.delete"
	OperationCredentialsList             Operation = "credentials.list"
	OperationCredentialsRead             Operation = "credentials.read"
	OperationCredentialsUpdate           Operation = "credentials.update"
	OperationCredentialsValidateMcpOauth Operation = "credentials.validate_mcp_oauth"
	OperationDriveChangesList            Operation = "drive_changes.list"
	OperationDriveChangesStream          Operation = "drive_changes.stream"
	OperationDriveFilesContentRead       Operation = "drive_files.content.read"
	OperationDriveFilesCreate            Operation = "drive_files.create"
	OperationDriveFilesDelete            Operation = "drive_files.delete"
	OperationDriveFilesList              Operation = "drive_files.list"
	OperationDriveSkillsCreate           Operation = "drive_skills.create"
	OperationDriveSkillsDelete           Operation = "drive_skills.delete"
	OperationDriveSkillsList             Operation = "drive_skills.list"
	OperationDriveSkillsRead             Operation = "drive_skills.read"
	OperationDriveVersionsContentRead    Operation = "drive_versions.content.read"
	OperationDriveVersionsList           Operation = "drive_versions.list"
	OperationDriveVersionsRead           Operation = "drive_versions.read"
	OperationDriveVersionsRedact         Operation = "drive_versions.redact"
	OperationDrivesCreate                Operation = "drives.create"
	OperationDrivesDelete                Operation = "drives.delete"
	OperationDrivesList                  Operation = "drives.list"
	OperationDrivesRead                  Operation = "drives.read"
	OperationDrivesRestore               Operation = "drives.restore"
	OperationDrivesUpdate                Operation = "drives.update"
	OperationDrivesUsageRead             Operation = "drives.usage.read"
	OperationInstanceCredentialsCreate   Operation = "instance_credentials.create"
	OperationInstanceCredentialsDelete   Operation = "instance_credentials.delete"
	OperationInstanceCredentialsList     Operation = "instance_credentials.list"
	OperationInstancesCreate             Operation = "instances.create"
	OperationInstancesDelete             Operation = "instances.delete"
	OperationInstancesList               Operation = "instances.list"
	OperationInstancesRead               Operation = "instances.read"
	OperationInstancesStream             Operation = "instances.stream"
	OperationInstanceRequestsClaim       Operation = "instance_requests.claim"
	OperationInstanceRequestsFail        Operation = "instance_requests.fail"
	OperationInstanceRequestsList        Operation = "instance_requests.list"
	OperationInstanceRequestsRelease     Operation = "instance_requests.release"
	OperationInstanceRequestsStream      Operation = "instance_requests.stream"
	OperationModelsList                  Operation = "models.list"
	OperationModelsRead                  Operation = "models.read"
	OperationSessionEventsCreate         Operation = "session_events.create"
	OperationSessionEventsList           Operation = "session_events.list"
	OperationSessionEventsStream         Operation = "session_events.stream"
	OperationSessionComputersCreate      Operation = "session_computers.create"
	OperationSessionComputersRead        Operation = "session_computers.read"
	OperationSessionComputersDelete      Operation = "session_computers.delete"
	OperationSessionDrivesCreate         Operation = "session_drives.create"
	OperationSessionDrivesUpdate         Operation = "session_drives.update"
	OperationSessionDrivesDelete         Operation = "session_drives.delete"
	OperationSessionThreadsArchive       Operation = "session_threads.archive"
	OperationSessionThreadsList          Operation = "session_threads.list"
	OperationSessionThreadsRead          Operation = "session_threads.read"
	OperationSessionThreadsStream        Operation = "session_threads.stream"
	OperationSessionsArchive             Operation = "sessions.archive"
	OperationSessionsCreate              Operation = "sessions.create"
	OperationSessionsDelete              Operation = "sessions.delete"
	OperationSessionsList                Operation = "sessions.list"
	OperationSessionsRead                Operation = "sessions.read"
	OperationSessionsUpdate              Operation = "sessions.update"
	OperationThreadEventsList            Operation = "thread_events.list"
	OperationVaultsArchive               Operation = "vaults.archive"
	OperationVaultsCreate                Operation = "vaults.create"
	OperationVaultsDelete                Operation = "vaults.delete"
	OperationVaultsList                  Operation = "vaults.list"
	OperationVaultsRead                  Operation = "vaults.read"
	OperationVaultsUpdate                Operation = "vaults.update"
	OperationWorkspacesCreate            Operation = "workspaces.create"
	OperationWorkspacesList              Operation = "workspaces.list"
	OperationWorkspacesUpdate            Operation = "workspaces.update"
)

const OperationClientConnect Operation = "client.connect"

var registeredOperations = []Operation{
	OperationAgentVersionsList,
	OperationAgentsArchive,
	OperationAgentsCreate,
	OperationAgentsList,
	OperationAgentsRead,
	OperationAgentsUpdate,
	OperationAPIKeysCreate,
	OperationAPIKeysDelete,
	OperationAPIKeysList,
	OperationCredentialsArchive,
	OperationCredentialsCreate,
	OperationCredentialsDelete,
	OperationCredentialsList,
	OperationCredentialsRead,
	OperationCredentialsUpdate,
	OperationCredentialsValidateMcpOauth,
	OperationDriveChangesList,
	OperationDriveChangesStream,
	OperationDriveFilesContentRead,
	OperationDriveFilesCreate,
	OperationDriveFilesDelete,
	OperationDriveFilesList,
	OperationDriveSkillsCreate,
	OperationDriveSkillsDelete,
	OperationDriveSkillsList,
	OperationDriveSkillsRead,
	OperationDriveVersionsContentRead,
	OperationDriveVersionsList,
	OperationDriveVersionsRead,
	OperationDriveVersionsRedact,
	OperationDrivesCreate,
	OperationDrivesDelete,
	OperationDrivesList,
	OperationDrivesRead,
	OperationDrivesRestore,
	OperationDrivesUpdate,
	OperationDrivesUsageRead,
	OperationInstanceCredentialsCreate,
	OperationInstanceCredentialsDelete,
	OperationInstanceCredentialsList,
	OperationInstancesCreate,
	OperationInstancesDelete,
	OperationInstancesList,
	OperationInstancesRead,
	OperationInstancesStream,
	OperationInstanceRequestsClaim,
	OperationInstanceRequestsFail,
	OperationInstanceRequestsList,
	OperationInstanceRequestsRelease,
	OperationInstanceRequestsStream,
	OperationModelsList,
	OperationModelsRead,
	OperationSessionEventsCreate,
	OperationSessionEventsList,
	OperationSessionEventsStream,
	OperationSessionComputersCreate,
	OperationSessionComputersRead,
	OperationSessionComputersDelete,
	OperationSessionDrivesCreate,
	OperationSessionDrivesUpdate,
	OperationSessionDrivesDelete,
	OperationSessionThreadsArchive,
	OperationSessionThreadsList,
	OperationSessionThreadsRead,
	OperationSessionThreadsStream,
	OperationSessionsArchive,
	OperationSessionsCreate,
	OperationSessionsDelete,
	OperationSessionsList,
	OperationSessionsRead,
	OperationSessionsUpdate,
	OperationThreadEventsList,
	OperationVaultsArchive,
	OperationVaultsCreate,
	OperationVaultsDelete,
	OperationVaultsList,
	OperationVaultsRead,
	OperationVaultsUpdate,
}

var operatorOperations = []Operation{
	OperationWorkspacesCreate,
	OperationWorkspacesList,
	OperationWorkspacesUpdate,
}

type OperationRoute struct {
	Method    string
	Pattern   string
	Operation Operation
	Query     []string
}

var operationRoutes = []OperationRoute{
	{"DELETE", "/v1/api_keys/{api_key_id}", OperationAPIKeysDelete, nil},
	{"DELETE", "/v1/drives/{drive_id}", OperationDrivesDelete, nil},
	{"DELETE", "/v1/drives/{drive_id}/files", OperationDriveFilesDelete, []string{"path", "expected_content_sha256"}},
	{"DELETE", "/v1/drives/{drive_id}/skills/{name}", OperationDriveSkillsDelete, nil},
	{"DELETE", "/v1/instances/{instance_id}", OperationInstancesDelete, nil},
	{"DELETE", "/v1/instances/{instance_id}/credentials/{credential_id}", OperationInstanceCredentialsDelete, nil},
	{"DELETE", "/v1/sessions/{session_id}", OperationSessionsDelete, nil},
	{"DELETE", "/v1/sessions/{session_id}/computers/{computer_id}", OperationSessionComputersDelete, nil},
	{"DELETE", "/v1/sessions/{session_id}/drives/{drive_id}", OperationSessionDrivesDelete, nil},
	{"DELETE", "/v1/vaults/{vault_id}", OperationVaultsDelete, nil},
	{"DELETE", "/v1/vaults/{vault_id}/credentials/{credential_id}", OperationCredentialsDelete, nil},
	{"GET", "/v1/agents", OperationAgentsList, []string{"limit", "page", "include_archived", "created_at[gte]", "created_at[lte]"}},
	{"GET", "/v1/agents/{agent_id}", OperationAgentsRead, []string{"version"}},
	{"GET", "/v1/agents/{agent_id}/versions", OperationAgentVersionsList, []string{"limit", "page"}},
	{"GET", "/v1/api_keys", OperationAPIKeysList, []string{"limit", "page"}},
	{"GET", "/v1/drives", OperationDrivesList, []string{"limit", "page"}},
	{"GET", "/v1/drives/usage", OperationDrivesUsageRead, nil},
	{"GET", "/v1/drives/{drive_id}", OperationDrivesRead, nil},
	{"GET", "/v1/drives/{drive_id}/changes", OperationDriveChangesList, []string{"after", "after_index", "session_id", "limit"}},
	{"GET", "/v1/drives/{drive_id}/changes/stream", OperationDriveChangesStream, nil},
	{"GET", "/v1/drives/{drive_id}/files", OperationDriveFilesList, []string{"limit", "page", "path_prefix"}},
	{"GET", "/v1/drives/{drive_id}/files/content", OperationDriveFilesContentRead, []string{"path"}},
	{"GET", "/v1/drives/{drive_id}/files/versions", OperationDriveVersionsList, []string{"path", "limit", "page"}},
	{"GET", "/v1/drives/{drive_id}/skills", OperationDriveSkillsList, []string{"limit", "page"}},
	{"GET", "/v1/drives/{drive_id}/skills/{name}", OperationDriveSkillsRead, nil},
	{"GET", "/v1/drives/{drive_id}/versions/{version_id}", OperationDriveVersionsRead, nil},
	{"GET", "/v1/drives/{drive_id}/versions/{version_id}/content", OperationDriveVersionsContentRead, nil},
	{"GET", "/v1/instances", OperationInstancesList, []string{"limit", "page"}},
	{"GET", "/v1/instances/stream", OperationInstancesStream, nil},
	{"GET", "/v1/instance_requests", OperationInstanceRequestsList, []string{"state", "limit", "page"}},
	{"GET", "/v1/instance_requests/stream", OperationInstanceRequestsStream, nil},
	{"GET", "/v1/instances/{instance_id}", OperationInstancesRead, nil},
	{"GET", "/v1/instances/{instance_id}/credentials", OperationInstanceCredentialsList, []string{"limit", "page"}},
	{"GET", "/v1/models", OperationModelsList, []string{"limit", "page", "include"}},
	{"GET", "/v1/models/*", OperationModelsRead, nil},
	{"GET", "/v1/sessions", OperationSessionsList, []string{"limit", "page", "include_archived", "agent_id", "agent_version", "statuses[]", "created_at[gt]", "created_at[gte]", "created_at[lt]", "created_at[lte]", "order"}},
	{"GET", "/v1/sessions/{session_id}", OperationSessionsRead, nil},
	{"GET", "/v1/sessions/{session_id}/computers/{computer_id}", OperationSessionComputersRead, nil},
	{"GET", "/v1/sessions/{session_id}/events", OperationSessionEventsList, []string{"limit", "page", "order", "types[]", "created_at[gt]", "created_at[gte]", "created_at[lt]", "created_at[lte]"}},
	{"GET", "/v1/sessions/{session_id}/events/stream", OperationSessionEventsStream, []string{"event_deltas[]"}},
	{"GET", "/v1/sessions/{session_id}/threads", OperationSessionThreadsList, []string{"limit", "page"}},
	{"GET", "/v1/sessions/{session_id}/threads/{thread_id}", OperationSessionThreadsRead, nil},
	{"GET", "/v1/sessions/{session_id}/threads/{thread_id}/events", OperationThreadEventsList, []string{"limit", "page", "order", "types[]", "created_at[gt]", "created_at[gte]", "created_at[lt]", "created_at[lte]"}},
	{"GET", "/v1/sessions/{session_id}/threads/{thread_id}/stream", OperationSessionThreadsStream, nil},
	{"GET", "/v1/vaults", OperationVaultsList, []string{"limit", "page", "include_archived"}},
	{"GET", "/v1/vaults/{vault_id}", OperationVaultsRead, nil},
	{"GET", "/v1/vaults/{vault_id}/credentials", OperationCredentialsList, []string{"limit", "page", "include_archived", "include"}},
	{"GET", "/v1/vaults/{vault_id}/credentials/{credential_id}", OperationCredentialsRead, []string{"include"}},
	{"GET", "/v1/workspaces", OperationWorkspacesList, []string{"limit", "page"}},
	{"POST", "/v1/agents", OperationAgentsCreate, nil},
	{"POST", "/v1/agents/{agent_id}", OperationAgentsUpdate, nil},
	{"POST", "/v1/agents/{agent_id}/archive", OperationAgentsArchive, nil},
	{"POST", "/v1/api_keys", OperationAPIKeysCreate, nil},
	{"POST", "/v1/drives", OperationDrivesCreate, nil},
	{"POST", "/v1/drives/{drive_id}", OperationDrivesUpdate, nil},
	{"POST", "/v1/drives/{drive_id}/files", OperationDriveFilesCreate, nil},
	{"POST", "/v1/drives/{drive_id}/restore", OperationDrivesRestore, nil},
	{"POST", "/v1/drives/{drive_id}/skills", OperationDriveSkillsCreate, nil},
	{"POST", "/v1/drives/{drive_id}/versions/{version_id}/redact", OperationDriveVersionsRedact, nil},
	{"POST", "/v1/instances", OperationInstancesCreate, nil},
	{"POST", "/v1/instances/{instance_id}/credentials", OperationInstanceCredentialsCreate, nil},
	{"POST", "/v1/instance_requests/{request_id}/claim", OperationInstanceRequestsClaim, nil},
	{"POST", "/v1/instance_requests/{request_id}/fail", OperationInstanceRequestsFail, nil},
	{"POST", "/v1/instance_requests/{request_id}/release", OperationInstanceRequestsRelease, nil},
	{"POST", "/v1/sessions", OperationSessionsCreate, nil},
	{"POST", "/v1/sessions/{session_id}", OperationSessionsUpdate, nil},
	{"POST", "/v1/sessions/{session_id}/archive", OperationSessionsArchive, nil},
	{"POST", "/v1/sessions/{session_id}/computers", OperationSessionComputersCreate, nil},
	{"POST", "/v1/sessions/{session_id}/drives", OperationSessionDrivesCreate, nil},
	{"POST", "/v1/sessions/{session_id}/drives/{drive_id}", OperationSessionDrivesUpdate, nil},
	{"POST", "/v1/sessions/{session_id}/events", OperationSessionEventsCreate, nil},
	{"POST", "/v1/sessions/{session_id}/threads/{thread_id}/archive", OperationSessionThreadsArchive, nil},
	{"POST", "/v1/vaults", OperationVaultsCreate, nil},
	{"POST", "/v1/vaults/{vault_id}", OperationVaultsUpdate, nil},
	{"POST", "/v1/vaults/{vault_id}/archive", OperationVaultsArchive, nil},
	{"POST", "/v1/vaults/{vault_id}/credentials", OperationCredentialsCreate, nil},
	{"POST", "/v1/vaults/{vault_id}/credentials/{credential_id}", OperationCredentialsUpdate, nil},
	{"POST", "/v1/vaults/{vault_id}/credentials/{credential_id}/archive", OperationCredentialsArchive, nil},
	{"POST", "/v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate", OperationCredentialsValidateMcpOauth, nil},
	{"POST", "/v1/workspaces", OperationWorkspacesCreate, nil},
	{"POST", "/v1/workspaces/{workspace_id}", OperationWorkspacesUpdate, nil},
}

func RegisteredOperations() []Operation { return slices.Clone(registeredOperations) }

func OperationRoutes() []OperationRoute { return slices.Clone(operationRoutes) }
func IsRegisteredOperation(operation Operation) bool {
	return slices.Contains(registeredOperations, operation)
}

func OperatorOperations() []Operation { return slices.Clone(operatorOperations) }

func IsOperatorOperation(operation Operation) bool {
	return slices.Contains(operatorOperations, operation)
}
func RouteFor(method, pattern string) (OperationRoute, bool) {
	for _, route := range operationRoutes {
		if route.Method == method && route.Pattern == pattern {
			return route, true
		}
	}
	return OperationRoute{}, false
}

func RoleOperations(role string) ([]Operation, error) {
	if role != WorkspaceFullAccess {
		return nil, &ValidationError{Message: "unsupported workspace role"}
	}
	return RegisteredOperations(), nil
}
