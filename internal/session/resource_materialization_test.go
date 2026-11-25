package session

import (
	"context"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLGitHubRepositoryGitIdentitySurvivesPersistenceSnapshotAndRotation(t *testing.T) {
	env := newSessionPostgreSQLProofEnv(t)
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	service := env.newService(now)
	service.sessionIDStrategy = fixedSessionIDs("sesn_github_identity")
	service.threadIDStrategy = fixedSessionIDs("thread_github_identity")
	service.resourceIDStrategy = fixedSessionIDs("sesrsc_github_identity", "sesrsc_identity_file")
	service.fileIDStrategy = fixedSessionIDs("file_identity_session")
	const authorizationToken = "github_resource_token_identity_proof"
	if _, err := service.Create(context.Background(), workspace.DefaultID, CreateRequest{
		Agent: AgentReference{ID: "agent_test"}, EnvironmentID: "env_test",
		Resources: []ResourceRequest{{
			Type:               string(ResourceTypeGitHubRepository),
			GitHubURL:          "https://github.com/tetral-ai/tetral",
			AuthorizationToken: authorizationToken,
			GitIdentity:        &GitIdentity{Name: "Example Automation", Email: "example-automation@users.noreply.github.com"},
		}},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	var storedName, storedEmail string
	if err := env.admin.QueryRow(`SELECT git_identity_name, git_identity_email
		FROM session_github_repository_resources
		WHERE workspace_id = $1 AND session_id = 'sesn_github_identity' AND resource_id = 'sesrsc_github_identity'`,
		string(workspace.DefaultID)).Scan(&storedName, &storedEmail); err != nil {
		t.Fatalf("read stored git identity: %v", err)
	}
	if storedName != "Example Automation" || storedEmail != "example-automation@users.noreply.github.com" {
		t.Fatalf("stored git identity = %q/%q; want declared identity", storedName, storedEmail)
	}

	readback, err := service.GetResource(context.Background(), workspace.DefaultID, "sesn_github_identity", "sesrsc_github_identity")
	if err != nil {
		t.Fatalf("GetResource: %v", err)
	}
	if readback.GitIdentity == nil || readback.GitIdentity.Name != "Example Automation" ||
		readback.GitIdentity.Email != "example-automation@users.noreply.github.com" {
		t.Fatalf("readback git_identity = %+v; want declared identity", readback.GitIdentity)
	}

	// Token rotation preserves the declared identity.
	if _, err := service.UpdateResource(context.Background(), workspace.DefaultID,
		"sesn_github_identity", "sesrsc_github_identity", "github_resource_token_rotated"); err != nil {
		t.Fatalf("UpdateResource: %v", err)
	}
	if err := env.admin.QueryRow(`SELECT git_identity_name, git_identity_email
		FROM session_github_repository_resources
		WHERE workspace_id = $1 AND session_id = 'sesn_github_identity' AND resource_id = 'sesrsc_github_identity'`,
		string(workspace.DefaultID)).Scan(&storedName, &storedEmail); err != nil {
		t.Fatalf("read git identity after rotation: %v", err)
	}
	if storedName != "Example Automation" || storedEmail != "example-automation@users.noreply.github.com" {
		t.Fatalf("git identity after rotation = %q/%q; want preserved declared identity", storedName, storedEmail)
	}
}
