package session

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/gitidentity"
)

const (
	maxMetadataPairs      = 16
	maxMetadataKeyRunes   = 64
	maxMetadataValueRunes = 512
	maxGitBranchNameBytes = 255
)

var (
	fullHexSHA                    = regexp.MustCompile(`\A[0-9a-fA-F]{40}\z`)
	gitHubRepositorySegmentRegexp = regexp.MustCompile(`\A[A-Za-z0-9][A-Za-z0-9._-]*\z`)
)

func validateMetadata(metadata map[string]string) error {
	if len(metadata) > maxMetadataPairs {
		return &ValidationError{Message: "metadata has too many entries"}
	}
	for key, value := range metadata {
		if key == "" || len([]rune(key)) > maxMetadataKeyRunes {
			return &ValidationError{Message: "metadata key is invalid"}
		}
		if len([]rune(value)) > maxMetadataValueRunes {
			return &ValidationError{Message: "metadata value is invalid"}
		}
	}
	return nil
}

func validateMetadataPatch(current map[string]string, patch map[string]*string) error {
	next := map[string]string{}
	for key, value := range current {
		next[key] = value
	}
	for key, value := range patch {
		if value == nil {
			delete(next, key)
			continue
		}
		next[key] = *value
	}
	return validateMetadata(next)
}

func validateGitHubRepositoryURL(raw string) (string, string, error) {
	if raw == "" || !utf8.ValidString(raw) {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	for _, r := range raw {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
		}
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	if parsed.Scheme != "https" || parsed.Host != "github.com" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	parts := strings.Split(strings.Trim(parsed.EscapedPath(), "/"), "/")
	if len(parts) != 2 {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	owner, err := url.PathUnescape(parts[0])
	if err != nil || owner == "" || strings.Contains(owner, ".") && (owner == "." || owner == "..") {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	repo, err := url.PathUnescape(parts[1])
	if err != nil || repo == "" {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	repo = strings.TrimSuffix(repo, ".git")
	if repo == "" || !safeGitHubPathComponent(owner) || !safeGitHubPathComponent(repo) {
		return "", "", &ValidationError{Message: "invalid GitHub repository URL"}
	}
	return "https://github.com/" + owner + "/" + repo, repo, nil
}

func safeGitHubPathComponent(value string) bool {
	if !gitHubRepositorySegmentRegexp.MatchString(value) || strings.Contains(value, "/") {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || unicode.IsSpace(r) || strings.ContainsRune("?#&=:@\\", r) {
			return false
		}
	}
	return true
}

// validateGitIdentity preserves absence and copies an admitted repository identity.
// Admission and durable snapshot validation share the gitidentity contract.
func validateGitIdentity(identity *GitIdentity) (*GitIdentity, error) {
	if identity == nil {
		return nil, nil
	}
	if err := gitidentity.Validate(identity.Name, identity.Email); err != nil {
		field := "email"
		if errors.Is(err, gitidentity.ErrInvalidName) {
			field = "name"
		}
		return nil, &ValidationError{Message: "git_identity." + field + " is invalid"}
	}
	return &GitIdentity{Name: identity.Name, Email: identity.Email}, nil
}

func validateCheckout(checkout *GitHubCheckout) (*GitHubCheckout, error) {
	if checkout == nil {
		return nil, nil
	}
	switch checkout.Type {
	case "branch":
		if checkout.SHA != "" || !safeGitBranchName(checkout.Name) {
			return nil, &ValidationError{Message: "checkout is invalid"}
		}
		return &GitHubCheckout{Type: "branch", Name: checkout.Name}, nil
	case "commit":
		if checkout.Name != "" || !fullHexSHA.MatchString(checkout.SHA) {
			return nil, &ValidationError{Message: "checkout is invalid"}
		}
		return &GitHubCheckout{Type: "commit", SHA: strings.ToLower(checkout.SHA)}, nil
	default:
		return nil, &ValidationError{Message: "checkout is invalid"}
	}
}

func safeGitBranchName(name string) bool {
	if name == "" || len(name) > maxGitBranchNameBytes || !utf8.ValidString(name) {
		return false
	}
	if name == "@" || name == "HEAD" || strings.HasPrefix(name, "-") || strings.HasPrefix(name, "refs/") {
		return false
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") || strings.Contains(name, "//") {
		return false
	}
	if strings.Contains(name, "..") || strings.Contains(name, "@{") || strings.HasSuffix(name, ".") {
		return false
	}
	if strings.ContainsAny(name, " ~^:?*[\\") {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || unicode.IsSpace(r) {
			return false
		}
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return false
		}
	}
	return true
}
