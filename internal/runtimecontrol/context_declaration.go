package runtimecontrol

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const RuntimeProviderMetadataMaxBytes = 16 * 1024

const RuntimeToolOutputJSONMaxBytes = 512 * 1024

const RuntimeToolInputJSONMaxBytes = 4 * 1024 * 1024

const RuntimeContextTextJSONMaxBytes = 16 * 1024 * 1024

const RuntimeContextIdentifierMaxBytes = 128

var runtimeSensitiveTextPatterns = []*regexp.Regexp{
	regexp.MustCompile(`\b[A-Z0-9_]*(?:TOKEN|CREDENTIAL|SECRET)[A-Z0-9_]*CANARY\b`),
	regexp.MustCompile(`(?i)\b(?:sk|dummy)[-_][A-Za-z0-9._-]+\b`),
	regexp.MustCompile(`(?i)\b(?:postgres|postgresql|mysql|redis)://[^\s"'<>]+`),
	regexp.MustCompile(`(?i)\bselect\s+.+?\s+from\s+\S+`),
	regexp.MustCompile(`(?i)\bauthorization\s*:\s*bearer\s+[^\s"'<>]+`),
	regexp.MustCompile(`(?i)\b(?:x-api-key|api-key|cookie|set-cookie)\s*:\s*[^\n\r]+`),
	regexp.MustCompile(`(?i)\bsystem prompt raw backend payload marker\b`),
	regexp.MustCompile(`(?i)\braw backend payload marker\b`),
	regexp.MustCompile(`(?i)\braw provider payload marker\b`),
	regexp.MustCompile(`(?i)\braw-secret-body\b`),
	regexp.MustCompile(`/tmp/[^\s"'<>]+`),
	regexp.MustCompile(`(?i)\bhttps?://[^\s"'<>]+`),
	regexp.MustCompile(`(?i)\bprompt text\b`),
	regexp.MustCompile(`(?i)\btool input\b`),
	regexp.MustCompile(`(?i)\btool output\b`),
	regexp.MustCompile(`(?i)\bstack trace\b`),
	regexp.MustCompile(`(?i)\bcause value\b`),
}

func DecodeStoredRuntimeContextParts(raw string) ([]json.RawMessage, error) {
	stored, err := DecodeRuntimeDeclarationObject(raw)
	if err != nil || RequireRuntimeObjectFields(stored, []string{"parts"}, []string{"parts"}) != nil {
		return nil, status.Error(codes.FailedPrecondition, "durable context entry is malformed")
	}
	values, ok := stored["parts"].([]any)
	var raws struct {
		Parts []json.RawMessage `json:"parts"`
	}
	if !ok || json.Unmarshal([]byte(raw), &raws) != nil || len(raws.Parts) != len(values) {
		return nil, status.Error(codes.FailedPrecondition, "durable context entry is malformed")
	}
	for _, value := range values {
		part, ok := value.(map[string]any)
		if !ok || ValidateStoredRuntimeContextPart(part) != nil {
			return nil, status.Error(codes.FailedPrecondition, "durable context part is malformed")
		}
	}
	return raws.Parts, nil
}

func ValidateStoredRuntimeContextPart(part map[string]any) error {
	kind, _ := part["type"].(string)
	switch kind {
	case "text":
		if RequireRuntimeObjectFields(part, []string{"type", "text"}, []string{"type", "text"}) != nil {
			return fmt.Errorf("invalid text")
		}
		text, ok := part["text"].(string)
		if !ok || RuntimeJSONBytes(text) > RuntimeContextTextJSONMaxBytes {
			return fmt.Errorf("invalid text")
		}
	case "reasoning":
		if RequireRuntimeObjectFields(part, []string{"type", "text"}, []string{"type", "text", "providerMetadata"}) != nil {
			return fmt.Errorf("invalid reasoning")
		}
		text, ok := part["text"].(string)
		if !ok || RuntimeJSONBytes(text) > RuntimeContextTextJSONMaxBytes {
			return fmt.Errorf("invalid reasoning")
		}
		if metadata, ok := part["providerMetadata"]; ok {
			if _, ok := metadata.(map[string]any); !ok || RuntimeJSONBytes(metadata) > RuntimeProviderMetadataMaxBytes {
				return fmt.Errorf("invalid reasoning metadata")
			}
		}
	case "tool_call":
		if RequireRuntimeObjectFields(part,
			[]string{"type", "modelToolCallId", "toolName", "canonicalInput"},
			[]string{"type", "modelToolCallId", "toolName", "canonicalInput"},
		) != nil || !RuntimeAlreadyCanonicalIdentifier(part["modelToolCallId"]) || !RuntimeAlreadyCanonicalIdentifier(part["toolName"]) ||
			!runtimeJSONValue(part["canonicalInput"]) || RuntimeJSONBytes(part["canonicalInput"]) > RuntimeToolInputJSONMaxBytes {
			return fmt.Errorf("invalid tool call")
		}
	case "media":
		if RequireRuntimeObjectFields(part, []string{"type", "attachmentRef", "mimeType"}, []string{"type", "attachmentRef", "mimeType"}) != nil ||
			!RuntimeAlreadyCanonicalIdentifier(part["attachmentRef"]) || !RuntimeAlreadyCanonicalIdentifier(part["mimeType"]) {
			return fmt.Errorf("invalid media")
		}
	case "tool_result":
		if validateStoredToolResultPart(part) != nil {
			return fmt.Errorf("invalid tool result")
		}
	default:
		return fmt.Errorf("invalid context part kind")
	}
	return nil
}

func DecodeRuntimeDeclarationObject(raw string) (map[string]any, error) {
	value, err := DecodeRuntimeDeclarationValue(raw)
	if err != nil {
		return nil, err
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid object")
	}
	return object, nil
}

func DecodeRuntimeDeclarationValue(raw string) (any, error) {
	if !validRuntimeJSONUnicodeEscapes(raw) {
		return nil, fmt.Errorf("invalid JSON Unicode escape")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("invalid JSON")
	}
	if err := decoder.Decode(new(any)); err != io.EOF || !runtimeJSONValue(value) {
		return nil, fmt.Errorf("trailing or invalid JSON")
	}
	return value, nil
}

func validRuntimeJSONUnicodeEscapes(raw string) bool {
	inString := false
	for index := 0; index < len(raw); index++ {
		switch raw[index] {
		case '"':
			inString = !inString
		case '\\':
			if !inString || index+1 >= len(raw) {
				continue
			}
			if raw[index+1] != 'u' {
				index++
				continue
			}
			code, ok := runtimeJSONUnicodeEscape(raw, index)
			if !ok {
				return false
			}
			if code >= 0xd800 && code <= 0xdbff {
				low, ok := runtimeJSONUnicodeEscape(raw, index+6)
				if !ok || low < 0xdc00 || low > 0xdfff {
					return false
				}
				index += 11
				continue
			}
			if code >= 0xdc00 && code <= 0xdfff {
				return false
			}
			index += 5
		}
	}
	return true
}

func runtimeJSONUnicodeEscape(raw string, slash int) (uint16, bool) {
	if slash < 0 || slash+6 > len(raw) || raw[slash] != '\\' || raw[slash+1] != 'u' {
		return 0, false
	}
	var value uint16
	for _, digit := range []byte(raw[slash+2 : slash+6]) {
		value <<= 4
		switch {
		case digit >= '0' && digit <= '9':
			value += uint16(digit - '0')
		case digit >= 'a' && digit <= 'f':
			value += uint16(digit-'a') + 10
		case digit >= 'A' && digit <= 'F':
			value += uint16(digit-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

func RequireRuntimeObjectFields(value map[string]any, required, allowed []string) error {
	allowedSet := make(map[string]struct{}, len(allowed))
	for _, field := range allowed {
		allowedSet[field] = struct{}{}
	}
	for field := range value {
		if _, ok := allowedSet[field]; !ok {
			return fmt.Errorf("unknown field")
		}
	}
	for _, field := range required {
		if _, ok := value[field]; !ok {
			return fmt.Errorf("missing field")
		}
	}
	return nil
}

func runtimeJSONValue(value any) bool {
	switch typed := value.(type) {
	case nil, bool, string:
		return true
	case json.Number:
		number, err := typed.Float64()
		return err == nil && !math.IsInf(number, 0) && !math.IsNaN(number)
	case float64:
		return !math.IsInf(typed, 0) && !math.IsNaN(typed)
	case []any:
		for _, member := range typed {
			if !runtimeJSONValue(member) {
				return false
			}
		}
		return true
	case map[string]any:
		for _, member := range typed {
			if !runtimeJSONValue(member) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func RuntimeAlreadyCanonicalIdentifier(value any) bool {
	text, ok := value.(string)
	return ok && text != "" && utf8.ValidString(text) && len([]byte(text)) <= RuntimeContextIdentifierMaxBytes
}

func runtimeAlreadyCanonicalText(value any) bool {
	text, ok := value.(string)
	if !ok {
		return false
	}
	for _, pattern := range runtimeSensitiveTextPatterns {
		if pattern.MatchString(text) {
			return false
		}
	}
	return true
}

func RuntimeJSONBytes(value any) int {
	encoded, err := StoredJSON(value)
	if err != nil {
		return math.MaxInt
	}
	return len(encoded)
}
