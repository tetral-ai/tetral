package session

import "maps"

const (
	maxMetadataPairs      = 16
	maxMetadataKeyRunes   = 64
	maxMetadataValueRunes = 512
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
	return validateMetadata(patchedMetadata(current, patch))
}

func patchedMetadata(current map[string]string, patch map[string]*string) map[string]string {
	next := maps.Clone(current)
	if next == nil {
		next = map[string]string{}
	}
	for key, value := range patch {
		if value == nil {
			delete(next, key)
			continue
		}
		next[key] = *value
	}
	return next
}
