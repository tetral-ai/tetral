package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"
)

const JSONBodyLimit = 1 << 20

func ReadJSONBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, JSONBodyLimit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &RequestTooLargeError{Message: "request body exceeds the 1 MiB limit"}
		}
		return nil, &ValidationError{Message: "request body could not be read"}
	}
	if err := rejectUnstorableJSONText(body); err != nil {
		return nil, err
	}
	return body, nil
}

func rejectUnstorableJSONText(body []byte) error {
	if !bytes.Contains(body, []byte(`\u0000`)) {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	for {
		token, err := decoder.Token()
		if err != nil {
			return nil
		}
		if text, ok := token.(string); ok && strings.IndexByte(text, 0) >= 0 {
			return &ValidationError{Message: "request body must not contain U+0000"}
		}
	}
}

func rejectUnstorableRequestTarget(r *http.Request) error {
	if !storableText(r.URL.Path) {
		return &ValidationError{Message: "request path must be valid UTF-8 without U+0000"}
	}
	values, _ := url.ParseQuery(r.URL.RawQuery)
	for _, key := range slices.Sorted(maps.Keys(values)) {
		if !storableText(key) {
			return &ValidationError{Message: "query parameter names must be valid UTF-8 without U+0000"}
		}
		for _, value := range values[key] {
			if !storableText(value) {
				return &ValidationError{Message: "query parameter " + key + " must be valid UTF-8 without U+0000"}
			}
		}
	}
	return nil
}

func storableText(text string) bool {
	return utf8.ValidString(text) && strings.IndexByte(text, 0) < 0
}
