package httpapi

import (
	"net/http"
	"net/url"
	"slices"
)

func included(r *http.Request, extra string) (bool, error) {
	values := r.URL.Query()["include"]
	switch {
	case len(values) == 0:
		return false, nil
	case len(values) == 1 && values[0] == extra:
		return true, nil
	}
	return false, &ValidationError{Message: "include must be " + extra}
}

func RefuseUndeclaredQuery(r *http.Request, declared []string) error {
	if r.URL.RawQuery == "" {
		return nil
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return &ValidationError{Message: "invalid query string"}
	}
	for key := range values {
		if !slices.Contains(declared, key) {
			return &ValidationError{Message: "unknown query parameter " + key}
		}
	}
	return nil
}

func singleQueryValues(r *http.Request, repeatable ...string) (url.Values, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, &ValidationError{Message: "invalid query string"}
	}
	for key, given := range values {
		if len(given) != 1 && !slices.Contains(repeatable, key) {
			return nil, &ValidationError{Message: "duplicate query parameter " + key}
		}
		if given[0] == "" && key != "page" {
			return nil, &ValidationError{Message: "empty query parameter " + key}
		}
	}
	return values, nil
}
