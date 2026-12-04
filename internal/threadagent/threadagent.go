package threadagent

import (
	"bytes"
	"encoding/json"
	"errors"
)

const (
	TypeAgent  = "agent"
	TypeInline = "inline"
)

var ErrInvalid = errors.New("stored thread agent is invalid")

type Stored struct {
	Type        string
	ID          string
	Version     int
	Name        string
	Description *string
	System      *string
}

type storedAgent struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version int    `json:"version"`
	Name    string `json:"name"`
}

type storedInline struct {
	Type        string  `json:"type"`
	Name        string  `json:"name"`
	Description *string `json:"description"`
	System      *string `json:"system"`
}

func Agent(id string, version int, name string) Stored {
	return Stored{Type: TypeAgent, ID: id, Version: version, Name: name}
}

func Inline(name string, description, system *string) Stored {
	return Stored{Type: TypeInline, Name: name, Description: description, System: system}
}

func (s Stored) IsVersion(id string, version int) bool {
	return s.Type == TypeAgent && s.ID == id && s.Version == version
}

func (s Stored) JSON() (string, error) {
	var value any
	switch s.Type {
	case TypeAgent:
		if s.ID == "" || s.Version <= 0 || s.Name == "" {
			return "", ErrInvalid
		}
		value = storedAgent{Type: TypeAgent, ID: s.ID, Version: s.Version, Name: s.Name}
	case TypeInline:
		if s.Name == "" {
			return "", ErrInvalid
		}
		value = storedInline{Type: TypeInline, Name: s.Name, Description: s.Description, System: s.System}
	default:
		return "", ErrInvalid
	}
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	return string(bytes.TrimSuffix(text.Bytes(), []byte("\n"))), nil
}

func Parse(text string) (Stored, error) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(text), &head); err != nil {
		return Stored{}, ErrInvalid
	}
	switch head.Type {
	case TypeAgent:
		var value storedAgent
		if err := strict(text, &value); err != nil || value.ID == "" || value.Version <= 0 || value.Name == "" {
			return Stored{}, ErrInvalid
		}
		return Agent(value.ID, value.Version, value.Name), nil
	case TypeInline:
		var value storedInline
		if err := strict(text, &value); err != nil || value.Name == "" {
			return Stored{}, ErrInvalid
		}
		return Inline(value.Name, value.Description, value.System), nil
	default:
		return Stored{}, ErrInvalid
	}
}

func strict(text string, value any) error {
	decoder := json.NewDecoder(bytes.NewReader([]byte(text)))
	decoder.DisallowUnknownFields()
	return decoder.Decode(value)
}
