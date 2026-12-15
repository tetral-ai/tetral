package session

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/big"
	"reflect"
	"strings"
)

type RuntimeAgentConfig struct {
	Tools      []json.RawMessage `json:"tools"`
	MCPServers []json.RawMessage `json:"mcp_servers"`
}

func normalizeRuntimeAgentConfig(config RuntimeAgentConfig) RuntimeAgentConfig {
	if config.Tools == nil {
		config.Tools = []json.RawMessage{}
	} else {
		config.Tools = cloneRawMessages(config.Tools)
	}
	if config.MCPServers == nil {
		config.MCPServers = []json.RawMessage{}
	} else {
		config.MCPServers = cloneRawMessages(config.MCPServers)
	}
	return config
}

func cloneRuntimeAgentConfigPointer(config *RuntimeAgentConfig) *RuntimeAgentConfig {
	if config == nil {
		return nil
	}
	cloned := normalizeRuntimeAgentConfig(*config)
	return &cloned
}

func runtimeAgentConfigEqual(a RuntimeAgentConfig, b RuntimeAgentConfig) bool {
	left, right := normalizeRuntimeAgentConfig(a), normalizeRuntimeAgentConfig(b)
	return jsonListsEqual(left.Tools, right.Tools) && jsonListsEqual(left.MCPServers, right.MCPServers)
}

func jsonListsEqual(a, b []json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		left, leftErr := decodeJSONValue(a[index])
		right, rightErr := decodeJSONValue(b[index])
		if leftErr != nil || rightErr != nil || !reflect.DeepEqual(left, right) {
			return false
		}
	}
	return true
}

type jsonNumberValue string

func decodeJSONValue(raw json.RawMessage) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return exactJSONNumbers(value)
}

func exactJSONNumbers(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		return exactJSONNumber(string(typed))
	case map[string]any:
		for key, item := range typed {
			exact, err := exactJSONNumbers(item)
			if err != nil {
				return nil, err
			}
			typed[key] = exact
		}
	case []any:
		for index, item := range typed {
			exact, err := exactJSONNumbers(item)
			if err != nil {
				return nil, err
			}
			typed[index] = exact
		}
	}
	return value, nil
}

func exactJSONNumber(text string) (jsonNumberValue, error) {
	mantissa, exponentText, _ := strings.Cut(strings.ToLower(text), "e")
	negative := strings.HasPrefix(mantissa, "-")
	mantissa = strings.TrimPrefix(mantissa, "-")
	integer, fraction, _ := strings.Cut(mantissa, ".")
	exponent := new(big.Int)
	if exponentText != "" {
		if _, ok := exponent.SetString(strings.TrimPrefix(exponentText, "+"), 10); !ok {
			return "", errors.New("invalid JSON number")
		}
	}
	exponent.Sub(exponent, big.NewInt(int64(len(fraction))))
	digits := strings.TrimLeft(integer+fraction, "0")
	if digits == "" {
		return "0", nil
	}
	trimmed := strings.TrimRight(digits, "0")
	exponent.Add(exponent, big.NewInt(int64(len(digits)-len(trimmed))))
	sign := ""
	if negative {
		sign = "-"
	}
	return jsonNumberValue(sign + trimmed + "e" + exponent.String()), nil
}

func cloneRawMessages(values []json.RawMessage) []json.RawMessage {
	cloned := make([]json.RawMessage, len(values))
	for index, value := range values {
		cloned[index] = append(json.RawMessage(nil), value...)
	}
	return cloned
}
