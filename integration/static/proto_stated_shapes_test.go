package static

import (
	"fmt"
	"reflect"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func TestTheMessagesOfAToolsResultHoldTheStatedFieldsAndKeepEveryRemovedOneReserved(t *testing.T) {
	controller := agentcontrollerv1.File_tetral_agent_controller_v1_agent_controller_proto
	gateway := providergatewayv1.File_tetral_provider_gateway_v1_provider_gateway_proto
	for _, stated := range []struct {
		file     protoreflect.FileDescriptor
		message  string
		fields   []string
		numbers  []int
		reserved []string
	}{
		{controller, "ToolCallSettled", nil, []int{1}, []string{"settlement_json"}},
		{controller, "RuntimeToolSettlement", []string{"tool_use_event_id=1 string", "output_json=5 optional string", "is_error=6 bool"},
			[]int{2, 3, 4}, []string{"completed", "error", "cancelled"}},
		{controller, "RuntimeContextToolResult", []string{"model_tool_call_id=1 string", "output_json=5 string", "is_error=6 bool"},
			[]int{2, 3, 4}, []string{"completed", "error", "cancelled"}},
		{controller, "RuntimeInterruptToolResult", []string{"tool_use_event_id=1 string", "result=4 RuntimeContextToolResult"},
			[]int{2, 3}, []string{"error", "cancelled"}},
		{controller, "CommitTaskNotificationResultCommitted", []string{"committed_entry=3 LoadedEntry", "task_id=4 string"},
			[]int{1, 2}, []string{"context_delta", "assigned_context_sequences"}},
		{controller, "LoadedToolCall", []string{"tool_use_event_id=1 string", "model_request_id=2 string", "model_tool_call_id=3 string", "tool_name=4 string",
			"route_capability=5 string", "evaluated_permission=6 string", "decision=7 optional string", "status=9 string", "mcp_server_name=12 optional string"},
			[]int{8, 10, 11}, []string{"deny_message", "canonical_execution_input_json", "provider_input_json"}},
		{gateway, "ProviderToolResult", []string{"model_tool_call_id=1 string", "is_error=5 bool", "text=6 optional string", "parts=7 repeated ProviderToolResultPart"},
			[]int{2, 3, 4}, []string{"completed", "error", "cancelled"}},
		{gateway, "ProviderToolResultPart", []string{"text=1 string in value", "media=2 ProviderMediaRef in value"}, nil, nil},
		{gateway, "RuntimeToolDefinition", []string{"name=1 string", "description=2 string", "function=3 RuntimeFunctionToolDefinition"}, []int{4}, []string{"freeform"}},
	} {
		message := stated.file.Messages().ByName(protoreflect.Name(stated.message))
		if message == nil {
			t.Errorf("%s declares no message %s", stated.file.Path(), stated.message)
			continue
		}
		var fields []string
		for i := range message.Fields().Len() {
			field := message.Fields().Get(i)
			kind := field.Kind().String()
			if field.Message() != nil {
				kind = string(field.Message().Name())
			}
			switch {
			case field.IsList():
				kind = "repeated " + kind
			case field.HasOptionalKeyword():
				kind = "optional " + kind
			case field.ContainingOneof() != nil:
				kind += " in " + string(field.ContainingOneof().Name())
			}
			fields = append(fields, fmt.Sprintf("%s=%d %s", field.Name(), field.Number(), kind))
		}
		var numbers []int
		for i := range message.ReservedRanges().Len() {
			held := message.ReservedRanges().Get(i)
			for number := held[0]; number < held[1]; number++ {
				numbers = append(numbers, int(number))
			}
		}
		var reserved []string
		for i := range message.ReservedNames().Len() {
			reserved = append(reserved, string(message.ReservedNames().Get(i)))
		}
		if !reflect.DeepEqual(fields, stated.fields) || !reflect.DeepEqual(numbers, stated.numbers) || !reflect.DeepEqual(reserved, stated.reserved) {
			t.Errorf("%s holds the fields %q and reserves the numbers %v and the names %q; want the fields %q, the numbers %v and the names %q",
				stated.message, fields, numbers, reserved, stated.fields, stated.numbers, stated.reserved)
		}
	}
}
