package runtimeapistore

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

var runtimeAPITextFields = map[string]string{
	"RuntimeContextMedia.attachment_ref":                           "identifier",
	"RuntimeContextMedia.mime_type":                                "identifier",
	"RuntimeContextText.text":                                      "content:model",
	"RuntimeContextReasoning.text":                                 "content:model",
	"RuntimeContextReasoning.provider_metadata_json":               "content:model",
	"RuntimeContextToolCall.model_tool_call_id":                    "identifier",
	"RuntimeContextToolCall.tool_name":                             "identifier",
	"RuntimeContextToolCall.provider_input_json":                   "content:model",
	"RuntimeContextToolResult.model_tool_call_id":                  "identifier",
	"RuntimeContextToolResult.output_json":                         "content:model",
	"RuntimeToolSettlement.tool_use_event_id":                      "identifier",
	"RuntimeToolSettlement.output_json":                            "content:model",
	"RuntimeBindingRef.binding_id":                                 "identifier",
	"RuntimeBindingRef.target_runtime_id":                          "identifier",
	"RuntimeBindingRef.runtime_process_id":                         "identifier",
	"RuntimeScope.workspace_id":                                    "identifier",
	"RuntimeScope.session_id":                                      "identifier",
	"RuntimeScope.session_thread_id":                               "identifier",
	"LoadContextRequest.source_event_id":                           "identifier",
	"LoadContextRequest.handoff_id":                                "identifier",
	"LoadContextResponse.runtime_binding_token":                    "identifier",
	"LoadContextResponse.continuation":                             "identifier",
	"LoadContextResponse.runtime_config_json":                      "content:developer",
	"LoadContextResponse.machine_table_json":                       "content:developer",
	"LoadContextResponse.latest_compaction_path":                   "identifier",
	"LoadContextResponse.open_run_committed_input_ids":             "identifier",
	"LoadContextResponse.latest_compaction_run_id":                 "identifier",
	"LoadContextResponse.latest_compaction_counted_input_ids":      "identifier",
	"LoadedSummary.model_request_id":                               "identifier",
	"LoadedSummary.path":                                           "identifier",
	"LoadedSummary.text":                                           "content:model",
	"LoadedSummary.counted_input_ids":                              "identifier",
	"LoadedThread.session_thread_id":                               "identifier",
	"LoadedThread.role":                                            "identifier",
	"LoadedThread.visibility":                                      "identifier",
	"PredefinedAgent.name":                                         "identifier",
	"InlineAgent.name":                                             "identifier",
	"InlineAgent.description":                                      "content:model",
	"InlineAgent.system":                                           "content:model",
	"LoadedThread.parent_thread_id":                                "identifier",
	"LoadedThread.task_name":                                       "identifier",
	"LoadedThread.parent_task_name":                                "identifier",
	"LoadedThread.status":                                          "identifier",
	"LoadedThread.run_id":                                          "identifier",
	"LoadedThread.retry_at":                                        "identifier",
	"IdleStopReason.type":                                          "identifier",
	"IdleStopReason.event_ids":                                     "identifier",
	"RequestUsage.provider_usage_json":                             "content:record",
	"LoadedModelRequest.model_request_id":                          "identifier",
	"LoadedModelRequest.request_kind":                              "identifier",
	"LoadedModelRequest.start_event_id":                            "identifier",
	"LoadedModelRequest.state":                                     "identifier",
	"LoadedModelRequest.error_kind":                                "identifier",
	"LoadedModelRequest.run_id":                                    "identifier",
	"LoadedModelRequest.started_at":                                "identifier",
	"LoadedModelRequest.ended_at":                                  "identifier",
	"LoadedToolCall.tool_use_event_id":                             "identifier",
	"LoadedToolCall.model_request_id":                              "identifier",
	"LoadedToolCall.model_tool_call_id":                            "identifier",
	"LoadedToolCall.tool_name":                                     "identifier",
	"LoadedToolCall.route_capability":                              "identifier",
	"LoadedToolCall.evaluated_permission":                          "identifier",
	"LoadedToolCall.decision":                                      "identifier",
	"LoadedToolCall.status":                                        "identifier",
	"LoadedToolCall.mcp_server_name":                               "identifier",
	"LoadedBackgroundTask.task_id":                                 "identifier",
	"LoadedMachineCall.tool_use_event_id":                          "identifier",
	"LoadedMachineCall.tool_kind":                                  "identifier",
	"LoadedMachineCall.tool_name":                                  "identifier",
	"LoadedMachineCall.model_tool_call_id":                         "identifier",
	"LoadedMachineCall.task_id":                                    "identifier",
	"LoadedMachineCall.execution_state":                            "identifier",
	"LoadedEntry.kind":                                             "identifier",
	"LoadedEntry.source":                                           "identifier",
	"LoadedEntry.input_key":                                        "identifier",
	"LoadedEntry.model_request_id":                                 "identifier",
	"LoadedEntry.parts_json":                                       "content:model",
	"LoadedForkCopy.parent_thread_id":                              "identifier",
	"LoadedForkCopy.parent_boundary_event_id":                      "identifier",
	"LoadedInput.runtime_input_id":                                 "identifier",
	"LoadedInput.input_kind":                                       "identifier",
	"LoadedInput.status":                                           "identifier",
	"LoadedInput.run_id":                                           "identifier",
	"LoadedInput.content_json":                                     "content:event",
	"LoadedInput.rejection_reason_code":                            "identifier",
	"LoadedDeveloperMessage.runtime_input_id":                      "identifier",
	"LoadedDeveloperMessage.content_json":                          "content:event",
	"ReadInputContentRequest.continuation":                         "identifier",
	"InputContentPage.continuation":                                "identifier",
	"InputContent.runtime_input_id":                                "identifier",
	"InputContent.content_json":                                    "content:event",
	"EntryContent.parts_json":                                      "content:model",
	"ReceiptRange.data":                                            "content:record",
	"ReceiptRange.digest":                                          "identifier",
	"CommitInputsCommitted.receipt_continuation":                   "identifier",
	"RefreshRuntimeBindingTokenResponse.runtime_binding_token":     "identifier",
	"CommitInputsRequest.runtime_input_id":                         "identifier",
	"CommitInputsRequest.approval_review_text":                     "content:model",
	"RuntimeInterruptToolResult.tool_use_event_id":                 "identifier",
	"CommitInputsContextApplication.pending_attachment_json":       "content:model",
	"CommitInputsInterruptApplication.cancelled_runtime_input_ids": "identifier",
	"CommitTaskNotificationResultRequest.runtime_input_id":         "identifier",
	"CommitTaskNotificationResultCommitted.task_id":                "identifier",
	"ClaimMcpToolResultRequest.tool_use_event_id":                  "identifier",
	"ClaimMcpToolResultRequest.claim_id":                           "identifier",
	"McpToolClaimAcquired.mcp_server_name":                         "identifier",
	"McpToolClaimAcquired.tool_name":                               "identifier",
	"McpToolClaimAcquired.input_json":                              "content:model",
	"McpToolAlreadyCompleted.result_json":                          "content:record",
	"CommitMcpToolResultRequest.tool_use_event_id":                 "identifier",
	"CommitMcpToolResultRequest.claim_id":                          "identifier",
	"CommitMcpToolResultRequest.result_json":                       "content:record",
	"McpInlineMedia.data":                                          "content:record",
	"McpInlineMedia.mime":                                          "identifier",
	"McpInlineMedia.suggested_filename":                            "text",
	"RelinquishMcpToolResultRequest.tool_use_event_id":             "identifier",
	"RelinquishMcpToolResultRequest.claim_id":                      "identifier",
	"CommitRuntimeTerminationRequest.runtime_write_id":             "identifier",
	"RuntimeFailure.type":                                          "identifier",
	"RuntimeFailure.code":                                          "identifier",
	"RuntimeFailure.message":                                       "text",
	"RuntimeFailure.reason":                                        "text",
	"RuntimeTerminationCommitted.failure_event_id":                 "identifier",
	"RuntimeTerminationCommitted.closeout_event_id":                "identifier",
	"RuntimeTerminationDuplicate.failure_event_id":                 "identifier",
	"RuntimeTerminationDuplicate.closeout_event_id":                "identifier",
	"TransientAttachmentRef.attachment_ref":                        "identifier",
	"TransientAttachmentRef.mime":                                  "identifier",
	"TransientAttachmentRef.filename":                              "text",
	"TransientAttachmentRef.source_path":                           "identifier",
	"TransientAttachmentRef.page_range":                            "identifier",
	"TransientAttachmentRef.detail":                                "identifier",
	"ResolveTransientAttachmentRequest.attachment_ref":             "identifier",
	"ResolvedTransientAttachment.attachment_ref":                   "identifier",
	"ResolvedTransientAttachment.mime":                             "identifier",
	"ResolvedTransientAttachment.filename":                         "text",
	"ResolvedTransientAttachment.source_path":                      "identifier",
	"ResolvedTransientAttachment.page_range":                       "identifier",
	"ResolvedTransientAttachment.detail":                           "identifier",
	"ResolvedTransientAttachment.data":                             "content:developer",
	"ResolveAttachmentRequest.attachment_id":                       "identifier",
	"ResolvedAttachment.media_type":                                "identifier",
	"ResolvedAttachment.data":                                      "content:developer",
	"WriteEventRequest.runtime_write_id":                           "identifier",
	"WriteEventRequest.model_request_id":                           "identifier",
	"WriteEventRequest.event_type":                                 "identifier",
	"WriteEventRequest.payload_json":                               "content:event",
	"WriteEventRequest.request_kind":                               "identifier",
	"WriteEventRequest.preallocated_event_id":                      "identifier",
	"WriteEventRequest.run_input_ids":                              "identifier",
	"WriteEventRequest.counted_input_ids":                          "identifier",
	"RuntimeToolDeclaration.model_tool_call_id":                    "identifier",
	"RuntimeToolDeclaration.tool_name":                             "identifier",
	"RuntimeToolDeclaration.public_execution_input_json":           "content:model",
	"RuntimeToolDeclaration.distinct_provider_input_json":          "content:model",
	"RuntimeToolDeclaration.evaluated_permission":                  "identifier",
	"RuntimeToolDeclaration.route_capability":                      "identifier",
	"RuntimeToolDeclaration.mcp_server_name":                       "identifier",
	"RuntimeToolDeclaration.evaluation_json":                       "content:record",
	"RuntimeToolDeclaration.deny_message":                          "text",
	"WriteEventCommitted.event_id":                                 "identifier",
	"WriteEventDuplicate.event_id":                                 "identifier",
	"WriteRequestEndRequest.runtime_write_id":                      "identifier",
	"WriteRequestEndRequest.model_request_id":                      "identifier",
	"WriteRequestEndRequest.finish_reason":                         "identifier",
	"WriteRequestEndRequest.error_kind":                            "identifier",
	"WriteRequestEndRequest.consumed_attachment_refs":              "identifier",
	"WriteRequestEndRequest.counted_input_ids":                     "identifier",
	"StoredSyncSummary.text":                                       "content:model",
	"TurnError.error_type":                                         "identifier",
	"TurnError.message":                                            "text",
	"TurnError.retry_status":                                       "identifier",
	"TurnError.stop_reason":                                        "identifier",
	"RequestEndInterruptSettlement.runtime_input_id":               "identifier",
	"WriteRequestEndCommitted.request_end_event_id":                "identifier",
	"WriteRequestEndDuplicate.request_end_event_id":                "identifier",
	"RequestEndRescheduled.effective_deadline":                     "identifier",
	"RequestEndReschedule.deadline":                                "identifier",
	"FinishIdleRequest.run_id":                                     "identifier",
	"FinishIdleRequest.completion_mail_text":                       "content:model",
	"FinishIdleCommitted.idle_event_id":                            "identifier",
	"FinishIdleDuplicate.idle_event_id":                            "identifier",
	"CreateSubagentThreadRequest.source_tool_use_event_id":         "identifier",
	"CreateSubagentThreadRequest.task_name":                        "identifier",
	"CreateSubagentThreadRequest.initial_prompt":                   "content:model",
	"CreateSubagentThreadCommitted.child_thread_id":                "identifier",
	"CreateSubagentThreadDuplicate.child_thread_id":                "identifier",
	"EnsureApprovalReviewerTrunkRequest.ensure_operation_id":       "identifier",
	"EnsureApprovalReviewerTrunkCommitted.reviewer_thread_id":      "identifier",
	"EnsureApprovalReviewerTrunkDuplicate.reviewer_thread_id":      "identifier",
	"EnsureApprovalReviewerSidecarRequest.review_id":               "identifier",
	"EnsureApprovalReviewerSidecarCommitted.reviewer_thread_id":    "identifier",
	"EnsureApprovalReviewerSidecarDuplicate.reviewer_thread_id":    "identifier",
	"AdmitApprovalReviewInputRequest.reviewer_thread_id":           "identifier",
	"AdmitApprovalReviewInputRequest.review_id":                    "identifier",
	"AdmitApprovalReviewInputCommitted.runtime_input_id":           "identifier",
	"AdmitApprovalReviewInputDuplicate.runtime_input_id":           "identifier",
	"ResolveChildThreadRequest.child_thread_id":                    "identifier",
	"ListChildThreadsRequest.parent_thread_id":                     "identifier",
	"ChildThreadFact.child_thread_id":                              "identifier",
	"ChildThreadFact.parent_thread_id":                             "identifier",
	"ChildThreadFact.role":                                         "identifier",
	"ChildThreadFact.visibility":                                   "identifier",
	"ChildThreadFact.task_name":                                    "identifier",
	"ChildThreadFact.agent_name":                                   "identifier",
	"ChildThreadFact.status":                                       "identifier",
	"DeliverInterAgentMailRequest.delivery_id":                     "identifier",
	"DeliverInterAgentMailRequest.target_thread_id":                "identifier",
	"DeliverInterAgentMailRequest.source_tool_use_event_id":        "identifier",
	"DeliverInterAgentMailRequest.content":                         "content:model",
	"ReadAgentMailRequest.source_thread_id":                        "identifier",
	"ReadAgentMailFound.delivery_id":                               "identifier",
	"ReadAgentMailFound.content":                                   "content:model",
	"ChildInterruptTarget.child_thread_id":                         "identifier",
	"ChildInterruptTarget.runtime_input_id":                        "identifier",
	"ChildInterruptTarget.interrupt_event_id":                      "identifier",
	"AdmitChildInterruptRequest.source_tool_use_event_id":          "identifier",
	"AdmitChildInterruptRequest.target_child_thread_id":            "identifier",
	"AdmitChildInterruptCommitted.control_operation_id":            "identifier",
	"AdmitChildInterruptDuplicate.control_operation_id":            "identifier",
	"AwaitChildInterruptRequest.control_operation_id":              "identifier",
	"ChildInterruptTargetOutcome.child_thread_id":                  "identifier",
	"ChildInterruptTargetOutcome.error_code":                       "identifier",
	"CloseApprovalReviewerRequest.reviewer_thread_id":              "identifier",
	"CloseApprovalReviewerRequest.review_id":                       "identifier",
	"CloseApprovalReviewerRequest.settlement_event_id":             "identifier",
	"ChildLifecycleResult.child_thread_id":                         "identifier",
	"MarkChildThreadActiveRequest.source_tool_use_event_id":        "identifier",
	"SubAgentNotReceivable.status":                                 "identifier",
	"SettleSubAgentCallRequest.tool_use_event_id":                  "identifier",
	"MarkChildThreadActiveRequest.target_child_thread_id":          "identifier",
	"AdmitToolCallRequest.tool_use_event_id":                       "identifier",
	"AdmitToolCallRequest.computer_id":                             "identifier",
	"AdmitToolCallRequest.tool":                                    "identifier",
	"AdmitToolCallRequest.input_json":                              "content:model",
	"AdmitToolCallRequest.sandbox_policy_json":                     "content:developer",
	"ToolCallAdmitted.task_id":                                     "identifier",
	"ToolCallTooLarge.limit":                                       "identifier",
	"AdmitToolControlRequest.tool_use_event_id":                    "identifier",
	"AdmitToolControlRequest.task_id":                              "identifier",
	"AdmitToolControlRequest.chars":                                "content:model",
	"CancelToolCallRequest.tool_use_event_id":                      "identifier",
	"AwaitToolCallRequest.tool_use_event_id":                       "identifier",
	"SettleMachineCallResultRequest.tool_use_event_id":             "identifier",
	"CloseOutApprovalReviewerCallRequest.tool_use_event_id":        "identifier",
	"RegisterRuntimeProcessRequest.runtime_process_id":             "identifier",
	"RegisterRuntimeProcessRequest.address":                        "identifier",
	"RegisterRuntimeProcessResponse.runtime_process_id":            "identifier",
	"RegisterRuntimeProcessResponse.registration_receipt":          "identifier",
	"ReportRuntimeProcessRequest.runtime_process_id":               "identifier",
	"ReportRuntimeProcessRequest.registration_receipt":             "identifier",
	"ReportRuntimeProcessResponse.runtime_process_id":              "identifier",
	"ReleaseRuntimeBindingRequest.workspace_id":                    "identifier",
	"ReleaseRuntimeBindingRequest.session_id":                      "identifier",
	"ReleaseRuntimeBindingRequest.binding_id":                      "identifier",
	"ReleaseRuntimeBindingRequest.runtime_process_id":              "identifier",
	"ReleaseRuntimeBindingRequest.operation_id":                    "identifier",
	"ReleaseRuntimeBindingResponse.operation_id":                   "identifier",
	"ReleaseRuntimeBindingResponse.handoff_id":                     "identifier",
	"RuntimeHandoffThread.session_thread_id":                       "identifier",
	"RuntimeHandoffThread.recovery_id":                             "identifier",
	"RecoveryRef.recovery_id":                                      "identifier",
	"RecoveryRef.call_id":                                          "identifier",
	"InterruptRef.call_id":                                         "identifier",
	"LoadedThreadPrompt.system_segments_json":                      "content:model",
	"LoadedThreadPrompt.tool_definitions_json":                     "content:model",
	"LoadedThreadPrompt.announced_state_json":                      "content:record",
	"LoadedEntry.notice_key":                                       "identifier",
	"StoreThreadPromptRequest.system_segments_json":                "content:model",
	"StoreThreadPromptRequest.tool_definitions_json":               "content:model",
	"StoreThreadPromptRequest.announced_state_json":                "content:record",
	"AppendRuntimeNotificationRequest.notice_key":                  "identifier",
	"AppendRuntimeNotificationRequest.text":                        "content:model",
	"AppendRuntimeNotificationRequest.announced_state_json":        "content:record",
	"AppendRuntimeNotificationCommitted.text":                      "content:model",
	"ReadDriveSettingsRequest.drive_ids":                           "identifier",
	"DriveSettings.drive_id":                                       "identifier",
	"DriveSettings.skills_path":                                    "content:developer",
	"DriveSettings.memory_path":                                    "content:developer",
	"DriveSettings.memory_instructions":                            "content:developer",
	"CheckRuntimeBindingsRequest.runtime_process_id":               "identifier",
	"CheckRuntimeBindingsRequest.registration_receipt":             "identifier",
	"RuntimeBindingCheck.workspace_id":                             "identifier",
	"RuntimeBindingCheck.session_id":                               "identifier",
	"RuntimeBindingCheck.binding_id":                               "identifier",
	"StoreSummaryRequest.model_request_id":                         "identifier",
	"StoreSummaryRequest.start_event_id":                           "identifier",
	"StoreSummaryRequest.request_kind":                             "identifier",
	"StoreSummaryRequest.started_at":                               "identifier",
	"StoreSummaryRequest.ended_at":                                 "identifier",
	"StoreSummaryRequest.text":                                     "content:model",
	"CommitCompactionRequest.model_request_id":                     "identifier",
	"CommitCompactionRequest.text":                                 "content:model",
	"CommitCompactionRequest.system_segments_json":                 "content:model",
	"CommitCompactionRequest.tool_definitions_json":                "content:model",
	"CommitCompactionRequest.announced_state_json":                 "content:record",
	"VoidSummaryRequest.model_request_id":                          "identifier",
	"VoidSummaryRequest.reason":                                    "identifier",
	"VoidSummaryRequest.counted_input_ids":                         "identifier",
	"RecordModelRequestSpansRequest.model_request_id":              "identifier",
	"RecordModelRequestSpansRequest.start_event_id":                "identifier",
	"RecordModelRequestSpansRequest.request_kind":                  "identifier",
	"RecordModelRequestSpansRequest.started_at":                    "identifier",
	"RecordModelRequestSpansRequest.ended_at":                      "identifier",
	"RecordModelRequestSpansRequest.error_kind":                    "identifier",
	"ScriptNotice.execution_id":                                    "identifier",
	"ScriptNotice.notice":                                          "content:model",
	"ScriptOwnResult.tool_use_event_id":                            "identifier",
	"ScriptDriveSyncEntry.computer_id":                             "identifier",
	"ScriptDriveSyncEntry.entry_json":                              "content:record",
	"ScriptCallOutcome.data_json":                                  "content:record",
	"ScriptCallOutcome.thrown":                                     "content:record",
	"ScriptRunning.cell_id":                                        "identifier",
	"ScriptResultState.script_execution_id":                        "identifier",
	"McpToolCommitCommitted.result_json":                           "content:record",
	"McpToolCommitDuplicate.result_json":                           "content:record",
	"RuntimeToolDeclaration.script_execution_id":                   "identifier",
	"SettleToolResultRequest.script_data_json":                     "content:record",
	"ListLocalMcpToolsRequest.servers":                             "identifier",
	"LocalMcpToolList.computer_id":                                 "identifier",
	"LocalMcpToolList.server":                                      "identifier",
	"LocalMcpToolList.server_info_json":                            "content:record",
	"LocalMcpToolList.tools_json":                                  "content:record",
	"LocalMcpToolList.error_json":                                  "content:record",
	"LocalMcpToolList.reported_at":                                 "identifier",
	"LocalMcpToolListPosition.computer_id":                         "identifier",
	"LocalMcpToolListPosition.server":                              "identifier",
	"ReadMcpToolResultRequest.tool_use_event_id":                   "identifier",
	"McpToolResultStored.result_json":                              "content:record",
	"SettleLostScriptRequest.execution_id":                         "identifier",
	"RunningScripts.execution_ids":                                 "identifier",
	"ScriptLeftToInterrupt.execution_id":                           "identifier",
	"ScriptLeftToInterrupt.open_call_event_ids":                    "identifier",
	"LostScriptSettled.notice":                                     "content:model",
}

func runtimeAPIStringFields(file protoreflect.FileDescriptor) []string {
	var fields []string
	var walk func(protoreflect.MessageDescriptors)
	walk = func(messages protoreflect.MessageDescriptors) {
		for i := 0; i < messages.Len(); i++ {
			message := messages.Get(i)
			for j := 0; j < message.Fields().Len(); j++ {
				field := message.Fields().Get(j)
				if field.Kind() == protoreflect.StringKind || field.Kind() == protoreflect.BytesKind {
					fields = append(fields, string(message.Name())+"."+string(field.Name()))
				}
			}
			walk(message.Messages())
		}
	}
	walk(file.Messages())
	return fields
}

func unlistedRuntimeAPIFields(file protoreflect.FileDescriptor) []string {
	var unlisted []string
	for _, field := range runtimeAPIStringFields(file) {
		if _, listed := runtimeAPITextFields[field]; !listed {
			unlisted = append(unlisted, field)
		}
	}
	return unlisted
}

func TestEveryRuntimeAPITextFieldIsAnIdentifierATextOrContent(t *testing.T) {
	t.Parallel()
	file := agentcontrollerv1.File_tetral_agent_controller_v1_agent_controller_proto
	if unlisted := unlistedRuntimeAPIFields(file); len(unlisted) != 0 {
		t.Fatalf("string or bytes fields outside the list: %v", unlisted)
	}
	for _, field := range runtimeAPIStringFields(file) {
		class := runtimeAPITextFields[field]
		name := field[strings.Index(field, ".")+1:]
		if strings.HasPrefix(name, "usage_json") || name == "stop_reason_json" || name == "turn_error_json" {
			t.Fatalf("field %s carries state as a JSON text", field)
		}
		switch {
		case class == "identifier", class == "text":
		case strings.HasPrefix(class, "content:"):
		default:
			t.Fatalf("field %s has the class %q", field, class)
		}
	}
	for listed := range runtimeAPITextFields {
		found := false
		for _, field := range runtimeAPIStringFields(file) {
			found = found || field == listed
		}
		if !found {
			t.Fatalf("listed field %s is in no message", listed)
		}
	}

	proto := protodesc.ToFileDescriptorProto(file)
	for _, message := range proto.GetMessageType() {
		if message.GetName() == "LoadContextResponse" {
			message.Field = append(message.Field, &descriptorpb.FieldDescriptorProto{
				Name: stringPointer("added_state_json"), Number: int32Pointer(999),
				Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				JsonName: stringPointer("addedStateJson"),
			})
		}
	}
	proto.Name = stringPointer("tetral/agent_controller/v1/runtimeapi_added_field.proto")
	proto.Package = stringPointer("tetral.agent_controller.v1.addedfield")
	proto.Dependency = append(proto.Dependency, file.Path())
	proto.Service = nil
	added, err := protodesc.NewFile(proto, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("build the descriptor with an added field: %v", err)
	}
	if unlisted := unlistedRuntimeAPIFields(added); len(unlisted) != 1 || unlisted[0] != "LoadContextResponse.added_state_json" {
		t.Fatalf("an added field = %v; want it outside the list", unlisted)
	}
}

func stringPointer(value string) *string { return &value }

func int32Pointer(value int32) *int32 { return &value }
