import type { ChannelOptions, ServerOptions } from "@grpc/grpc-js";

export const McpGrpcKeepaliveTimeMs = 30 * 1000;
export const McpGrpcKeepaliveTimeoutMs = 10 * 1000;

export function mcpGrpcClientKeepaliveOptions(): ChannelOptions {
  return {
    "grpc.keepalive_time_ms": McpGrpcKeepaliveTimeMs,
    "grpc.keepalive_timeout_ms": McpGrpcKeepaliveTimeoutMs,
    "grpc.keepalive_permit_without_calls": 0,
  };
}

export function mcpGrpcServerKeepaliveOptions(): ServerOptions {
  return {
    "grpc.keepalive_time_ms": McpGrpcKeepaliveTimeMs,
    "grpc.keepalive_timeout_ms": McpGrpcKeepaliveTimeoutMs,
  };
}
