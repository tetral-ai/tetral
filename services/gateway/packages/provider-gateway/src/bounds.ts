import { MaxProviderRequestMessageBytes, MaxProviderResponseFrameBytes } from "@tetral/gateway-protocol/src/bounds.js";

const GatewayHttp2SessionMemoryMiB = 256;

const GatewayGrpcMaxConnectionAgeMs = 5 * 60 * 1000;
const GatewayGrpcMaxConnectionAgeGraceMs = 30 * 60 * 1000;
export const GatewayGrpcKeepaliveTimeMs = 30 * 1000;
export const GatewayGrpcKeepaliveTimeoutMs = 10 * 1000;

export function grpcServerOptions() {
  return {
    "grpc.max_receive_message_length": MaxProviderRequestMessageBytes,
    "grpc.max_send_message_length": MaxProviderResponseFrameBytes,
    "grpc-node.max_session_memory": GatewayHttp2SessionMemoryMiB,
    "grpc.max_connection_age_ms": GatewayGrpcMaxConnectionAgeMs,
    "grpc.max_connection_age_grace_ms": GatewayGrpcMaxConnectionAgeGraceMs,
    "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
    "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
  };
}
