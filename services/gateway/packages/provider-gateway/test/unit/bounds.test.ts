import { describe, expect, test } from "bun:test";
import {
  GatewayGrpcKeepaliveTimeMs,
  GatewayGrpcKeepaliveTimeoutMs,
  grpcServerOptions,
} from "../../src/bounds.js";

describe("Gateway process bounds", () => {
  test("keeps grpc-js server options in the Gateway process package", () => {
    expect(grpcServerOptions()).toEqual({
      "grpc.max_receive_message_length": 64 * 1024 * 1024,
      "grpc.max_send_message_length": 32 * 1024 * 1024,
      "grpc-node.max_session_memory": 256,
      "grpc.max_connection_age_ms": 5 * 60 * 1000,
      "grpc.max_connection_age_grace_ms": 30 * 60 * 1000,
      "grpc.keepalive_time_ms": GatewayGrpcKeepaliveTimeMs,
      "grpc.keepalive_timeout_ms": GatewayGrpcKeepaliveTimeoutMs,
    });
    expect(GatewayGrpcKeepaliveTimeMs).toBe(30 * 1000);
    expect(GatewayGrpcKeepaliveTimeoutMs).toBe(10 * 1000);
  });
});
