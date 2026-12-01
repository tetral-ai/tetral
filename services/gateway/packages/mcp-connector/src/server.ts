/**
 * @packageDocumentation
 *
 * Adapts the generated MCP connector gRPC service to the service shell on the
 * process's dedicated internal listener. Runtime-facing RunMcpTool carries
 * bounded JSON input and refs-only results; ListMcpTools carries scoped
 * configured Server requests and tool definitions and admits no caller. Raw decoded media leaves the
 * connector only through its separate AgentController commit client. This adapter applies
 * symmetric message limits and preserves only intentional service status errors,
 * mapping every unexpected failure to a bounded internal error. The process
 * command creates and controls the listener; generated handlers call the service
 * shell, which authenticates callers and verifies Runtime binding identity before
 * tool execution.
 */

import { grpcCloseBy } from "@tetral/gateway-protocol/src/service-lifecycle.js";
import { McpConnectorError } from "./errors.js";
import {
  Metadata,
  Server,
  ServerCredentials,
  status,
} from "@grpc/grpc-js";
import type {
  sendUnaryData,
  ServiceError,
} from "@grpc/grpc-js";
import {
  McpConnectorServiceService,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  McpConnectorServiceServer,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { MCP_BLOB_MAX_BYTES } from "./formatter.js";
import { continueGrpcTraces } from "@tetral/ts-observability";
import { mcpGrpcServerKeepaliveOptions } from "./transport.js";
import { GrpcStatusError, type McpConnectorServiceShell } from "./service.js";

/** Compatibility reserve used to derive the connector listener's message ceiling. */
export const MCP_CONNECTOR_GRPC_OVERHEAD_BYTES = 1024 * 1024;
/** Bounds both inbound and outbound messages on the connector's gRPC listener. */
export const MCP_CONNECTOR_GRPC_MAX_MESSAGE_BYTES = MCP_BLOB_MAX_BYTES + MCP_CONNECTOR_GRPC_OVERHEAD_BYTES;

/** Exposes the underlying listener together with explicit bind and drain operations. */
export interface McpConnectorGrpcServer {
  readonly server: Server;
  readonly bind: (address: string) => Promise<number>;
  readonly shutdown: (deadline?: Date) => Promise<void>;
}

/**
 * Creates the bounded gRPC listener adapter for tool execution and manifest
 * discovery without binding a network address until the caller requests it.
 */
export function createMcpConnectorGrpcServer(service: McpConnectorServiceShell): McpConnectorGrpcServer {
  const server = new Server({
    "grpc.max_receive_message_length": MCP_CONNECTOR_GRPC_MAX_MESSAGE_BYTES,
    "grpc.max_send_message_length": MCP_CONNECTOR_GRPC_MAX_MESSAGE_BYTES,
    ...mcpGrpcServerKeepaliveOptions(),
  });
  const implementation: McpConnectorServiceServer = {
    runMcpTool: (call, callback) => {
      const controller = new AbortController();
      const cancel = () => {
        const deadline = call.getDeadline();
        // grpc-js reconstructs this deadline from a relative wire timeout;
        // cancellation cannot distinguish client expiry from early abandonment.
        // Both end a finite caller's execution allowance without replay authority.
        const bounded = Number.isFinite(deadline instanceof Date ? deadline.getTime() : deadline);
        controller.abort(bounded ? new McpConnectorError("mcp_timeout", "MCP tool call timed out.") : new Error("MCP execution caller cancelled"));
      };
      call.on("cancelled", cancel);
      if (call.cancelled) cancel();
      const deadline = call.getDeadline();
      const remaining = (deadline instanceof Date ? deadline.getTime() : deadline) - Date.now();
      void unary(() => service.runMcpTool(call.request, call.metadata, {
        signal: controller.signal,
        ...(Number.isFinite(remaining) ? {timeoutMs: Math.max(1, remaining)} : {}),
      }), callback).finally(() => call.removeListener("cancelled", cancel));
    },
    listMcpTools: (call, callback) => {
      const controller = new AbortController();
      const cancel = () => controller.abort(new Error("MCP discovery caller cancelled"));
      call.on("cancelled", cancel);
      if (call.cancelled) cancel();
      const deadline = call.getDeadline();
      const remaining = (deadline instanceof Date ? deadline.getTime() : deadline) - Date.now();
      void unary(() => service.listMcpTools(call.request, call.metadata, {
        signal: controller.signal,
        ...(Number.isFinite(remaining) ? { timeoutMs: Math.max(1, remaining) } : {}),
      }), callback).finally(() => call.removeListener("cancelled", cancel));
    },
  };
  server.addService(McpConnectorServiceService, continueGrpcTraces(McpConnectorServiceService, implementation));
  return {
    server,
    bind: async (address) =>
      await new Promise<number>((resolve, reject) => {
        server.bindAsync(
          address,
          ServerCredentials.createInsecure(),
          (error, port) => {
            if (error !== null) {
              reject(new Error("mcp connector grpc listener unavailable"));
              return;
            }
            resolve(port);
          },
        );
      }),
    shutdown: async (deadline = new Date(Date.now() + 5000)) =>
      await new Promise<void>((resolve) => {
        const timer = setTimeout(
          () => {
            server.forceShutdown();
            resolve();
          },
          grpcCloseBy(deadline),
        );
        server.tryShutdown(() => {
          clearTimeout(timer);
          resolve();
        });
      }),
  };
}

async function unary<Response>(
  handler: () => Promise<Response>,
  callback: sendUnaryData<Response>,
): Promise<void> {
  try {
    callback(null, await handler());
  } catch (error) {
    callback(toServiceError(error), null);
  }
}

function toServiceError(error: unknown): ServiceError {
  if (error instanceof GrpcStatusError) {
    return serviceError(error.code, error.message, error.metadata, error.cause);
  }
  return serviceError(status.INTERNAL, "mcp connector failed");
}

/** cause stays in this process: the gRPC record reads it, the caller gets only code, message and metadata. */
function serviceError(code: status, message: string, metadata = new Metadata(), cause?: unknown): ServiceError {
  const error = new Error(message, cause === undefined ? undefined : { cause }) as ServiceError;
  error.code = code;
  error.details = message;
  error.metadata = metadata;
  return error;
}
