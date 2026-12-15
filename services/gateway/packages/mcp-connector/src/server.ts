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
import { MCP_RESULT_MEDIA_MAX_BYTES } from "./formatter.js";
import { continueGrpcTraces } from "@tetral/ts-observability";
import { mcpGrpcServerKeepaliveOptions } from "./transport.js";
import { GrpcStatusError, type McpConnectorServiceShell } from "./service.js";

export const MCP_CONNECTOR_GRPC_OVERHEAD_BYTES = 1024 * 1024;
export const MCP_CONNECTOR_GRPC_MAX_MESSAGE_BYTES = MCP_RESULT_MEDIA_MAX_BYTES + MCP_CONNECTOR_GRPC_OVERHEAD_BYTES;

export interface McpConnectorGrpcServer {
  readonly server: Server;
  readonly bind: (address: string) => Promise<number>;
  readonly shutdown: (deadline?: Date) => Promise<void>;
}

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
  return serviceError(status.INTERNAL, "internal error");
}

function serviceError(code: status, message: string, metadata = new Metadata(), cause?: unknown): ServiceError {
  const error = new Error(message, cause === undefined ? undefined : { cause }) as ServiceError;
  error.code = code;
  error.details = message;
  error.metadata = metadata;
  return error;
}
