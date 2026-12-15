import { status } from "@grpc/grpc-js";

export class GrpcStatusError extends Error {
  constructor(
    readonly code: status,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "GrpcStatusError";
  }
}
