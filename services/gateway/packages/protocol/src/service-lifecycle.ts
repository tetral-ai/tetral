export const ServiceLifecycleDefaults = Object.freeze({
  drainTimeoutMs: 30000,
  cancelJoinTimeoutMs: 5000,
  proxyCleanupMs: 5000,
  shutdownAllocationMs: 60000,
});
export function validServiceLifecycle(drain: number, join: number): boolean {
  return (
    Number.isSafeInteger(drain) &&
    drain > 0 &&
    Number.isSafeInteger(join) &&
    join > 0 &&
    drain + join + ServiceLifecycleDefaults.proxyCleanupMs < ServiceLifecycleDefaults.shutdownAllocationMs
  );
}

export const GrpcCloseGraceMs = 1000;

export function grpcCloseBy(deadline: Date): number {
  return Math.max(0, Math.min(deadline.getTime() - Date.now(), GrpcCloseGraceMs));
}
