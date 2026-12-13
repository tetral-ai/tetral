export interface WorkloadResourceConfig { readonly deploymentEnvironment: string; readonly serviceVersion: string; }
export const workloadResourceEnvKeys = ["TETRAL_DEPLOYMENT_ENVIRONMENT", "TETRAL_SERVICE_VERSION"] as const;
export function parseWorkloadResourceConfig(env: Readonly<Record<string,string|undefined>>, maxLength: number): WorkloadResourceConfig | undefined {
  const deploymentEnvironment=env.TETRAL_DEPLOYMENT_ENVIRONMENT, serviceVersion=env.TETRAL_SERVICE_VERSION;
  if (deploymentEnvironment === undefined || serviceVersion === undefined || deploymentEnvironment.length === 0 || serviceVersion.length === 0 || deploymentEnvironment.length > maxLength || serviceVersion.length > maxLength) return undefined;
  return Object.freeze({deploymentEnvironment,serviceVersion});
}
