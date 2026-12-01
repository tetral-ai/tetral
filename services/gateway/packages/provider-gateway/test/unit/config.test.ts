import { describe, expect, test } from "bun:test";
import { loadProviderGatewayConfigFromEnv } from "../../src/config.js";
import { testRoleKeys } from "../../../protocol/test/unit/role-keys.js";

describe("Gateway config", () => {
  test("preserves configured business drain and separate join within the stop grace",()=>{
    const result=loadProviderGatewayConfigFromEnv({...validEnv(),TETRAL_DRAIN_TIMEOUT_MS:"200",TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS:"1000"});
    expect(result.ok).toBe(true);if(result.ok){expect(result.config.drainTimeoutMs).toBe(200);expect(result.config.cancelJoinTimeoutMs).toBe(1000);}
    for(const join of ["0","-1","55000","bad"])expect(loadProviderGatewayConfigFromEnv({...validEnv(),TETRAL_DRAIN_TIMEOUT_MS:"200",TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS:join}).ok).toBe(false);
  });

  test("reads the application drain only from the shared drain key",()=>{
    const result=loadProviderGatewayConfigFromEnv({...validEnv(),TETRAL_SERVICE_DRAIN_TIMEOUT_MS:"200"});
    expect(result.ok).toBe(true);if(result.ok)expect(result.config.drainTimeoutMs).toBe(30000);
  });

  test("projects only Gateway-owned environment", () => {
    const config = loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      DATABASE_URL: "postgres://must-not-be-read",
      OPENAI_API_KEY: "sk-must-not-be-read",
    });

    expect(config.ok).toBe(true);
    if (config.ok) {
      expect(JSON.stringify(config.config)).not.toContain("DATABASE_URL");
      expect(JSON.stringify(config.config)).not.toContain("OPENAI_API_KEY");
      expect([config.config.roleToken, config.config.rolePublicKey]).toEqual([testRoleKeys.token("provider-gateway"), testRoleKeys.publicKey]);
      expect(config.config.databaseUrl).toBe("postgres://gateway-readonly.example/tetral");
      expect(config.config.vaultKeyHex).toBe("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
      expect(config.config.agentControllerGrpcAddress).toBe("agent-controller.internal.example:9090");
      expect(config.config.maxConcurrentTurns).toBe(8);
      expect(config.config.databasePool).toEqual({
        max: 10,
        idleTimeout: 30,
        maxLifetime: 1_800,
        connectionTimeout: 30,
        statementTimeoutMs: 30_000,
      });
    }
  });

  test("accepts positive SQL pool bounds and rejects zero or negative values", () => {
    const configured = loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      TETRAL_DATABASE_POOL_MAX: "7",
      TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS: "11",
      TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS: "601",
      TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS: "13",
      TETRAL_DATABASE_STATEMENT_TIMEOUT_MS: "17000",
    });
    expect(configured.ok).toBe(true);
    if (configured.ok) {
      expect(configured.config.databasePool).toEqual({
        max: 7,
        idleTimeout: 11,
        maxLifetime: 601,
        connectionTimeout: 13,
        statementTimeoutMs: 17_000,
      });
    }

    for (const key of [
      "TETRAL_DATABASE_POOL_MAX",
      "TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS",
      "TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS",
      "TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS",
      "TETRAL_DATABASE_STATEMENT_TIMEOUT_MS",
    ] as const) {
      for (const value of ["0", "-1", "1.5", " 1", "01", "9007199254740992"]) {
        expect(loadProviderGatewayConfigFromEnv({
          ...validEnv(),
          [key]: value,
        }).ok).toBe(false);
      }
    }
  });

  test("explicit empty pool values retain Gateway defaults", () => {
    const result = loadProviderGatewayConfigFromEnv({ ...validEnv(),
      TETRAL_DATABASE_POOL_MAX: "", TETRAL_DATABASE_POOL_IDLE_TIMEOUT_SECONDS: "",
      TETRAL_DATABASE_POOL_MAX_LIFETIME_SECONDS: "", TETRAL_DATABASE_POOL_CONNECTION_TIMEOUT_SECONDS: "",
      TETRAL_DATABASE_STATEMENT_TIMEOUT_MS: "",
    });
    expect(result.ok).toBe(true);
    if (result.ok) expect(result.config.databasePool).toEqual({ max: 10, idleTimeout: 30, maxLifetime: 1800, connectionTimeout: 30, statementTimeoutMs: 30000 });
  });

  test("accepts bounded concurrent-turn admission cap and rejects invalid values", () => {
    const configured = loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      TETRAL_GATEWAY_MAX_CONCURRENT_TURNS: "3",
    });
    expect(configured.ok).toBe(true);
    if (configured.ok) {
      expect(configured.config.maxConcurrentTurns).toBe(3);
    }

    for (const value of ["0", "-1", "1.5", "many"]) {
      expect(loadProviderGatewayConfigFromEnv({
        ...validEnv(),
        TETRAL_GATEWAY_MAX_CONCURRENT_TURNS: value,
      }).ok).toBe(false);
    }
  });


  test("rejects malformed credential store root config before startup", () => {
    expect(loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      ENGINE_VAULT_KEY: "short",
    }).ok).toBe(false);
    expect(loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      ENGINE_VAULT_KEY: "z".repeat(64),
    }).ok).toBe(false);
    expect(loadProviderGatewayConfigFromEnv({
      ...validEnv(),
      TETRAL_DATABASE_URL: "",
    }).ok).toBe(false);
  });
});

function validEnv(): Record<string, string> {
  return {
    TETRAL_PROVIDER_GATEWAY_GRPC_ADDR: "127.0.0.1:0",
    TETRAL_PROVIDER_GATEWAY_HTTP_ADDR: "127.0.0.1:0",
    TETRAL_DEPLOYMENT_ENVIRONMENT: "test",
    TETRAL_SERVICE_VERSION: "test",
    TETRAL_ROLE_TOKEN: testRoleKeys.token("provider-gateway"),
    TETRAL_ROLE_PUBLIC_KEY: testRoleKeys.publicKey,
    TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY: "gateway-runtime-binding-token-test-key-32",
    TETRAL_DATABASE_URL: "postgres://gateway-readonly.example/tetral",
    ENGINE_VAULT_KEY: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    TETRAL_AGENT_CONTROLLER_GRPC_ADDR: "agent-controller.internal.example:9090",
  };
}
