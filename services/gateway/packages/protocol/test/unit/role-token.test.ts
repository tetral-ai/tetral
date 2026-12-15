import { describe, expect, test } from "bun:test";
import { Metadata } from "@grpc/grpc-js";
import { RoleTokenVerifier, roleMetadata, type RuntimeCallerResult } from "../../src/role-token.js";
import { generatedRoleKeys, roleKeysFromSeed, testRoleKeys } from "./role-keys.js";

const Method = "/tetral.test.v1.TestService/Listed";
const Methods: ReadonlySet<string> = new Set([Method]);
const GoSeed = Uint8Array.from({ length: 32 }, (_, index) => index);
const GoPublicKey = "A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg";
const GoRuntimeToken = "tetral-role.cnVudGltZQ.VakBzI9C-G1g_G_rmQIqY1HyS7oTLt-_cWvh04HR6QWbqPF_CtbtudePuZ7HIw06ElOKptENK_d1Na4AmTbLAA";
const GoAgentControllerToken = "tetral-role.YWdlbnQtY29udHJvbGxlcg.lJkV1bahKra8ogYjDtt8jlQg4VEXL1ohrOoIepqtz7suQAsz5ouaZUUHThRjgjiTnD3LVD4Nr1KB2JLozD1lDQ";

function call(authorization: readonly string[], runtimeIds: readonly string[] = ["runtime-1"]): Metadata {
  const metadata = new Metadata();
  for (const value of authorization) metadata.add("authorization", value);
  for (const value of runtimeIds) metadata.add("tetral-runtime-id", value);
  return metadata;
}

describe("RoleTokenVerifier", () => {
  test("a token Go signed with a seed verifies under its public key and equals the token signed here with that seed", () => {
    const verifier = new RoleTokenVerifier(GoPublicKey);
    const here = roleKeysFromSeed(GoSeed);
    expect([verifier.roleOf(GoRuntimeToken), verifier.roleOf(GoAgentControllerToken), here.publicKey, here.token("runtime"), here.token("agent-controller")])
      .toEqual(["runtime", "agent-controller", GoPublicKey, GoRuntimeToken, GoAgentControllerToken]);
  });

  test("only a single signed runtime bearer with one runtime id reaches a listed method", () => {
    const verifier = new RoleTokenVerifier(testRoleKeys.publicKey);
    const runtime = testRoleKeys.token("runtime");
    const unauthenticated: RuntimeCallerResult = { ok: false, code: "Unauthenticated", message: "unauthenticated" };
    const denied: RuntimeCallerResult = { ok: false, code: "PermissionDenied", message: "permission denied" };
    const rows: ReadonlyArray<readonly [string, Metadata, string, RuntimeCallerResult]> = [
      ["no token", call([]), Method, unauthenticated],
      ["two tokens", call([`bearer ${runtime}`, `bearer ${runtime}`]), Method, unauthenticated],
      ["another scheme", call([`basic ${runtime}`]), Method, unauthenticated],
      ["an unsigned token", call(["bearer token"]), Method, unauthenticated],
      ["a runtime token signed by another key", call([`bearer ${generatedRoleKeys().token("runtime")}`]), Method, unauthenticated],
      ["a token over 512 bytes", call([`bearer ${testRoleKeys.token("r".repeat(400))}`]), Method, unauthenticated],
      ["another role", call([`bearer ${testRoleKeys.token("agent-controller")}`]), Method, denied],
      ["an unlisted method", call([`bearer ${runtime}`]), "/tetral.test.v1.TestService/Unlisted", denied],
      ["no runtime id", call([`bearer ${runtime}`], []), Method, unauthenticated],
      ["two runtime ids", call([`bearer ${runtime}`], ["runtime-1", "runtime-2"]), Method, unauthenticated],
      ["a runtime id with whitespace", call([`bearer ${runtime}`], ["runtime 1"]), Method, unauthenticated],
      ["a runtime id over 128 bytes", call([`bearer ${runtime}`], ["r".repeat(129)]), Method, unauthenticated],
      ["a runtime id of 128 bytes", call([`Bearer ${runtime}`], ["r".repeat(128)]), Method, { ok: true, runtimeId: "r".repeat(128) }],
      ["the runtime", call([`bearer ${runtime}`]), Method, { ok: true, runtimeId: "runtime-1" }],
    ];
    expect(rows.map(([name, metadata, method]) => [name, verifier.runtimeCaller(metadata, method, Methods)]))
      .toEqual(rows.map(([name, , , answer]) => [name, answer]));
  });

  test("a public key that is not an Ed25519 key is refused at construction", () => {
    expect(() => new RoleTokenVerifier("not-a-key")).toThrow("the role public key is not an Ed25519 public key");
  });

  test("a caller's metadata carries its token as one bearer authorization", () => {
    expect(roleMetadata("role-token").get("authorization")).toEqual(["bearer role-token"]);
  });
});
