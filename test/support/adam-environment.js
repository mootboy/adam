import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { parse, stringify } from "yaml";

export function isolatedAdamEnvironment(root, inherited = process.env) {
  const environment = { ...inherited,
    XDG_CONFIG_HOME: root,
    XDG_STATE_HOME: path.join(root, "state"),
    XDG_DATA_HOME: path.join(root, "data"),
    PI_CODING_AGENT_DIR: path.join(root, "pi"),
    ADAM_MEMORY_SOURCE_WAIT_MS: "600000",
  };
  for (const key of Object.keys(environment)) {
    if (key.startsWith("ADAM_NEO4J_")) delete environment[key];
  }
  return environment;
}

// Allocate identity independently, before any subprocess can initialize Neo4j.
// Never learn teardown authorization from state created by the worker under test.
export async function seedTestIdentity(environment) {
  const userUuid = randomUUID();
  const directory = path.join(environment.XDG_CONFIG_HOME, "adam");
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const payload = stringify({ version: 1, "user-uuid": userUuid });
  await writeFile(path.join(directory, "config.yaml"), payload, { flag: "wx", mode: 0o600 });
  return userUuid;
}

export async function assertTestIdentity(environment, expectedUuid) {
  const state = parse(await readFile(path.join(environment.XDG_CONFIG_HOME, "adam", "config.yaml"), "utf8"));
  assert.equal(state["user-uuid"], expectedUuid, "test process must retain its independently seeded identity");
}
