import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function extractOllamaMobilePatchScript(startGateway) {
  const fnMatch = startGateway.match(
    /patch_openclaw_ollama_mobile_defaults\(\)\s*\{[\s\S]*?<<'NODE'\n([\s\S]*?)\nNODE\n\}/,
  );
  assert.ok(fnMatch, "patch_openclaw_ollama_mobile_defaults heredoc must exist");
  return fnMatch[1];
}

test("start-gateway caps local Ollama context without replacing the default model", () => {
  const startGateway = fs.readFileSync(path.join(root, "bootstrap/start-gateway.sh"), "utf8");
  const script = extractOllamaMobilePatchScript(startGateway);

  const patchCallIndex = startGateway.indexOf("\n  patch_openclaw_ollama_mobile_defaults\n");
  const reconcileCallIndex = startGateway.indexOf("\n  reconcile_product_plugin_paths\n");
  assert.ok(patchCallIndex > 0, "patch_openclaw_ollama_mobile_defaults must be invoked");
  assert.ok(reconcileCallIndex > 0, "reconcile_product_plugin_paths must be invoked");
  assert.ok(
    patchCallIndex < reconcileCallIndex,
    "Ollama mobile defaults patch must run before reconcile_product_plugin_paths",
  );

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "claw-ollama-mobile-patch-"));
  try {
    const defaultsPath = path.join(tmpDir, "defaults-DS-fC1eu.mjs");
    fs.writeFileSync(
      defaultsPath,
      [
        'const OLLAMA_DEFAULT_MODEL = "gemma4";',
        "const OLLAMA_DEFAULT_CONTEXT_WINDOW = 128e3;",
        "const OLLAMA_LOCAL_CONTEXT_TOKENS = 32768;",
        "const OLLAMA_DEFAULT_MAX_TOKENS = 8192;",
        "",
      ].join("\n"),
      "utf8",
    );

    const expectedDefaults = [
      'const OLLAMA_DEFAULT_MODEL = "gemma4";',
      "const OLLAMA_DEFAULT_CONTEXT_WINDOW = 128e3;",
      "const OLLAMA_LOCAL_CONTEXT_TOKENS = 8192;",
      "const OLLAMA_DEFAULT_MAX_TOKENS = 4096;",
      "",
    ].join("\n");

    execFileSync(process.execPath, ["-", tmpDir], {
      input: script,
      stdio: ["pipe", "pipe", "pipe"],
    });
    assert.equal(fs.readFileSync(defaultsPath, "utf8"), expectedDefaults);
    assert.deepEqual(fs.readdirSync(tmpDir), ["defaults-DS-fC1eu.mjs"]);

    // Running a second time must be idempotent and leave no temp files behind.
    execFileSync(process.execPath, ["-", tmpDir], {
      input: script,
      stdio: ["pipe", "pipe", "pipe"],
    });
    assert.equal(fs.readFileSync(defaultsPath, "utf8"), expectedDefaults);
    assert.deepEqual(fs.readdirSync(tmpDir), ["defaults-DS-fC1eu.mjs"]);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("start-gateway launches local ollama serve with mobile low-memory KV cache settings and closed lock fd", () => {
  const startGateway = fs.readFileSync(path.join(root, "bootstrap/start-gateway.sh"), "utf8");
  assert.match(startGateway, /OLLAMA_FLASH_ATTENTION="1"/);
  assert.match(startGateway, /OLLAMA_KV_CACHE_TYPE="q8_0"/);
  assert.match(startGateway, /OLLAMA_CONTEXT_LENGTH="8192"/);
  assert.match(startGateway, /OLLAMA_NUM_PARALLEL="1"/);
  assert.match(startGateway, /OLLAMA_MAX_LOADED_MODELS="1"/);
  assert.match(startGateway, /nohup "\$ollama_bin" serve 9>&-/);
});
