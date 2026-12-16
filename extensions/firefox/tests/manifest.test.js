import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const extDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

test("Firefox manifest follows MV3 best practices and zero-idle-injection constraints", () => {
  const manifest = JSON.parse(fs.readFileSync(path.join(extDir, "manifest.json"), "utf8"));

  assert.equal(manifest.manifest_version, 3);
  assert.equal(manifest.browser_specific_settings?.gecko?.id, "fetchtrek@fetchtrek.org");
  assert.deepEqual(
    manifest.browser_specific_settings?.gecko?.data_collection_permissions,
    { required: ["none"] }
  );

  // Event page via background.scripts (no service_worker)
  assert.deepEqual(manifest.background?.scripts, ["background.js"]);
  assert.equal(manifest.background?.type, "module");
  assert.equal(manifest.background?.service_worker, undefined);

  // Zero eager content scripts injected into every webpage
  assert.equal(manifest.content_scripts, undefined);
  assert.deepEqual(manifest.host_permissions, ["http://*/*", "https://*/*"]);
  assert.ok(manifest.permissions.includes("scripting"));
});

test("Extension JS avoids innerHTML and eval/Function sinks for AMO review hygiene", () => {
  const jsFiles = fs.readdirSync(extDir).filter((f) => f.endsWith(".js"));
  assert.ok(jsFiles.length >= 6);

  for (const file of jsFiles) {
    const content = fs.readFileSync(path.join(extDir, file), "utf8");
    assert.equal(/\binnerHTML\b/.test(content), false, `${file} must not use innerHTML`);
    assert.equal(/\bouterHTML\b/.test(content), false, `${file} must not use outerHTML`);
    assert.equal(/\beval\s*\(/.test(content), false, `${file} must not use eval()`);
    assert.equal(/\bnew\s+Function\b/.test(content), false, `${file} must not use new Function()`);
    assert.equal(/\bsetInterval\s*\(/.test(content), false, `${file} must not poll with setInterval()`);
  }
});
