import test from "node:test";
import assert from "node:assert/strict";
import {
  shouldIntercept,
  extractDownloadMetadata,
  handleDownloadCreated
} from "../interceptor.js";
import { DEFAULT_SETTINGS, getSettings, resetSettingsCache, onSettingsChanged } from "../storage.js";
import { sendToHost, checkHostHealth } from "../native_client.js";

test("shouldIntercept accepts HTTP/HTTPS and rejects non-network schemes", () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  assert.equal(shouldIntercept({ url: "https://example.com/archive.zip" }, settings), true);
  assert.equal(shouldIntercept({ url: "http://example.com/archive.iso" }, settings), true);
  assert.equal(shouldIntercept({ url: "blob:https://example.com/1234" }, settings), false);
  assert.equal(shouldIntercept({ url: "data:text/plain;base64,SGVsbG8=" }, settings), false);
  assert.equal(shouldIntercept({ url: "about:blank" }, settings), false);
  assert.equal(shouldIntercept({ url: "moz-extension://uuid/page.html" }, settings), false);
});

test("shouldIntercept respects min_file_size_bytes, domain blacklist, and extension blacklist", () => {
  const settings = {
    ...DEFAULT_SETTINGS,
    enabled: true,
    min_file_size_bytes: 10_000_000,
    blacklist_domains: ["internal.corp"]
  };

  assert.equal(
    shouldIntercept({ url: "https://example.com/small.zip", totalBytes: 500_000 }, settings),
    false
  );
  assert.equal(
    shouldIntercept({ url: "https://sub.internal.corp/big.iso", totalBytes: 50_000_000 }, settings),
    false
  );
  assert.equal(
    shouldIntercept({ url: "https://addons.mozilla.org/addon.xpi", totalBytes: 50_000_000 }, settings),
    false
  );
  assert.equal(
    shouldIntercept({ url: "https://clients2.google.com/ext.crx", totalBytes: 50_000_000 }, settings),
    false
  );
  assert.equal(
    shouldIntercept({ url: "https://example.com/distro.torrent", totalBytes: 50_000_000 }, settings),
    true
  );
  assert.equal(
    shouldIntercept({ url: "https://example.com/ubuntu.iso", totalBytes: 50_000_000 }, settings),
    true
  );
});

test("extractDownloadMetadata extracts finalUrl, basename filename, and referrer", () => {
  const meta = extractDownloadMetadata({
    url: "https://example.com/redirect?id=1",
    finalUrl: "https://cdn.example.com/files/archive%20v1.zip",
    filename: "",
    referrer: "https://example.com/download",
    totalBytes: 2048
  });

  assert.equal(meta.url, "https://cdn.example.com/files/archive%20v1.zip");
  assert.equal(meta.filename, "archive v1.zip");
  assert.equal(meta.totalBytes, 2048);
  assert.equal(meta.referrer, "https://example.com/download");
});

test("handleDownloadCreated cancels on host success and resumes on host failure", async () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  const item = { id: 11, url: "https://example.com/big.bin", totalBytes: 1_000_000 };

  const okEvents = [];
  const ok = await handleDownloadCreated(item, settings, {
    pause: async (id) => okEvents.push(["pause", id]),
    sendToHost: async () => ({ status: "ok", task_id: 1 }),
    cancel: async (id) => okEvents.push(["cancel", id]),
    erase: async (q) => okEvents.push(["erase", q.id]),
    resume: async (id) => okEvents.push(["resume", id])
  });
  assert.equal(ok, true);
  assert.deepEqual(okEvents, [["pause", 11], ["cancel", 11], ["erase", 11]]);

  const failEvents = [];
  const fail = await handleDownloadCreated(item, settings, {
    pause: async (id) => failEvents.push(["pause", id]),
    sendToHost: async () => {
      throw new Error("Host offline");
    },
    cancel: async (id) => failEvents.push(["cancel", id]),
    resume: async (id) => failEvents.push(["resume", id]),
    notifyUser: (title) => failEvents.push(["notify", title])
  });
  assert.equal(fail, false);
  assert.deepEqual(failEvents, [["pause", 11], ["resume", 11], ["notify", "FetchTrek Unavailable"]]);
});

test("storage cache avoids duplicate storage.local reads and updates on onChanged", async () => {
  resetSettingsCache();
  let getCalls = 0;
  let changeListener = null;

  const mockBrowser = {
    storage: {
      local: {
        get: async (defaults) => {
          getCalls++;
          return { ...defaults, min_file_size_bytes: 5_242_880 };
        }
      },
      onChanged: {
        addListener: (fn) => {
          changeListener = fn;
        }
      }
    }
  };

  onSettingsChanged(null, mockBrowser);
  const first = await getSettings(mockBrowser);
  const second = await getSettings(mockBrowser);
  assert.equal(getCalls, 1);
  assert.equal(first.min_file_size_bytes, 5_242_880);
  assert.equal(second.min_file_size_bytes, 5_242_880);

  changeListener({ enabled: { newValue: false } }, "local");
  const third = await getSettings(mockBrowser);
  assert.equal(getCalls, 1);
  assert.equal(third.enabled, false);
  resetSettingsCache();
});

test("native_client uses Promise sendNativeMessage and validates health response", async () => {
  const mockBrowser = {
    runtime: {
      sendNativeMessage: async (host, msg) => {
        assert.equal(host, "com.fetchtrek.downloadmanager");
        if (msg.action === "ping") {
          return { status: "ok", action: "pong", version: "0.1.0" };
        }
        return { status: "error", message: "Rejected" };
      }
    }
  };

  const health = await checkHostHealth(mockBrowser);
  assert.deepEqual(health, { online: true, version: "0.1.0" });

  await assert.rejects(() => sendToHost({ action: "bad" }, mockBrowser), /Rejected/);
});
