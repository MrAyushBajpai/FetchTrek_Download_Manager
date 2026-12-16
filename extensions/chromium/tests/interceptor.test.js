import { test } from "node:test";
import assert from "node:assert/strict";
import { shouldIntercept, extractDownloadMetadata, handleDownloadCreated } from "../interceptor.js";
import { DEFAULT_SETTINGS } from "../storage.js";

test("shouldIntercept returns true for standard HTTP/HTTPS URLs", () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  const item = {
    id: 1,
    url: "https://example.com/releases/archive.zip",
    filename: "archive.zip",
    totalBytes: 50_000_000
  };
  assert.equal(shouldIntercept(item, settings), true);
});

test("shouldIntercept strictly rejects blob: and data: schemes", () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  const blobItem = {
    id: 2,
    url: "blob:https://example.com/39a67e42-1234-4567-89ab-cdef01234567",
    filename: "export.csv"
  };
  const dataItem = {
    id: 3,
    url: "data:application/pdf;base64,JVBERi0xLjQK...",
    filename: "invoice.pdf"
  };
  assert.equal(shouldIntercept(blobItem, settings), false);
  assert.equal(shouldIntercept(dataItem, settings), false);
});

test("shouldIntercept respects master enabled: false toggle", () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: false };
  const item = {
    id: 4,
    url: "https://example.com/game.iso",
    filename: "game.iso",
    totalBytes: 1_000_000_000
  };
  assert.equal(shouldIntercept(item, settings), false);
});

test("shouldIntercept rejects files below min_file_size_bytes", () => {
  const settings = {
    ...DEFAULT_SETTINGS,
    enabled: true,
    min_file_size_bytes: 10_000_000 // 10 MB
  };
  const smallItem = {
    id: 5,
    url: "https://example.com/small.png",
    filename: "small.png",
    totalBytes: 500_000 // 500 KB < 10 MB
  };
  const largeItem = {
    id: 6,
    url: "https://example.com/large.zip",
    filename: "large.zip",
    totalBytes: 50_000_000 // 50 MB >= 10 MB
  };
  assert.equal(shouldIntercept(smallItem, settings), false);
  assert.equal(shouldIntercept(largeItem, settings), true);
});

test("shouldIntercept rejects blacklisted file extensions", () => {
  const settings = {
    ...DEFAULT_SETTINGS,
    enabled: true
  };
  const crxItem = {
    id: 7,
    url: "https://clients2.google.com/service/update2/crx",
    filename: "extension.crx"
  };
  const xpiItem = {
    id: 8,
    url: "https://addons.mozilla.org/firefox/downloads/file/addon.xpi",
    filename: "addon.xpi"
  };
  const torrentItem = {
    id: 9,
    url: "https://example.com/distro.torrent",
    filename: "distro.torrent"
  };
  const zipItem = {
    id: 10,
    url: "https://example.com/package.zip",
    filename: "package.zip"
  };
  assert.equal(shouldIntercept(crxItem, settings), false);
  assert.equal(shouldIntercept(xpiItem, settings), false);
  assert.equal(shouldIntercept(torrentItem, settings), true);
  assert.equal(shouldIntercept(zipItem, settings), true);
});

test("shouldIntercept rejects blacklisted domains", () => {
  const settings = {
    ...DEFAULT_SETTINGS,
    enabled: true,
    blacklist_domains: ["internal.corp", "blocked.com"]
  };
  const blockedItem = {
    id: 10,
    url: "https://sub.internal.corp/data.bin",
    filename: "data.bin"
  };
  const allowedItem = {
    id: 11,
    url: "https://cdn.example.org/data.bin",
    filename: "data.bin"
  };
  assert.equal(shouldIntercept(blockedItem, settings), false);
  assert.equal(shouldIntercept(allowedItem, settings), true);
});

test("extractDownloadMetadata correctly extracts filename, url, referrer and size", () => {
  const item = {
    id: 12,
    url: "https://example.com/redirect?id=42",
    finalUrl: "https://example.com/releases/ubuntu-24.04.iso",
    filename: "C:\\Users\\User\\Downloads\\ubuntu-24.04.iso",
    totalBytes: 4_500_000_000,
    referrer: "https://releases.ubuntu.com/"
  };
  const meta = extractDownloadMetadata(item);
  assert.equal(meta.url, "https://example.com/releases/ubuntu-24.04.iso");
  assert.equal(meta.filename, "ubuntu-24.04.iso");
  assert.equal(meta.totalBytes, 4_500_000_000);
  assert.equal(meta.referrer, "https://releases.ubuntu.com/");
});

test("test_browser_interception_resumes_on_host_failure", async () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  const item = {
    id: 99,
    url: "https://example.com/archive.zip",
    filename: "archive.zip",
    totalBytes: 5_000_000
  };

  const calls = {
    paused: [],
    resumed: [],
    cancelled: [],
    erased: [],
    notifications: []
  };

  const actions = {
    pause: async (id) => { calls.paused.push(id); },
    resume: async (id) => { calls.resumed.push(id); },
    cancel: async (id) => { calls.cancelled.push(id); },
    erase: async (query) => { calls.erased.push(query); },
    notifyUser: (title, msg) => { calls.notifications.push({ title, msg }); },
    sendToHost: async () => { throw new Error("Connection refused (host offline)"); }
  };

  const result = await handleDownloadCreated(item, settings, actions);

  assert.equal(result, false);
  assert.deepEqual(calls.paused, [99]);
  assert.deepEqual(calls.resumed, [99]);
  assert.deepEqual(calls.cancelled, []);
  assert.deepEqual(calls.erased, []);
  assert.equal(calls.notifications.length, 1);
  assert.equal(calls.notifications[0].title, "FetchTrek Unavailable");
});

test("test_browser_interception_cancels_on_host_success", async () => {
  const settings = { ...DEFAULT_SETTINGS, enabled: true };
  const item = {
    id: 100,
    url: "https://example.com/archive.zip",
    filename: "archive.zip",
    totalBytes: 5_000_000
  };

  const calls = {
    paused: [],
    resumed: [],
    cancelled: [],
    erased: [],
    notifications: []
  };

  const actions = {
    pause: async (id) => { calls.paused.push(id); },
    resume: async (id) => { calls.resumed.push(id); },
    cancel: async (id) => { calls.cancelled.push(id); },
    erase: async (query) => { calls.erased.push(query); },
    notifyUser: (title, msg) => { calls.notifications.push({ title, msg }); },
    sendToHost: async () => ({ status: "ok", task_id: 42 })
  };

  const result = await handleDownloadCreated(item, settings, actions);

  assert.equal(result, true);
  assert.deepEqual(calls.paused, [100]);
  assert.deepEqual(calls.cancelled, [100]);
  assert.deepEqual(calls.erased, [{ id: 100 }]);
  assert.deepEqual(calls.resumed, []);
  assert.equal(calls.notifications.length, 0);
});
