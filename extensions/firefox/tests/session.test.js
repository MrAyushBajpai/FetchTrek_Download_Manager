import test from "node:test";
import assert from "node:assert/strict";
import {
  formatCookies,
  filterValidCookies,
  harvestHeaders,
  buildSessionPayload
} from "../session.js";

test("formatCookies and filterValidCookies handle valid, expired, and session cookies", () => {
  const now = 1_700_000_000;
  const cookies = [
    { name: "session", value: "abc" },
    { name: "valid", value: "123", expirationDate: now + 60 },
    { name: "expired", value: "old", expirationDate: now - 10 }
  ];

  const valid = filterValidCookies(cookies, now);
  assert.equal(valid.length, 2);
  assert.equal(formatCookies(valid), "session=abc; valid=123");
  assert.equal(formatCookies([]), null);
});

test("harvestHeaders enforces HTTP(S) referer fallback priority", () => {
  const withTab = harvestHeaders({ referrer: "" }, { url: "https://site.example/page" });
  assert.equal(withTab.Referer, "https://site.example/page");
  assert.ok(withTab["User-Agent"].length > 0);

  const rejectBlob = harvestHeaders({ referrer: "blob:https://site.example/1" }, null);
  assert.equal(rejectBlob.Referer, undefined);
});

test("buildSessionPayload queries Firefox Promise cookies and tabs APIs", async () => {
  const mockBrowser = {
    cookies: {
      getAll: async ({ url }) => {
        assert.equal(url, "https://cdn.site/file.bin");
        return [{ name: "auth", value: "token" }];
      }
    },
    tabs: {
      get: async (tabId) => {
        assert.equal(tabId, 42);
        return { url: "https://origin.site/downloads" };
      }
    }
  };

  const session = await buildSessionPayload(
    { url: "https://cdn.site/file.bin", tabId: 42 },
    mockBrowser
  );

  assert.equal(session.cookies, "auth=token");
  assert.equal(session.referer, "https://origin.site/downloads");
  assert.equal(session.headers.Referer, "https://origin.site/downloads");
});
