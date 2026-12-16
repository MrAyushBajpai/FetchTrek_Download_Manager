import test from "node:test";
import assert from "node:assert/strict";
import {
  MAX_STREAMS_PER_TAB,
  findContentType,
  classifyStream,
  extractCanonicalUrl,
  extractLabelFromUrl,
  MediaRegistry,
  buildMediaDownloadPayload
} from "../media_sniffer.js";

test("findContentType locates header case-insensitively with fast path", () => {
  assert.equal(
    findContentType([
      { name: "Cache-Control", value: "no-cache" },
      { name: "Content-Type", value: "application/vnd.apple.mpegurl" }
    ]),
    "application/vnd.apple.mpegurl"
  );
  assert.equal(findContentType([{ name: "ETag", value: "\"abc\"" }]), null);
});

test("classifyStream detects HLS and DASH URLs and MIME types", () => {
  assert.equal(classifyStream("https://cdn.site/live/master.m3u8?token=abc").protocol, "hls");
  assert.equal(classifyStream("https://cdn.site/vod/stream.mpd#t=10").protocol, "dash");
  assert.equal(classifyStream("https://cdn.site/manifest", "application/x-mpegURL").protocol, "hls");
  assert.equal(classifyStream("https://cdn.site/manifest", "application/dash+xml").protocol, "dash");
  assert.equal(classifyStream("https://cdn.site/api/data.json", "application/json").isMedia, false);
});

test("extractCanonicalUrl strips fragments while preserving tokens", () => {
  assert.equal(
    extractCanonicalUrl("https://cdn.site/index.m3u8?sig=123#segment=4"),
    "https://cdn.site/index.m3u8?sig=123"
  );
  assert.equal(extractLabelFromUrl("https://cdn.site/path/1080p%20playlist.m3u8?k=1"), "1080p playlist.m3u8");
});

test("MediaRegistry deduplicates, scopes per tab, caps memory, and hydrates from storage.session", async () => {
  const sessionStore = new Map();
  const mockSessionStorage = {
    get: async (key) => ({ [key]: sessionStore.get(key) }),
    set: async (obj) => {
      for (const [k, v] of Object.entries(obj)) sessionStore.set(k, v);
    },
    remove: async (key) => {
      sessionStore.delete(key);
    }
  };

  const registry1 = new MediaRegistry(mockSessionStorage);
  assert.equal(registry1.addStream(1, { url: "https://a.com/master.m3u8?v=1#frag" }), true);
  assert.equal(registry1.addStream(1, { url: "https://a.com/master.m3u8?v=1#other" }), false);
  assert.equal(registry1.addStream(2, { url: "https://b.com/stream.mpd" }), true);
  await registry1.persistTab(1);

  // Simulated event-page wake-up in fresh MediaRegistry instance
  const registry2 = new MediaRegistry(mockSessionStorage);
  await registry2.hydrateTab(1);
  assert.equal(registry2.getStreamCount(1), 1);
  assert.equal(registry2.getStreams(1)[0].protocol, "hls");

  // Cap memory per tab
  for (let i = 0; i < MAX_STREAMS_PER_TAB + 5; i++) {
    registry2.addStream(3, { url: `https://c.com/${i}.m3u8`, timestamp: 1000 + i });
  }
  assert.equal(registry2.getStreamCount(3), MAX_STREAMS_PER_TAB);

  registry2.clearTab(1);
  await registry2.persistTab(1);
  assert.equal(sessionStore.has("ft_streams_1"), false);
});

test("buildMediaDownloadPayload matches fetchtrek-host BrowserRequest::InterceptDownload schema", () => {
  const payload = buildMediaDownloadPayload(
    { streamUrl: "https://cdn.site/master.m3u8", title: "live.m3u8" },
    {
      headers: { "User-Agent": "Firefox/140.0", Referer: "https://player.site/watch" },
      cookies: "sid=xyz",
      user_agent: "Firefox/140.0",
      referer: "https://player.site/watch"
    }
  );

  assert.equal(payload.action, "intercept_download");
  assert.equal(payload.url, "https://cdn.site/master.m3u8");
  assert.equal(payload.filename, "live.m3u8");
  assert.deepEqual(payload.headers, {
    "User-Agent": "Firefox/140.0",
    Referer: "https://player.site/watch"
  });
  assert.equal(payload.cookies, "sid=xyz");
  assert.equal(payload.connections, 4);
});
