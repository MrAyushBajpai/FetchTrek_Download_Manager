import { getSettings, onSettingsChanged } from "./storage.js";
import { shouldIntercept, extractDownloadMetadata, handleDownloadCreated } from "./interceptor.js";
import { sendToHost, checkHostHealth } from "./native_client.js";
import { buildSessionPayload } from "./session.js";
import {
  MediaRegistry,
  findContentType,
  classifyStream,
  updateBadge,
  buildMediaDownloadPayload
} from "./media_sniffer.js";

const api = globalThis.browser;
const mediaRegistry = new MediaRegistry(api?.storage?.session || null);
const injectedTabs = new Set();

// Keep settings cache synchronized while awake; no background timers.
onSettingsChanged(null, api);

function setBadge(text, color) {
  api?.action?.setBadgeText?.({ text });
  if (color) {
    api?.action?.setBadgeBackgroundColor?.({ color });
  }
}

function notifyUser(title, message) {
  api?.notifications?.create?.({
    type: "basic",
    iconUrl: "icons/icon48.png",
    title,
    message
  });
}

async function updateHostStatus() {
  const health = await checkHostHealth(api);
  setBadge(health.online ? "" : "!", health.online ? "#10B981" : "#EF4444");
}

async function ensureGrabberInjected(tabId) {
  if (injectedTabs.has(tabId) || !api?.scripting) return;
  try {
    const settings = await getSettings(api);
    if (settings.floating_grabber_enabled === false) return;

    await api.scripting.insertCSS({
      target: { tabId },
      files: ["grabber.css"]
    });
    await api.scripting.executeScript({
      target: { tabId },
      files: ["grabber.js"]
    });
    injectedTabs.add(tabId);
  } catch {
    // Restricted or closed tab; ignore cleanly
  }
}

if (api?.runtime?.onInstalled) {
  api.runtime.onInstalled.addListener(() => {
    updateHostStatus();
  });
}

// Passive HLS/DASH detection with zero content-script footprint on unrelated tabs.
if (api?.webRequest?.onHeadersReceived) {
  api.webRequest.onHeadersReceived.addListener(
    async (details) => {
      if (!details || details.tabId < 0) return;

      // Fast URL check first, then Content-Type check synchronously before touching storage/maps.
      const byUrl = classifyStream(details.url, null);
      let mimeType = byUrl.mimeType;
      if (!byUrl.isMedia) {
        mimeType = findContentType(details.responseHeaders);
        if (!mimeType || !classifyStream(details.url, mimeType).isMedia) return;
      }

      await mediaRegistry.hydrateTab(details.tabId);
      const isNew = mediaRegistry.addStream(details.tabId, {
        url: details.url,
        mimeType
      });

      if (!isNew) return;

      await mediaRegistry.persistTab(details.tabId);
      const streams = mediaRegistry.getStreams(details.tabId);
      updateBadge(details.tabId, streams.length, api);
      await ensureGrabberInjected(details.tabId);

      api.tabs.sendMessage(details.tabId, { action: "media_detected", streams }).catch(() => {});
    },
    { urls: ["http://*/*", "https://*/*"], types: ["xmlhttprequest", "media", "other"] },
    ["responseHeaders"]
  );
}

if (api?.tabs?.onRemoved) {
  api.tabs.onRemoved.addListener(async (tabId) => {
    injectedTabs.delete(tabId);
    mediaRegistry.clearTab(tabId);
    await mediaRegistry.persistTab(tabId);
  });
}

if (api?.tabs?.onUpdated) {
  api.tabs.onUpdated.addListener(async (tabId, changeInfo) => {
    if (changeInfo.status === "loading" && changeInfo.url) {
      injectedTabs.delete(tabId);
      mediaRegistry.clearTab(tabId);
      await mediaRegistry.persistTab(tabId);
      updateBadge(tabId, 0, api);
    }
  });
}

if (api?.runtime?.onMessage) {
  api.runtime.onMessage.addListener((message, sender) => {
    if (!message || typeof message.action !== "string") {
      return false;
    }

    if (message.action === "get_tab_media") {
      return (async () => {
        let tabId = typeof message.tabId === "number" ? message.tabId : sender.tab?.id;
        if (typeof tabId !== "number") {
          const tabs = await api.tabs.query({ active: true, currentWindow: true });
          tabId = tabs[0]?.id;
        }
        if (typeof tabId !== "number" || tabId < 0) {
          return { status: "ok", streams: [] };
        }
        await mediaRegistry.hydrateTab(tabId);
        return { status: "ok", streams: mediaRegistry.getStreams(tabId) };
      })();
    }

    if (message.action === "download_media_stream") {
      return (async () => {
        try {
          const streamUrl = message.streamUrl;
          const tabId = typeof message.tabId === "number" ? message.tabId : sender.tab?.id;
          const session = await buildSessionPayload(
            {
              url: streamUrl,
              tabId,
              tab: sender.tab || null,
              referrer: sender.tab?.url || message.referer || ""
            },
            api
          );

          const payload = buildMediaDownloadPayload(
            { streamUrl, title: message.filename },
            session
          );
          const response = await sendToHost(payload, api);

          notifyUser(
            "FetchTrek Ingestion",
            `Stream queued for download: ${message.filename || streamUrl}`
          );
          return { status: "ok", response };
        } catch (err) {
          const msg = err?.message || "Failed to route media stream to host";
          notifyUser("FetchTrek Error", msg);
          return { status: "error", message: msg };
        }
      })();
    }

    return false;
  });
}

if (api?.downloads?.onCreated) {
  api.downloads.onCreated.addListener(async (item) => {
    try {
      const settings = await getSettings(api);
      if (!shouldIntercept(item, settings)) return;

      const success = await handleDownloadCreated(item, settings, {
        pause: (id) => api.downloads.pause(id),
        cancel: (id) => api.downloads.cancel(id),
        erase: (query) => api.downloads.erase(query),
        resume: (id) => api.downloads.resume(id),
        notifyUser,
        sendToHost: (payload) => sendToHost(payload, api),
        buildPayload: async (dlItem) => {
          const meta = extractDownloadMetadata(dlItem);
          const session = await buildSessionPayload(dlItem, api);
          return {
            action: "intercept_download",
            url: meta.url,
            filename: meta.filename,
            destination_path: null,
            headers: session.headers,
            cookies: session.cookies,
            user_agent: session.user_agent,
            referer: session.referer,
            connections: 4
          };
        }
      });

      if (success) {
        setBadge("✓", "#10B981");
        setTimeout(() => setBadge("", "#10B981"), 3000);
      } else {
        setBadge("!", "#EF4444");
      }
    } catch (err) {
      console.error("[FetchTrek] Interception failure:", err);
      setBadge("!", "#EF4444");
      notifyUser(
        "FetchTrek Offline",
        err?.message || "Failed to communicate with FetchTrek desktop host."
      );
    }
  });
}
