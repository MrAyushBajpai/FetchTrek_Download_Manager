export const MAX_STREAMS_PER_TAB = 50;
const SESSION_KEY_PREFIX = "ft_streams_";

const HLS_MIME_SUBSTRINGS = [
  "application/vnd.apple.mpegurl",
  "application/x-mpegurl",
  "audio/x-mpegurl",
  "video/mp2t"
];

const DASH_MIME_SUBSTRINGS = [
  "application/dash+xml",
  "video/vnd.mpeg.dash.mpd"
];

/**
 * Extracts Content-Type without allocating lowercase strings for unrelated headers.
 *
 * @param {Array<{ name?: string, value?: string }>} headers
 * @returns {string|null}
 */
export function findContentType(headers) {
  if (!Array.isArray(headers)) return null;
  for (let i = 0; i < headers.length; i++) {
    const h = headers[i];
    if (h?.name && h.name.length === 12 && h.name.toLowerCase() === "content-type") {
      return h.value || null;
    }
  }
  return null;
}

/**
 * Classifies whether a URL or response MIME type represents an HLS or DASH stream.
 *
 * @param {string} url
 * @param {string|null} [mimeType]
 * @returns {{ isMedia: boolean, protocol: 'hls'|'dash'|null, mimeType: string|null }}
 */
export function classifyStream(url, mimeType = null) {
  if (!url || typeof url !== "string") {
    return { isMedia: false, protocol: null, mimeType: null };
  }

  const urlLower = url.toLowerCase();
  const qIdx = urlLower.indexOf("?");
  const hIdx = urlLower.indexOf("#");
  const endIdx = qIdx >= 0 && hIdx >= 0 ? Math.min(qIdx, hIdx) : qIdx >= 0 ? qIdx : hIdx;
  const urlPath = endIdx >= 0 ? urlLower.slice(0, endIdx) : urlLower;

  if (urlPath.endsWith(".m3u8")) {
    return { isMedia: true, protocol: "hls", mimeType: mimeType || "application/vnd.apple.mpegurl" };
  }
  if (urlPath.endsWith(".mpd")) {
    return { isMedia: true, protocol: "dash", mimeType: mimeType || "application/dash+xml" };
  }

  if (mimeType) {
    const mimeLower = mimeType.toLowerCase().trim();
    for (let i = 0; i < HLS_MIME_SUBSTRINGS.length; i++) {
      if (mimeLower.includes(HLS_MIME_SUBSTRINGS[i])) {
        return { isMedia: true, protocol: "hls", mimeType };
      }
    }
    for (let i = 0; i < DASH_MIME_SUBSTRINGS.length; i++) {
      if (mimeLower.includes(DASH_MIME_SUBSTRINGS[i])) {
        return { isMedia: true, protocol: "dash", mimeType };
      }
    }
  }

  return { isMedia: false, protocol: null, mimeType: null };
}

export function extractCanonicalUrl(rawUrl) {
  if (!rawUrl || typeof rawUrl !== "string") return "";
  const hashIdx = rawUrl.indexOf("#");
  return hashIdx >= 0 ? rawUrl.slice(0, hashIdx) : rawUrl;
}

export function extractLabelFromUrl(streamUrl) {
  try {
    const parsed = new URL(streamUrl);
    const parts = parsed.pathname.split("/").filter(Boolean);
    return decodeURIComponent(parts[parts.length - 1] || parsed.hostname);
  } catch {
    return streamUrl;
  }
}

/**
 * Tab-scoped stream registry with optional browser.storage.session backing
 * so detected streams persist across MV3 event-page suspensions with zero disk I/O.
 */
export class MediaRegistry {
  constructor(sessionStorage = null) {
    /** @type {Map<number, Map<string, object>>} */
    this.tabStreams = new Map();
    this.sessionStorage = sessionStorage;
  }

  async hydrateTab(tabId) {
    if (typeof tabId !== "number" || tabId < 0 || this.tabStreams.has(tabId)) return;
    if (!this.sessionStorage?.get) return;

    const key = SESSION_KEY_PREFIX + tabId;
    const result = await this.sessionStorage.get(key);
    const stored = result?.[key];
    if (Array.isArray(stored) && stored.length > 0 && !this.tabStreams.has(tabId)) {
      const map = new Map();
      for (const item of stored) {
        if (item?.streamUrl) map.set(item.streamUrl, item);
      }
      if (map.size > 0) this.tabStreams.set(tabId, map);
    }
  }

  async persistTab(tabId) {
    if (!this.sessionStorage) return;
    const key = SESSION_KEY_PREFIX + tabId;
    const tabMap = this.tabStreams.get(tabId);
    if (!tabMap || tabMap.size === 0) {
      await this.sessionStorage.remove?.(key);
    } else {
      await this.sessionStorage.set?.({ [key]: Array.from(tabMap.values()) });
    }
  }

  /**
   * Records a stream for a tab if new.
   *
   * @param {number} tabId
   * @param {{ url: string, mimeType?: string|null, title?: string|null, timestamp?: number }} details
   * @returns {boolean}
   */
  addStream(tabId, details) {
    if (typeof tabId !== "number" || tabId < 0 || !details?.url) {
      return false;
    }

    const canonicalUrl = extractCanonicalUrl(details.url);
    const classification = classifyStream(canonicalUrl, details.mimeType);
    if (!classification.isMedia) {
      return false;
    }

    let tabMap = this.tabStreams.get(tabId);
    if (!tabMap) {
      tabMap = new Map();
      this.tabStreams.set(tabId, tabMap);
    }

    if (tabMap.has(canonicalUrl)) {
      return false;
    }

    // Bound per-tab memory on long-lived streaming sessions
    if (tabMap.size >= MAX_STREAMS_PER_TAB) {
      const oldestKey = tabMap.keys().next().value;
      if (oldestKey !== undefined) tabMap.delete(oldestKey);
    }

    tabMap.set(canonicalUrl, {
      streamUrl: canonicalUrl,
      protocol: classification.protocol,
      mimeType: details.mimeType || classification.mimeType || "",
      title: details.title || extractLabelFromUrl(canonicalUrl),
      timestamp: details.timestamp || Date.now()
    });
    return true;
  }

  getStreams(tabId) {
    const tabMap = this.tabStreams.get(tabId);
    if (!tabMap || tabMap.size === 0) return [];
    return Array.from(tabMap.values()).sort((a, b) => b.timestamp - a.timestamp);
  }

  clearTab(tabId) {
    this.tabStreams.delete(tabId);
  }

  getStreamCount(tabId) {
    return this.tabStreams.get(tabId)?.size || 0;
  }
}

export function updateBadge(tabId, count, api = globalThis.browser) {
  if (!api?.action?.setBadgeText) return;
  if (count > 0) {
    api.action.setBadgeText({ tabId, text: String(count) });
    api.action.setBadgeBackgroundColor?.({ tabId, color: "#2563EB" });
  } else {
    api.action.setBadgeText({ tabId, text: "" });
  }
}

/**
 * Builds an `intercept_download` payload matching fetchtrek-host's BrowserRequest contract.
 *
 * @param {{ streamUrl: string, title?: string|null }} stream
 * @param {{ headers?: Record<string, string>|null, cookies?: string|null, user_agent?: string|null, referer?: string|null }} session
 * @returns {object}
 */
export function buildMediaDownloadPayload(stream, session) {
  return {
    action: "intercept_download",
    url: stream.streamUrl,
    filename: stream.title || null,
    destination_path: null,
    headers: session?.headers || null,
    cookies: session?.cookies || null,
    user_agent: session?.user_agent || null,
    referer: session?.referer || null,
    connections: 4
  };
}
