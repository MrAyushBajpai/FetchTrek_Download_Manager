/**
 * Formats an array of cookie objects into an HTTP Cookie header string.
 *
 * @param {Array<{ name: string, value: string }>} cookieList
 * @returns {string|null}
 */
export function formatCookies(cookieList) {
  if (!Array.isArray(cookieList) || cookieList.length === 0) return null;
  const pairs = [];
  for (let i = 0; i < cookieList.length; i++) {
    const c = cookieList[i];
    if (c && typeof c.name === "string" && typeof c.value === "string") {
      pairs.push(`${c.name}=${c.value}`);
    }
  }
  return pairs.length > 0 ? pairs.join("; ") : null;
}

/**
 * Filters out expired cookies while retaining session cookies.
 *
 * @param {Array<{ expirationDate?: number }>} cookieList
 * @param {number} [nowSec]
 * @returns {Array<object>}
 */
export function filterValidCookies(cookieList, nowSec = Date.now() / 1000) {
  if (!Array.isArray(cookieList)) return [];
  return cookieList.filter((cookie) => {
    if (!cookie) return false;
    if (typeof cookie.expirationDate === "number" && cookie.expirationDate > 0) {
      return cookie.expirationDate >= nowSec;
    }
    return true;
  });
}

/**
 * Retrieves valid cookies for a URL using Firefox's Promise-based cookies API.
 *
 * @param {string} targetUrl
 * @param {object} [api]
 * @returns {Promise<string|null>}
 */
export async function harvestCookies(targetUrl, api = globalThis.browser) {
  if (!api?.cookies?.getAll || !targetUrl) return null;
  try {
    const cookies = await api.cookies.getAll({ url: targetUrl });
    return formatCookies(filterValidCookies(cookies));
  } catch {
    return null;
  }
}

/**
 * Builds HTTP headers matching browser environment and initiating tab referer.
 *
 * @param {object} [downloadItem]
 * @param {object|null} [tab]
 * @returns {Record<string, string>}
 */
export function harvestHeaders(downloadItem, tab = null) {
  const headers = {
    "User-Agent":
      typeof navigator !== "undefined" && navigator.userAgent
        ? navigator.userAgent
        : "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0",
    Accept: "*/*",
    "Accept-Language":
      typeof navigator !== "undefined" && navigator.language ? navigator.language : "en-US,en;q=0.9"
  };

  const referer =
    (downloadItem?.referrer && downloadItem.referrer.trim()) ||
    (tab?.url && tab.url.trim()) ||
    null;

  if (referer && (referer.startsWith("http://") || referer.startsWith("https://"))) {
    headers.Referer = referer;
  }

  return headers;
}

async function queryInitiatingTab(tabId, api = globalThis.browser) {
  if (!api?.tabs?.get || typeof tabId !== "number" || tabId < 0) return null;
  try {
    return (await api.tabs.get(tabId)) || null;
  } catch {
    return null;
  }
}

/**
 * Extracts cookies and headers for a download or stream URL.
 *
 * @param {object} downloadItem
 * @param {object} [api]
 * @returns {Promise<{ headers: Record<string, string>, cookies: string|null, user_agent: string|null, referer: string|null }>}
 */
export async function buildSessionPayload(downloadItem, api = globalThis.browser) {
  const targetUrl = (downloadItem && (downloadItem.finalUrl || downloadItem.url)) || "";
  const [tab, cookies] = await Promise.all([
    downloadItem?.tab ? Promise.resolve(downloadItem.tab) : queryInitiatingTab(downloadItem?.tabId, api),
    harvestCookies(targetUrl, api)
  ]);

  const headers = harvestHeaders(downloadItem, tab);
  return {
    headers,
    cookies,
    user_agent: headers["User-Agent"] || null,
    referer: headers.Referer || null
  };
}
