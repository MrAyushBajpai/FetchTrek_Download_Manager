/**
 * Evaluates whether a download item should be intercepted by FetchTrek.
 *
 * @param {object} downloadItem
 * @param {object} settings
 * @returns {boolean}
 */
export function shouldIntercept(downloadItem, settings) {
  if (!settings || settings.enabled === false || !downloadItem) {
    return false;
  }

  const finalUrl = downloadItem.finalUrl || downloadItem.url || "";
  let parsed;
  try {
    parsed = new URL(finalUrl);
  } catch {
    return false;
  }

  // Only intercept HTTP(S) downloads; reject blob:, data:, about:, moz-extension:, ftp:, etc.
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return false;
  }

  const minBytes = Number(settings.min_file_size_bytes) || 0;
  if (
    minBytes > 0 &&
    typeof downloadItem.totalBytes === "number" &&
    downloadItem.totalBytes > 0 &&
    downloadItem.totalBytes < minBytes
  ) {
    return false;
  }

  const hostname = parsed.hostname.toLowerCase();
  if (Array.isArray(settings.blacklist_domains)) {
    for (const domain of settings.blacklist_domains) {
      const d = domain.trim().toLowerCase();
      if (d && (hostname === d || hostname.endsWith("." + d))) {
        return false;
      }
    }
  }

  if (Array.isArray(settings.blacklist_extensions) && settings.blacklist_extensions.length > 0) {
    const baseFilename = (downloadItem.filename || "").toLowerCase().split(/[\\/]/).pop() || "";
    const urlPath = parsed.pathname.toLowerCase();
    for (const ext of settings.blacklist_extensions) {
      const e = ext.trim().toLowerCase();
      if (e && (baseFilename.endsWith(e) || urlPath.endsWith(e))) {
        return false;
      }
    }
  }

  return true;
}

/**
 * Extracts normalized metadata for native messaging dispatch.
 *
 * @param {object} downloadItem
 * @returns {{ url: string, filename: string|null, totalBytes: number|null, referrer: string }}
 */
export function extractDownloadMetadata(downloadItem) {
  if (!downloadItem) {
    return { url: "", filename: null, totalBytes: null, referrer: "" };
  }

  const url = downloadItem.finalUrl || downloadItem.url || "";
  let filename = downloadItem.filename ? downloadItem.filename.split(/[\\/]/).pop() || null : null;

  if (!filename && url) {
    try {
      const base = new URL(url).pathname.split("/").pop();
      if (base) filename = decodeURIComponent(base);
    } catch {
      // Ignore malformed URLs
    }
  }

  const totalBytes =
    typeof downloadItem.totalBytes === "number" && downloadItem.totalBytes > 0
      ? downloadItem.totalBytes
      : null;

  return {
    url,
    filename,
    totalBytes,
    referrer: downloadItem.referrer || ""
  };
}

/**
 * Safely hands off a browser download to the native host, resuming in-browser on failure.
 *
 * @param {object} item
 * @param {object} settings
 * @param {object} actions
 * @returns {Promise<boolean>}
 */
export async function handleDownloadCreated(item, settings, actions = {}) {
  if (!shouldIntercept(item, settings)) {
    return false;
  }

  const { pause, cancel, erase, resume, notifyUser, sendToHost, buildPayload } = actions;

  try {
    if (pause) await pause(item.id);
  } catch (pauseErr) {
    console.warn("[FetchTrek] Pause error (non-fatal):", pauseErr);
  }

  let success = false;
  try {
    const payload = buildPayload ? await buildPayload(item) : item;
    const response = sendToHost ? await sendToHost(payload) : null;
    if (response && (response.status === "ok" || response.success === true)) {
      success = true;
    }
  } catch {
    // Handled via fallback resume below
  }

  if (success) {
    try {
      if (cancel) await cancel(item.id);
      if (erase) await erase({ id: item.id });
    } catch (cancelErr) {
      console.warn("[FetchTrek] Non-fatal cancel/erase error:", cancelErr);
    }
    return true;
  }

  try {
    if (resume) await resume(item.id);
  } catch (resumeErr) {
    console.error("[FetchTrek] Failed to resume download in browser:", resumeErr);
  }

  if (notifyUser) {
    notifyUser(
      "FetchTrek Unavailable",
      "FetchTrek unavailable; download continuing in browser."
    );
  }
  return false;
}
