export const NATIVE_HOST_NAME = "com.fetchtrek.downloadmanager";
export const NATIVE_TIMEOUT_MS = 5000;

/**
 * Sends a single-shot native message to the FetchTrek host over Firefox's Promise API.
 *
 * @param {object} message
 * @param {object} [api]
 * @returns {Promise<object>}
 */
export async function sendToHost(message, api = globalThis.browser) {
  if (!api?.runtime?.sendNativeMessage) {
    throw new Error("Firefox Native Messaging API unavailable in this context");
  }

  let timer;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`Native messaging request timed out after ${NATIVE_TIMEOUT_MS}ms`));
    }, NATIVE_TIMEOUT_MS);
  });

  try {
    const response = await Promise.race([
      api.runtime.sendNativeMessage(NATIVE_HOST_NAME, message),
      timeoutPromise
    ]);

    if (!response) {
      throw new Error("Native host disconnected without returning a response");
    }
    if (response.status === "error") {
      throw new Error(response.message || "Native host returned an error status");
    }
    return response;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Verifies connectivity to the native messaging host.
 *
 * @param {object} [api]
 * @returns {Promise<{ online: boolean, version?: string, error?: string }>}
 */
export async function checkHostHealth(api = globalThis.browser) {
  try {
    const response = await sendToHost({ action: "ping" }, api);
    if (response?.status === "ok" && response.action === "pong") {
      return { online: true, version: response.version || "0.1.0" };
    }
    return { online: false, error: "Unexpected ping response format" };
  } catch (err) {
    return { online: false, error: err?.message || "Host unreachable" };
  }
}
