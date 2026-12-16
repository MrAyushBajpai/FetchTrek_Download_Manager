export const DEFAULT_SETTINGS = Object.freeze({
  enabled: true,
  floating_grabber_enabled: true,
  min_file_size_bytes: 0,
  blacklist_extensions: [".crx", ".xpi"],
  blacklist_domains: []
});

let cachedSettings = null;

function getStorageApi(api = globalThis.browser) {
  return api?.storage || null;
}

export function resetSettingsCache() {
  cachedSettings = null;
}

/**
 * Retrieves extension settings with an in-memory cache invalidated by storage.onChanged.
 *
 * @param {object} [api]
 * @returns {Promise<typeof DEFAULT_SETTINGS>}
 */
export async function getSettings(api = globalThis.browser) {
  if (cachedSettings) {
    return cachedSettings;
  }

  const storage = getStorageApi(api);
  if (storage?.local?.get) {
    const items = await storage.local.get(DEFAULT_SETTINGS);
    cachedSettings = { ...DEFAULT_SETTINGS, ...items };
    return cachedSettings;
  }

  return { ...DEFAULT_SETTINGS };
}

/**
 * Updates stored settings and refreshes the local cache.
 *
 * @param {Partial<typeof DEFAULT_SETTINGS>} partial
 * @param {object} [api]
 * @returns {Promise<void>}
 */
export async function updateSettings(partial, api = globalThis.browser) {
  const storage = getStorageApi(api);
  if (storage?.local?.set) {
    await storage.local.set(partial);
  }
  if (cachedSettings) {
    cachedSettings = { ...cachedSettings, ...partial };
  }
}

/**
 * Registers cache invalidation and optional listener on local storage changes.
 *
 * @param {(changes: Record<string, { oldValue?: unknown, newValue?: unknown }>) => void} [callback]
 * @param {object} [api]
 */
export function onSettingsChanged(callback, api = globalThis.browser) {
  const storage = getStorageApi(api);
  if (!storage?.onChanged?.addListener) return;

  storage.onChanged.addListener((changes, areaName) => {
    if (areaName !== "local") return;
    if (cachedSettings) {
      for (const [key, entry] of Object.entries(changes)) {
        if (entry && "newValue" in entry) {
          cachedSettings[key] = entry.newValue;
        }
      }
    }
    if (callback) callback(changes);
  });
}
