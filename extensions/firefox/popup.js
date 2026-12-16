import { getSettings, updateSettings } from "./storage.js";
import { checkHostHealth } from "./native_client.js";

const api = globalThis.browser;
const statusDot = document.getElementById("statusDot");
const statusText = document.getElementById("statusText");
const toggleInterception = document.getElementById("toggleInterception");
const toggleFloatingGrabber = document.getElementById("toggleFloatingGrabber");
const minSizeSelect = document.getElementById("minSizeSelect");
const btnCheckHost = document.getElementById("btnCheckHost");
const streamCounter = document.getElementById("streamCounter");
const streamList = document.getElementById("streamList");

async function refreshHostStatus() {
  if (!statusDot || !statusText) return;

  statusDot.className = "status-dot checking";
  statusText.textContent = "Checking host...";

  const health = await checkHostHealth(api);
  if (health.online) {
    statusDot.className = "status-dot online";
    statusText.textContent = `Native Host Connected (${health.version || "v0.1.0"})`;
  } else {
    statusDot.className = "status-dot offline";
    statusText.textContent = "Native Host Offline";
  }
}

async function refreshTabMedia() {
  if (!streamList || !api?.runtime?.sendMessage) return;

  let streams = [];
  try {
    const response = await api.runtime.sendMessage({ action: "get_tab_media" });
    streams = response?.streams || [];
  } catch {
    streams = [];
  }

  if (streamCounter) {
    streamCounter.textContent = String(streams.length);
  }

  if (streams.length === 0) {
    const empty = document.createElement("div");
    empty.className = "empty-stream-msg";
    empty.textContent = "No media streams detected on active tab";
    streamList.replaceChildren(empty);
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const stream of streams) {
    const item = document.createElement("div");
    item.className = "popup-stream-item";

    const info = document.createElement("div");
    info.className = "popup-stream-info";

    const pill = document.createElement("span");
    pill.className = `popup-stream-pill ${stream.protocol === "dash" ? "dash" : "hls"}`;
    pill.textContent = (stream.protocol || "hls").toUpperCase();

    const title = document.createElement("span");
    title.className = "popup-stream-title";
    title.title = stream.streamUrl;
    title.textContent = stream.title || stream.streamUrl;

    info.append(pill, title);

    const btn = document.createElement("button");
    btn.className = "popup-stream-btn";
    btn.textContent = "Download";

    btn.addEventListener("click", async () => {
      btn.disabled = true;
      btn.textContent = "...";
      try {
        const dlResponse = await api.runtime.sendMessage({
          action: "download_media_stream",
          streamUrl: stream.streamUrl,
          protocol: stream.protocol,
          filename: stream.title
        });

        if (dlResponse?.status === "ok") {
          btn.className = "popup-stream-btn success";
          btn.textContent = "✓ Ingesting";
          setTimeout(() => {
            btn.className = "popup-stream-btn";
            btn.textContent = "Download";
            btn.disabled = false;
          }, 2000);
        } else {
          btn.disabled = false;
          btn.textContent = "Failed";
        }
      } catch {
        btn.disabled = false;
        btn.textContent = "Failed";
      }
    });

    item.append(info, btn);
    fragment.appendChild(item);
  }

  streamList.replaceChildren(fragment);
}

async function initializePopup() {
  const settings = await getSettings(api);

  if (toggleInterception) {
    toggleInterception.checked = settings.enabled !== false;
    toggleInterception.addEventListener("change", (e) => {
      updateSettings({ enabled: e.target.checked }, api);
    });
  }

  if (toggleFloatingGrabber) {
    toggleFloatingGrabber.checked = settings.floating_grabber_enabled !== false;
    toggleFloatingGrabber.addEventListener("change", (e) => {
      updateSettings({ floating_grabber_enabled: e.target.checked }, api);
    });
  }

  if (minSizeSelect) {
    minSizeSelect.value = String(settings.min_file_size_bytes || 0);
    minSizeSelect.addEventListener("change", (e) => {
      updateSettings({ min_file_size_bytes: Number(e.target.value) }, api);
    });
  }

  if (btnCheckHost) {
    btnCheckHost.addEventListener("click", refreshHostStatus);
  }

  await Promise.all([refreshHostStatus(), refreshTabMedia()]);
}

document.addEventListener("DOMContentLoaded", initializePopup);
