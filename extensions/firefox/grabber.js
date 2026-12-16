/**
 * FetchTrek Injected Video Grabber (loaded on-demand only on tabs with detected media streams).
 */
(() => {
  if (globalThis.__fetchtrekGrabberLoaded) return;
  globalThis.__fetchtrekGrabberLoaded = true;

  const api = globalThis.browser;
  let detectedStreams = [];
  let isMenuOpen = false;
  let isEnabled = true;
  let rootContainer = null;

  if (api?.storage?.local) {
    api.storage.local.get({ floating_grabber_enabled: true }).then((items) => {
      isEnabled = items.floating_grabber_enabled !== false;
      renderGrabber();
    });

    api.storage.onChanged?.addListener((changes, area) => {
      if (area === "local" && changes.floating_grabber_enabled) {
        isEnabled = changes.floating_grabber_enabled.newValue !== false;
        renderGrabber();
      }
    });
  }

  function ensureRootContainer() {
    if (!rootContainer) {
      rootContainer = document.getElementById("fetchtrek-grabber-root");
      if (!rootContainer) {
        rootContainer = document.createElement("div");
        rootContainer.id = "fetchtrek-grabber-root";
        document.body?.appendChild(rootContainer);
      }
    }
    return rootContainer;
  }

  function renderGrabber() {
    if (!isEnabled || detectedStreams.length === 0) {
      if (rootContainer) {
        rootContainer.style.display = "none";
      }
      return;
    }

    const root = ensureRootContainer();
    root.style.display = "block";

    const pill = document.createElement("div");
    pill.className = "fetchtrek-grabber-pill";
    pill.setAttribute("role", "button");
    pill.setAttribute("aria-label", "FetchTrek Media Grabber");

    const icon = document.createElement("span");
    icon.className = "fetchtrek-grabber-icon";
    icon.textContent = "⚡";

    const label = document.createElement("span");
    label.textContent = "FetchTrek";

    const badge = document.createElement("span");
    badge.className = "fetchtrek-grabber-badge";
    badge.textContent = String(detectedStreams.length);

    pill.append(icon, label, badge);

    const menu = document.createElement("div");
    menu.className = `fetchtrek-grabber-menu ${isMenuOpen ? "visible" : ""}`;

    const header = document.createElement("div");
    header.className = "fetchtrek-grabber-header";
    const title = document.createElement("span");
    title.className = "fetchtrek-grabber-title";
    title.textContent = `Streams Found (${detectedStreams.length})`;
    header.appendChild(title);
    menu.appendChild(header);

    const list = document.createElement("div");
    list.className = "fetchtrek-grabber-list";

    for (const stream of detectedStreams) {
      const card = document.createElement("div");
      card.className = "fetchtrek-stream-card";

      const streamHeader = document.createElement("div");
      streamHeader.className = "fetchtrek-stream-header";

      const protocolPill = document.createElement("span");
      protocolPill.className = `fetchtrek-protocol-pill ${stream.protocol === "dash" ? "dash" : "hls"}`;
      protocolPill.textContent = (stream.protocol || "hls").toUpperCase();

      const name = document.createElement("span");
      name.className = "fetchtrek-stream-name";
      name.title = stream.streamUrl;
      name.textContent = stream.title || stream.streamUrl;

      streamHeader.append(protocolPill, name);

      const downloadBtn = document.createElement("button");
      downloadBtn.className = "fetchtrek-download-btn";
      downloadBtn.textContent = "Download with FetchTrek";

      downloadBtn.addEventListener("click", async (e) => {
        e.stopPropagation();
        downloadBtn.disabled = true;
        downloadBtn.textContent = "Sending to Host...";

        try {
          const response = await api?.runtime?.sendMessage({
            action: "download_media_stream",
            streamUrl: stream.streamUrl,
            protocol: stream.protocol,
            filename: stream.title
          });

          if (response?.status === "ok") {
            downloadBtn.className = "fetchtrek-download-btn success";
            downloadBtn.textContent = "✓ Ingesting...";
            setTimeout(() => {
              downloadBtn.className = "fetchtrek-download-btn";
              downloadBtn.textContent = "Download with FetchTrek";
              downloadBtn.disabled = false;
            }, 2500);
          } else {
            downloadBtn.disabled = false;
            downloadBtn.textContent = "Error: Check Host";
          }
        } catch {
          downloadBtn.disabled = false;
          downloadBtn.textContent = "Error: Check Host";
        }
      });

      card.append(streamHeader, downloadBtn);
      list.appendChild(card);
    }

    menu.appendChild(list);

    pill.addEventListener("click", (e) => {
      e.stopPropagation();
      isMenuOpen = !isMenuOpen;
      menu.classList.toggle("visible", isMenuOpen);
    });

    root.replaceChildren(pill, menu);
  }

  document.addEventListener("click", (e) => {
    if (isMenuOpen && rootContainer && !rootContainer.contains(e.target)) {
      isMenuOpen = false;
      rootContainer.querySelector(".fetchtrek-grabber-menu")?.classList.remove("visible");
    }
  });

  if (api?.runtime?.onMessage) {
    api.runtime.onMessage.addListener((message) => {
      if (message?.action === "media_detected" && Array.isArray(message.streams)) {
        detectedStreams = message.streams;
        renderGrabber();
      }
    });

    api.runtime
      .sendMessage({ action: "get_tab_media" })
      .then((response) => {
        if (response && Array.isArray(response.streams)) {
          detectedStreams = response.streams;
          renderGrabber();
        }
      })
      .catch(() => {});
  }
})();
