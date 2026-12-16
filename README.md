# FetchTrek Download Manager

[![CI](https://github.com/MrAyushBajpai/FetchTrek_Download_Manager/actions/workflows/ci.yml/badge.svg)](https://github.com/MrAyushBajpai/FetchTrek_Download_Manager/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

FetchTrek is a desktop download manager and media stream capture engine written in Rust. A background daemon handles transfers, disk storage, and SQLite state while the Slint GUI, CLI, and browser extension connect over local IPC.

## Features

- **Segmented HTTP/HTTPS transfers**: Splits range-capable downloads across concurrent workers with work-stealing bisection, `ETag` / `If-Range` pinning, `HEAD` to `GET` fallback (`400`/`403`/`405`/`501`), redirect filename resolution, `15s` connect / `30s` read timeouts, and exponential-backoff retries from the last committed byte cursor.
- **Media stream capture**: Parses HLS (`.m3u8`) and MPEG-DASH (`.mpd`) manifests, decrypts AES-128-CBC segments, aligns MPEG-TS `0x47` sync packets, and assembles `.ts` or fragmented `.mp4` streams (with `ffmpeg` remux fallback when needed).
- **Desktop GUI (`fetchtrek-ui`)**: Built with Slint. Supports Auto, Dark (default), Light, and AMOLED Black themes, Reduce Motion mode, Explorer-style resizable table columns with double-click auto-fit, a live segment chunk map and 60-second speed chart inspector, a 3-tab Add modal (URL, Batch URLs, URL file import), and Windows system tray integration with completion notifications.
- **Crash recovery & local state**: Uses SQLite WAL mode with cluster-boundary cursor rewinding, `.fetchtrek_temp_<id>.part` staging files, backup-and-replace commits, lazy 16 MiB slab allocation, and lazy DPAPI credential encryption on Windows (`vault.db`).
- **Browser integration**: Chromium Manifest V3 extension (`extensions/chromium`) intercepts downloads, sniffs media streams, captures session cookies/headers, and forwards tasks through `fetchtrek-host`.

## Workspace Layout

```text
apps/
  fetchtrek-daemon     Background download & IPC service
  fetchtrek-ui         Slint desktop interface (auto-starts daemon)
  fetchtrek-cli        Command-line client
  fetchtrek-host       Native Messaging bridge for browsers (auto-starts daemon)
crates/
  fetchtrek-core       Segmented scheduler, transfer coordinator, rate limiter
  fetchtrek-protocols  HTTP, HLS/DASH manifest parsing, and TS/MP4 muxing
  fetchtrek-storage    Sparse file allocation, positional I/O, lazy 16 MiB slab pool
  fetchtrek-persistence SQLite WAL schema, repository, crash recovery, vault
  fetchtrek-ipc        Framed binary/JSON IPC over named pipes and Unix sockets
  fetchtrek-types      Shared domain states, byte ranges, and error types
extensions/
  chromium             Chromium MV3 download grabber and media sniffer
  firefox              Firefox MV3 event-page extension with on-demand media grabber
```

## Prerequisites & Building

[rust-toolchain.toml](rust-toolchain.toml) targets stable Rust with `rustfmt` and `clippy`. Note that [.cargo/config.toml](.cargo/config.toml) sets `rustflags = ["-Dwarnings"]`, so warnings fail builds.

- **Windows 10/11 / Server 2019+ (`x86_64`)**: Stable Rust toolchain, plus Node.js 20+ if running extension tests.
- **Ubuntu / Debian (`x86_64`)**: Install Slint and SecretService development libraries before building:
  ```bash
  sudo apt-get update
  sudo apt-get install -y libfontconfig1-dev libfreetype6-dev libx11-dev \
    libxcursor-dev libxext-dev libxft-dev libxi-dev libxinerama-dev \
    libxrandr-dev libxrender-dev libsecret-1-dev libxkbcommon-dev \
    libxkbcommon-x11-dev xvfb
  ```
- **Optional runtime tool**: `ffmpeg` on `PATH` for dual-stream HLS/DASH remuxing fallback.

Build all binaries and run the checks:

```bash
git clone https://github.com/MrAyushBajpai/FetchTrek_Download_Manager.git
cd FetchTrek_Download_Manager

cargo build --release
```

Compiled binaries are placed in `target/release/`: `fetchtrek-daemon`, `fetchtrek-ui`, `fetchtrek-cli`, and `fetchtrek-host`.

## Running & Usage

### Desktop UI

Start `fetchtrek-ui` directly. It spawns `fetchtrek-daemon` automatically when no daemon is listening on the local IPC endpoint, and opens or focuses the single-instance window on Windows:

```bash
target/release/fetchtrek-ui

# Preview the UI with sample mock tasks instead of live downloads
target/release/fetchtrek-ui --demo
```

UI keyboard shortcuts: `Ctrl+N` (Add download), `Ctrl+F` (Search), `Ctrl+,` (Settings), `Up`/`Down` (Move row focus), `Esc` (Close dialog or clear search).

Settings are stored in `%APPDATA%\FetchTrek\settings.json` on Windows and `~/.config/fetchtrek/settings.json` on Linux/macOS.

### Background Daemon

You can also start `fetchtrek-daemon` directly before using the CLI:

```bash
target/release/fetchtrek-daemon
```

Default IPC endpoints:
- Windows: `\\.\pipe\fetchtrek_ipc_<USERNAME>`
- Linux/macOS: `$XDG_RUNTIME_DIR/fetchtrek/ipc.sock` (or `/tmp/fetchtrek-<uid>/ipc.sock` if `XDG_RUNTIME_DIR` is unset)

### CLI (`fetchtrek-cli`)

`fetchtrek-cli` connects to a running daemon (start `fetchtrek-daemon` or `fetchtrek-ui` first):

```bash
# Test daemon connectivity
fetchtrek-cli ping

# Queue an HTTP/HTTPS download with 8 connections
fetchtrek-cli add https://example.com/archive.iso --connections 8

# Queue a download with an explicit path or filename
fetchtrek-cli add https://example.com/archive.iso --dest ./downloads --name custom.iso

# List, inspect, watch, pause, resume, or cancel tasks
fetchtrek-cli list
fetchtrek-cli list --status active
fetchtrek-cli status <TASK_ID>
fetchtrek-cli monitor
fetchtrek-cli pause <TASK_ID>
fetchtrek-cli resume <TASK_ID>
fetchtrek-cli cancel <TASK_ID> --delete-file
```

Pass `--endpoint <PATH>` before any subcommand to target a custom pipe or socket.

## Browser Extension Setup

1. Build the release binaries (`cargo build --release`) so `fetchtrek-host` sits next to `fetchtrek-daemon` in `target/release/`.
2. **Chromium**: Open `chrome://extensions/`, enable **Developer mode**, click **Load unpacked**, select `extensions/chromium`, and copy the generated extension ID.
3. **Firefox**: Open `about:debugging#/runtime/this-firefox`, click **Load Temporary Add-on...**, and select `extensions/firefox/manifest.json` (uses `fetchtrek@fetchtrek.org`).
4. Register the native messaging host for your browser (`chrome`, `edge`, `brave`, `firefox`, or `all`):
   ```bash
   target/release/fetchtrek-host register --browser chrome --extension-id <EXTENSION_ID>
   target/release/fetchtrek-host register --browser firefox
   target/release/fetchtrek-host status
   ```

## Verification & Tests

Run the local checks matching [the CI workflow](.github/workflows/ci.yml):

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
node --test extensions/chromium/tests/*.test.js
node --test extensions/firefox/tests/*.test.js
cargo test --workspace
cargo test --release -p fetchtrek-core --test m1_linerate_benchmark -- --test-threads=1
cargo test --release -p fetchtrek-daemon --test daemon_lifecycle_tests -- --test-threads=1
cargo test --release -p fetchtrek-core -p fetchtrek-storage -p fetchtrek-persistence -p fetchtrek-protocols
```

On headless Linux systems, wrap `fetchtrek-ui` tests in `xvfb-run --auto-servernum`.

## Documentation & License

- [Supported Platforms](docs/PLATFORMS.md)
- [Privacy Policy](docs/PRIVACY.md)
- [Threat Model](docs/THREAT_MODEL.md)
- [Third-Party Notices](THIRD_PARTY_NOTICES.md)
- Licensed under the [MIT License](LICENSE).
