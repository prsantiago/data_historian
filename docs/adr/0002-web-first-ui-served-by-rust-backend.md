---
status: accepted
---

# Serve a Web-first React/Canvas UI directly from the Rust Historian Server

We will build the user interface as a Web-first React + TypeScript + `uPlot` (HTML5 Canvas) application served directly by the Rust Historian Server over HTTP and WebSockets, pairing it with server-side `Min`/`Max`/`First`/`Last` Downsampling Buckets for locked 60fps trend performance.

## Considered Options

- **Pure Rust native desktop GUI (`egui`, `iced`, `gpui`):** Zero webview/JS layer, but significantly weaker high-density multi-axis time-series charting maturity and higher visual polish/debugging friction.
- **Tauri desktop app from Day 1:** Identical HTML/Canvas rendering inside OS WebViews, but adds a third shell/bundling/IPC process and cross-OS WebView quirks while still requiring HTTP/WebSocket communication to the 24/7 headless Historian Server.

## Consequences

- Browser-first delivery enables full DevTools, fast iteration, automated Playwright UI verification, and multi-user LAN access with zero workstation installs.
- Keeping all UI-to-server traffic strictly on standard HTTP/WebSocket APIs preserves a clean, low-effort (~1 day) upgrade path to wrap the exact same frontend in Tauri later if a standalone native desktop app is wanted.
