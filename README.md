# devicehub

An open-source iOS **Device Hub**: a Tauri desktop app that mirrors an iOS
device's screen live and gives full remote control — tap, drag, swipe, type,
hardware buttons, rotation, and bidirectional clipboard sync — over Apple's
CoreDevice (DDI) services. No Xcode required.

It's a thin frontend on top of the [`idevice`](https://crates.io/crates/idevice)
crate's CoreDevice `display_stream` + `hid` support:

- **Screen** — `com.apple.coredevice.displayservice` streams plaintext
  RTP/HEVC. We depacketize it (RFC 7798) in Rust and forward the Annex-B
  access units to the WebView over a localhost WebSocket, where WebCodecs
  decodes them onto a `<canvas>`. **No `ffmpeg` required.**
- **Input** — `com.apple.corecoredevice.hid.*` carries touch
  (resolution-independent normalized coordinates), keyboard, hardware buttons.
  Controls flow from the frontend as Tauri `invoke` commands, not HTTP.

## Requirements

- An iOS device paired and reachable over usbmuxd (USB or network) with
  developer mode on and the DDI mounted.
- The device must support the CoreDevice DDI display + HID services (recent iOS).
- A WebView with HEVC WebCodecs support. On Windows this is WebView2
  (preinstalled on Windows 10/11) **plus** the "HEVC Video Extensions" from the
  Microsoft Store. On macOS, Safari/WebKit provides it out of the box.

## Run

```sh
cargo tauri dev                     # development (hot webview, debug)
cargo tauri build                   # production bundle
# or, without the Tauri CLI:
cargo run -p devicehub
DEVICEHUB_UDID=<udid> cargo run -p devicehub   # target a specific device
RUST_LOG=devicehub=info cargo run -p devicehub # with logs
```

A window opens showing the device screen on the left and a single control column
on the right, with a text-input bar across the bottom. The window auto-fits so
the phone picture + control column fill it.

## Controls

| Host gesture / control        | Device action                         |
| ----------------------------- | ------------------------------------- |
| Click                         | Tap                                   |
| Press, move, release          | Touch drag (move/slider)              |
| Right-click on the screen     | Home button                           |
| Side-column buttons           | Home / Lock / Volume / Keyframe       |
| **Rot ◀ / Rot ▶**            | Rotate the *device* (orientation svc) |
| **Disp ◀ / Disp ▶**          | Rotate the *displayed picture* only (client-side; no command sent) |
| Type in the bottom box + Enter| Send text to the device               |
| Type (focus outside the box)  | Keyboard input                        |

Special keys (Enter, Backspace, Tab, Esc, arrows, Delete, Home/End/PageUp/Down)
are forwarded as their HID usages, with ⌘/⌃/⌥/⇧ chords.

## Display rotation vs. device rotation

Two distinct rotation controls:

- **Rot ◀ / Rot ▶** send a rotate command to the device's CoreDevice
  orientation service — the device actually rotates (and the stream re-orients).
- **Disp ◀ / Disp ▶** only rotate the picture you see, by 90° steps, purely in
  the UI. They never talk to the device, so the touch coordinates are un-rotated
  back into the device's space before being sent — taps still land where you
  aimed, even with the display rotated.

## Clipboard sync

Text and images copied on either side are mirrored to the other automatically,
over `com.apple.coredevice.pasteboardservice` (the same implementation the
previous GUI used). Host clipboard access is via `arboard`; device push
notifications drive device → host, host → device is polled. Best-effort: if the
pasteboard service is unavailable, sync is silently disabled.

## Architecture

- The Tauri window runs the WebView on the main thread.
- A dedicated OS thread owns a multi-thread tokio runtime running the device
  session: the tunnel, the screen media stream, the HEVC depacketizer + RTCP
  loop, the HID surfaces, and the clipboard sync.
- The session binds a localhost WebSocket (`ws://127.0.0.1:<free>/stream`) and
  publishes its handles + the stream URL to the Tauri commands via `OnceLock`.
- The frontend loads `ui/index.html`, calls `invoke('stream_url')` to get the WS
  URL, decodes the HEVC stream with WebCodecs, and sends controls via
  `invoke('control', { req })`.

```
displayservice - RTP/HEVC -> depacketize -> WebSocket -> WebCodecs -> <canvas>
hid.universal / hid.indigo <- tap/drag/key/button <- Tauri invoke('control')
pasteboard <-> arboard (clipboard sync)
```

Module map (under `src-tauri/src/`):

- `lib.rs` — Tauri commands (`control`, `stream_url`, `meta`) + app bootstrap.
- `web.rs` — the localhost WS video server, the device session, the HEVC
  depacketizer, RTCP, and the media-stream setup.
- `session.rs` — HID input dispatch + the clipboard sync task.
- `protocol.rs` — shared input/orientation/clipboard types + coordinate helpers.

## License

This code is licensed as MIT for non-commercial usage.
Commercial users can reach out to Jackson Coxson for a written and explicit
license.

If you're making money, you need an explicit license from Coxson.
