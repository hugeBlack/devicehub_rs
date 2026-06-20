// Device-session primitives shared by the Tauri web frontend: HID input
// dispatch (touch / keyboard / hardware buttons) and bidirectional clipboard
// sync. The HEVC video pipeline, RTP/RTCP handling and the media-stream setup
// live in `web.rs`; this module holds only what the web session reuses.

use std::time::Duration;

use idevice::{
    IdeviceError, ReadWrite, RsdService,
    core_device::{
        DataInclusionPolicy, GENERAL_PASTEBOARD, Orientation as DevOrientation,
        OrientationServiceClient, PasteboardServiceClient, PasteboardSnapshot,
        RotationDirection, UTI_PNG,
        hid::{ButtonState, IndigoHidClient, TOUCHSCREEN_STATE_CONTACT, TOUCHSCREEN_STATE_RELEASE},
    },
    rsd::RsdHandshake,
    tcp::handle::AdapterHandle,
};

use crate::protocol::{
    ClipboardEvent, ClipboardSlot, InputCmd, KeyMods, Orientation, OrientationSlot, RotateDir,
    clipboard_preview,
};

/// Named iOS hardware buttons -> (usage_page, usage_code, hold_ms). Consumer-page
/// (`0x0C`) codes come from CoreDevice's `HIDUsageCode<ConsumerPage>` table; the
/// action button (iPhone 15 Pro+) lives on the telephony page (`0x0B`) usage `0x2D`.
pub const NAMED_BUTTONS: &[(&str, u64, u64, u64)] = &[
    ("home", 0x0C, 0x40, 80),
    ("lock", 0x0C, 0x30, 200),
    ("volume-up", 0x0C, 0xE9, 80),
    ("volume-down", 0x0C, 0xEA, 80),
    ("mute", 0x0C, 0xE2, 80),
    ("siri", 0x0C, 0xCF, 1200),
    ("action", 0x0B, 0x2D, 80),
];

/// HID Keyboard/Keypad usages for the left-hand modifier keys.
const KEY_LEFT_CTRL: u64 = 0xE0;
const KEY_LEFT_SHIFT: u64 = 0xE1;
const KEY_LEFT_ALT: u64 = 0xE2;
const KEY_LEFT_CMD: u64 = 0xE3;

// === Input dispatch =========================================================

/// Dispatch one [`InputCmd`] to the appropriate HID surface.
pub async fn dispatch(
    touch: &mut idevice::core_device::hid::UniversalHidServiceClient<Box<dyn ReadWrite>>,
    indigo: &mut IndigoHidClient<Box<dyn ReadWrite>>,
    orientation: &mut Option<OrientationServiceClient<Box<dyn ReadWrite>>>,
    orientation_view: &OrientationSlot,
    cmd: InputCmd,
) -> Result<(), IdeviceError> {
    match cmd {
        InputCmd::Tap { x, y } => touch.tap(x, y).await,
        InputCmd::TouchDown { x, y } | InputCmd::TouchMove { x, y } => {
            touch
                .send_touchscreen(TOUCHSCREEN_STATE_CONTACT, x, y, None)
                .await
        }
        InputCmd::TouchUp { x, y } => {
            touch
                .send_touchscreen(TOUCHSCREEN_STATE_RELEASE, x, y, None)
                .await
        }
        InputCmd::Text(text) => {
            for ch in text.chars() {
                if let Some((usage, shift)) = ascii_to_usage(ch) {
                    type_key(
                        indigo,
                        usage,
                        KeyMods {
                            shift,
                            ..KeyMods::default()
                        },
                    )
                    .await?;
                }
            }
            Ok(())
        }
        InputCmd::KeyUsage(usage) => type_key(indigo, usage, KeyMods::default()).await,
        InputCmd::KeyCombo { usage, mods } => type_key(indigo, usage, mods).await,
        InputCmd::Button(name) => {
            if let Some(&(_, page, code, hold_ms)) =
                NAMED_BUTTONS.iter().find(|(n, _, _, _)| *n == name)
            {
                indigo.send_button(page, code, ButtonState::Down).await?;
                tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                indigo.send_button(page, code, ButtonState::Up).await?;
            }
            Ok(())
        }
        InputCmd::ButtonDown(name) => {
            if let Some(&(_, page, code, _)) = NAMED_BUTTONS.iter().find(|(n, _, _, _)| *n == name)
            {
                indigo.send_button(page, code, ButtonState::Down).await?;
            }
            Ok(())
        }
        InputCmd::ButtonUp(name) => {
            if let Some(&(_, page, code, _)) = NAMED_BUTTONS.iter().find(|(n, _, _, _)| *n == name)
            {
                indigo.send_button(page, code, ButtonState::Up).await?;
            }
            Ok(())
        }
        InputCmd::Rotate(dir) => {
            if let Some(client) = orientation {
                let direction = match dir {
                    RotateDir::Left => RotationDirection::Left,
                    RotateDir::Right => RotationDirection::Right,
                };
                let state = client.rotate(direction).await?;
                tracing::info!(
                    "rotated {dir:?} -> {:?} (non-flat {:?})",
                    state.orientation,
                    state.non_flat_orientation,
                );
                // Use the non-flat orientation so the display stays sensible even
                // when the device is lying face up/down.
                let view = match state.non_flat_orientation {
                    DevOrientation::Portrait => Some(Orientation::Portrait),
                    DevOrientation::PortraitUpsideDown => Some(Orientation::PortraitUpsideDown),
                    DevOrientation::LandscapeLeft => Some(Orientation::LandscapeLeft),
                    DevOrientation::LandscapeRight => Some(Orientation::LandscapeRight),
                    DevOrientation::FaceUp
                    | DevOrientation::FaceDown
                    | DevOrientation::Unknown(_) => None,
                };
                if let Some(view) = view {
                    orientation_view.set(view);
                }
            } else {
                tracing::warn!("rotate requested but orientation service unavailable");
            }
            Ok(())
        }
        InputCmd::Shutdown => Ok(()),
    }
}

/// Press a key (down then up), bracketing with any held modifier keys. Modifiers
/// are pressed in a stable order and released in reverse so iOS reads a clean
/// chord (e.g. ⌘C, ⌘Space).
async fn type_key(
    indigo: &mut IndigoHidClient<Box<dyn ReadWrite>>,
    usage: u64,
    mods: KeyMods,
) -> Result<(), IdeviceError> {
    // (usage, held) pairs in press order; release walks this in reverse.
    let modifiers = [
        (KEY_LEFT_CTRL, mods.ctrl),
        (KEY_LEFT_ALT, mods.alt),
        (KEY_LEFT_CMD, mods.cmd),
        (KEY_LEFT_SHIFT, mods.shift),
    ];
    for (m, held) in modifiers {
        if held {
            indigo.send_keyboard(m, ButtonState::Down).await?;
        }
    }
    indigo.send_keyboard(usage, ButtonState::Down).await?;
    indigo.send_keyboard(usage, ButtonState::Up).await?;
    for (m, held) in modifiers.iter().rev() {
        if *held {
            indigo.send_keyboard(*m, ButtonState::Up).await?;
        }
    }
    // A small gap so the device registers discrete keystrokes.
    tokio::time::sleep(Duration::from_millis(12)).await;
    Ok(())
}

/// Map an ASCII character to a (HID usage, needs-shift) pair. Shift is
/// required (US layout). Ported from idevice-tools' `hid` command.
fn ascii_to_usage(c: char) -> Option<(u64, bool)> {
    Some(match c {
        'a'..='z' => (0x04 + (c as u64 - 'a' as u64), false),
        'A'..='Z' => (0x04 + (c as u64 - 'A' as u64), true),
        '1'..='9' => (0x1E + (c as u64 - '1' as u64), false),
        '0' => (0x27, false),
        '\n' => (0x28, false), // Return
        '\t' => (0x2B, false), // Tab
        ' ' => (0x2C, false),  // Space
        '!' => (0x1E, true),
        '@' => (0x1F, true),
        '#' => (0x20, true),
        '$' => (0x21, true),
        '%' => (0x22, true),
        '^' => (0x23, true),
        '&' => (0x24, true),
        '*' => (0x25, true),
        '(' => (0x26, true),
        ')' => (0x27, true),
        '-' => (0x2D, false),
        '_' => (0x2D, true),
        '=' => (0x2E, false),
        '+' => (0x2E, true),
        '[' => (0x2F, false),
        '{' => (0x2F, true),
        ']' => (0x30, false),
        '}' => (0x30, true),
        '\\' => (0x31, false),
        '|' => (0x31, true),
        ';' => (0x33, false),
        ':' => (0x33, true),
        '\'' => (0x34, false),
        '"' => (0x34, true),
        '`' => (0x35, false),
        '~' => (0x35, true),
        ',' => (0x36, false),
        '<' => (0x36, true),
        '.' => (0x37, false),
        '>' => (0x37, true),
        '/' => (0x38, false),
        '?' => (0x38, true),
        _ => return None,
    })
}

// === Clipboard sync =========================================================
//
// Reused verbatim from the former GUI/headless session. The Tauri web session
// calls `clipboard_task` from its `select!`, passing a default `ClipboardSlot`
// (the GUI "copied" toast has no UI equivalent here, so events are dropped).

/// How often we poll the host clipboard for host -> device changes (arboard has no
/// change notification). The device -> host direction is push-driven when available.
const CLIPBOARD_POLL: Duration = Duration::from_millis(600);
/// Max characters in the UI's clipboard-activity preview.
const CLIPBOARD_PREVIEW_LEN: usize = 48;

/// The contents both clipboards are believed to already share, used to suppress
/// echoes and break the host⇄device feedback loop. Text and image are mutually
/// exclusive. Images are tracked by a hash of their raw RGBA bytes.
struct ClipState {
    last_text: Option<String>,
    last_image: Option<u64>,
    /// Device change counter, to ignore device snapshots that didn't change.
    last_change_count: Option<i64>,
}

/// Keep the host and device clipboards in sync (text and images), both directions.
///
/// One pasteboard connection (a second one doesn't work - the device tears down
/// the existing subscriber when a new connection issues a SET), driven by a
/// `select!`: device -> host is push-driven via `AUTONOTIFY`, host -> device is
/// polled every [`CLIPBOARD_POLL`] (which also does a fallback `PULL`).
///
/// On startup [`ClipState`] is seeded without copying anything, so connecting
/// never clobbers either clipboard. Best-effort throughout, reconnecting on socket
/// errors. Never returns (returning would tear down the session via the caller's
/// `select!`); idles if the host clipboard or pasteboard service is unavailable.
pub async fn clipboard_task(
    pasteboard: Option<PasteboardServiceClient<Box<dyn ReadWrite>>>,
    activity: ClipboardSlot,
    adapter: &mut AdapterHandle,
    handshake: &mut RsdHandshake,
) {
    let Some(mut pb) = pasteboard else {
        std::future::pending::<()>().await;
        return;
    };
    let mut clip = match arboard::Clipboard::new() {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("no host clipboard; clipboard sync disabled: {e:?}");
            std::future::pending::<()>().await;
            return;
        }
    };

    // Seed the agreed state from current host + device contents so connecting
    // doesn't push or pull pre-existing content.
    let mut state = ClipState {
        last_text: clip.get_text().ok(),
        last_image: clip.get_image().ok().map(|i| image_hash(&i.bytes)),
        last_change_count: pb
            .get(GENERAL_PASTEBOARD)
            .await
            .ok()
            .and_then(|s| s.change_count),
    };

    subscribe(&mut pb).await;

    let mut tick = tokio::time::interval(CLIPBOARD_POLL);
    loop {
        // The `recv_push` future is dropped when the tick wins - safe because the
        // XPC read path buffers partial reads. Resolve the borrow of `pb` before
        // the match body, which reuses it.
        let push = tokio::select! {
            r = pb.recv_push() => Some(r),
            _ = tick.tick() => None,
        };

        match push {
            // device -> host (push)
            Some(Ok(snap)) => apply_device_snapshot(&snap, &mut clip, &activity, &mut state),
            Some(Err(e)) => {
                tracing::warn!("clipboard PUSH failed: {e:?}");
                if let Some(c) = reconnect_pasteboard(adapter, handshake).await {
                    pb = c;
                    subscribe(&mut pb).await;
                    // Re-seed the change counter so post-reconnect state isn't
                    // mistaken for a fresh device change.
                    state.last_change_count = pb
                        .get(GENERAL_PASTEBOARD)
                        .await
                        .ok()
                        .and_then(|s| s.change_count);
                }
            }
            // poll tick
            None => {
                // Fallback device -> host for devices that don't push.
                match pb.get(GENERAL_PASTEBOARD).await {
                    Ok(snap) => apply_device_snapshot(&snap, &mut clip, &activity, &mut state),
                    Err(e) => {
                        tracing::warn!("clipboard PULL failed: {e:?}");
                        if let Some(c) = reconnect_pasteboard(adapter, handshake).await {
                            pb = c;
                            subscribe(&mut pb).await;
                        }
                        continue;
                    }
                }
                // Host -> device.
                if let Err(e) = push_host_clipboard(&mut pb, &mut clip, &activity, &mut state).await
                {
                    tracing::warn!("clipboard host -> device failed: {e:?}");
                    if let Some(c) = reconnect_pasteboard(adapter, handshake).await {
                        pb = c;
                        subscribe(&mut pb).await;
                    }
                }
            }
        }
    }
}

/// Subscribe `pb` to device pasteboard change notifications, inlining item bytes
/// so PUSH snapshots carry text/image data directly. Best-effort.
async fn subscribe(pb: &mut PasteboardServiceClient<Box<dyn ReadWrite>>) {
    if let Err(e) = pb
        .set_change_notifications(
            true,
            GENERAL_PASTEBOARD,
            Some(DataInclusionPolicy::AllResolved),
        )
        .await
    {
        tracing::warn!("clipboard: failed to subscribe to change notifications: {e:?}");
    }
}

/// Apply a device pasteboard snapshot to the host clipboard (device -> host),
/// preferring text and falling back to an image. No-ops when the snapshot's
/// change counter hasn't advanced or its content already matches [`ClipState`].
fn apply_device_snapshot(
    snap: &PasteboardSnapshot,
    clip: &mut arboard::Clipboard,
    activity: &ClipboardSlot,
    state: &mut ClipState,
) {
    if snap.change_count == state.last_change_count {
        return; // our own SET echoing back, or a no-op notification
    }
    state.last_change_count = snap.change_count;

    if let Some(text) = snap.text() {
        if Some(&text) != state.last_text.as_ref() {
            match clip.set_text(text.clone()) {
                Ok(()) => {
                    tracing::info!("clipboard: device -> host ({} bytes text)", text.len());
                    activity.set(ClipboardEvent {
                        from_device: true,
                        preview: clipboard_preview(&text, CLIPBOARD_PREVIEW_LEN),
                    });
                    state.last_text = Some(text);
                    state.last_image = None;
                }
                Err(e) => tracing::warn!("failed to set host text: {e:?}"),
            }
        }
    } else if let Some((_uti, bytes)) = snap.image() {
        match decode_image(&bytes) {
            Some(img) => {
                let (w, h) = (img.width, img.height);
                let hash = image_hash(&img.bytes);
                if Some(hash) != state.last_image {
                    match clip.set_image(img) {
                        Ok(()) => {
                            tracing::info!("clipboard: device -> host (image {w}×{h})");
                            activity.set(ClipboardEvent {
                                from_device: true,
                                preview: format!("🖼 image {w}×{h}"),
                            });
                            state.last_image = Some(hash);
                            state.last_text = None;
                        }
                        Err(e) => tracing::warn!("failed to set host image: {e:?}"),
                    }
                }
            }
            None => tracing::warn!("clipboard: undecodable device image, skipping"),
        }
    }
}

/// Push the host clipboard to the device (host -> device) if it changed: text
/// first, otherwise an image (re-encoded to PNG). Returns `Err` only when a
/// device SET fails, so the caller can reconnect.
async fn push_host_clipboard(
    pb: &mut PasteboardServiceClient<Box<dyn ReadWrite>>,
    clip: &mut arboard::Clipboard,
    activity: &ClipboardSlot,
    state: &mut ClipState,
) -> Result<(), IdeviceError> {
    // arboard errors on get_text when the host holds a non-text item, which we
    // treat as "no text" and fall through to the image check.
    if let Ok(text) = clip.get_text()
        && !text.is_empty()
    {
        if Some(&text) != state.last_text.as_ref() {
            pb.set_text(&text, GENERAL_PASTEBOARD).await?;
            tracing::info!("clipboard: host -> device ({} bytes text)", text.len());
            activity.set(ClipboardEvent {
                from_device: false,
                preview: clipboard_preview(&text, CLIPBOARD_PREVIEW_LEN),
            });
            state.last_text = Some(text);
            state.last_image = None;
            // Record the new change counter so the echoing PUSH/PULL is ignored.
            state.last_change_count = pb
                .get(GENERAL_PASTEBOARD)
                .await
                .ok()
                .and_then(|s| s.change_count);
        }
        return Ok(());
    }

    if let Ok(img) = clip.get_image() {
        let hash = image_hash(&img.bytes);
        if Some(hash) != state.last_image {
            let (w, h) = (img.width, img.height);
            match encode_png(&img) {
                Some(png) => {
                    pb.set_image(&png, UTI_PNG, GENERAL_PASTEBOARD).await?;
                    tracing::info!(
                        "clipboard: host -> device (image {w}×{h}, {} bytes png)",
                        png.len()
                    );
                    activity.set(ClipboardEvent {
                        from_device: false,
                        preview: format!("🖼 image {w}×{h}"),
                    });
                    state.last_image = Some(hash);
                    state.last_text = None;
                    state.last_change_count = pb
                        .get(GENERAL_PASTEBOARD)
                        .await
                        .ok()
                        .and_then(|s| s.change_count);
                }
                None => tracing::warn!("clipboard: failed to encode host image to PNG"),
            }
        }
    }
    Ok(())
}

/// Hash raw RGBA bytes for image echo suppression.
fn image_hash(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

/// Decode an encoded pasteboard image (PNG/JPEG/TIFF) into arboard's raw RGBA.
/// Returns `None` if the bytes don't decode as a supported image.
fn decode_image(bytes: &[u8]) -> Option<arboard::ImageData<'static>> {
    let img = image::load_from_memory(bytes).ok()?.to_rgba8();
    let (width, height) = (img.width() as usize, img.height() as usize);
    Some(arboard::ImageData {
        width,
        height,
        bytes: std::borrow::Cow::Owned(img.into_raw()),
    })
}

/// Encode arboard's raw RGBA image into PNG bytes for the device pasteboard.
/// Returns `None` if the buffer is malformed or PNG encoding fails.
fn encode_png(img: &arboard::ImageData) -> Option<Vec<u8>> {
    let buf = image::RgbaImage::from_raw(img.width as u32, img.height as u32, img.bytes.to_vec())?;
    let mut out = std::io::Cursor::new(Vec::new());
    buf.write_to(&mut out, image::ImageFormat::Png).ok()?;
    Some(out.into_inner())
}

/// Re-establish the pasteboard service over the existing tunnel after a dropped
/// connection. Returns the new client, or `None` to let the next poll tick retry.
async fn reconnect_pasteboard(
    adapter: &mut AdapterHandle,
    handshake: &mut RsdHandshake,
) -> Option<PasteboardServiceClient<Box<dyn ReadWrite>>> {
    match PasteboardServiceClient::connect_rsd(adapter, handshake).await {
        Ok(c) => {
            tracing::info!("clipboard: reconnected pasteboard service");
            Some(c)
        }
        Err(e) => {
            tracing::warn!("clipboard reconnect failed: {e:?}");
            None
        }
    }
}
