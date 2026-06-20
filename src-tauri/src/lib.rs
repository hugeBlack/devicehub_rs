// Tauri app entry: window + the device session's control surface.
//
// The HEVC video stream is served over a localhost WebSocket by `web::run`
// (efficiency — Tauri events would base64-encode the bitstream). Input controls,
// on the other hand, come from the frontend as Tauri `invoke` commands
// (`control`, `stream_url`, `meta`) — no HTTP round-trip, and the IPC is typed.

mod protocol;
mod session;
mod web;

use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::json;

use crate::protocol::{InputCmd, KeyMods, RotateDir, norm, unrotate_norm};
use crate::web::{StreamMeta, WebHandles};

/// The device session's handles, set once in `setup` and read by the commands.
/// `OnceLock` because `setup` runs on the Tauri main thread before any command,
/// and the commands borrow it by reference through managed state.
static HANDLES: OnceLock<WebHandles> = OnceLock::new();

/// The WebSocket URL the frontend connects to for the HEVC video stream, stashed
/// in `setup` (where `web::run` returns the bound port).
static STREAM_URL: OnceLock<String> = OnceLock::new();

// === Tauri commands =========================================================

/// The WebSocket URL the frontend should connect to for the HEVC video stream.
/// Returns an empty string if the session hasn't bound its port yet (the
/// frontend retries until this is non-empty).
#[tauri::command]
fn stream_url() -> String {
    STREAM_URL.get().cloned().unwrap_or_default()
}

/// Current stream metadata (orientation, turns, dimensions). The frontend uses
/// `turns` to know the device's orientation for its own bookkeeping.
#[tauri::command]
fn meta() -> StreamMeta {
    HANDLES
        .get()
        .map(|h| *h.meta.lock().unwrap())
        .unwrap_or_default()
}

/// A control request from the frontend: touch phases, text, key, button, device
/// rotate, or keyframe. Replaces the former `POST /control` HTTP route. Returns
/// `{"ok":true}` on success, `{"error":<msg>}` on a bad request, or
/// `{"error":"session is down"}` if the input channel closed.
#[tauri::command]
fn control(req: ControlRequest) -> serde_json::Value {
    let Some(h) = HANDLES.get() else {
        return json!({"error":"session is starting"});
    };
    let turns = h.meta.lock().unwrap().turns;
    match to_input_cmd(req, turns) {
        Ok(ControlAction::Input(cmd)) => {
            if h.input.send(cmd).is_err() {
                json!({"error":"session is down"})
            } else {
                json!({"ok":true})
            }
        }
        Ok(ControlAction::Keyframe) => {
            h.keyframe.notify_one();
            json!({"ok":true})
        }
        Err(message) => json!({"error":message}),
    }
}

// === Command-layer types (moved out of the old HTTP handler) ================

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum ControlRequest {
    Tap {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
    },
    TouchDown {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
    },
    TouchMove {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
    },
    TouchUp {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
    },
    Text {
        text: String,
    },
    Key {
        key: String,
        cmd: Option<bool>,
        shift: Option<bool>,
        ctrl: Option<bool>,
        alt: Option<bool>,
    },
    Button {
        name: String,
    },
    Rotate {
        direction: String,
    },
    Keyframe,
}

enum ControlAction {
    Input(InputCmd),
    Keyframe,
}

fn to_input_cmd(req: ControlRequest, turns: u8) -> Result<ControlAction, String> {
    Ok(ControlAction::Input(match req {
        ControlRequest::Tap {
            x,
            y,
            width,
            height,
        } => {
            let (x, y) = to_device(x, y, width, height, turns)?;
            InputCmd::Tap { x, y }
        }
        ControlRequest::TouchDown {
            x,
            y,
            width,
            height,
        } => {
            let (x, y) = to_device(x, y, width, height, turns)?;
            InputCmd::TouchDown { x, y }
        }
        ControlRequest::TouchMove {
            x,
            y,
            width,
            height,
        } => {
            let (x, y) = to_device(x, y, width, height, turns)?;
            InputCmd::TouchMove { x, y }
        }
        ControlRequest::TouchUp {
            x,
            y,
            width,
            height,
        } => {
            let (x, y) = to_device(x, y, width, height, turns)?;
            InputCmd::TouchUp { x, y }
        }
        ControlRequest::Text { text } => InputCmd::Text(text),
        ControlRequest::Key {
            key,
            cmd,
            shift,
            ctrl,
            alt,
        } => {
            let (usage, needs_shift) =
                key_usage(&key).ok_or_else(|| format!("unknown key: {key}"))?;
            let mods = KeyMods {
                cmd: cmd.unwrap_or(false),
                shift: shift.unwrap_or(false) || needs_shift,
                ctrl: ctrl.unwrap_or(false),
                alt: alt.unwrap_or(false),
            };
            if mods.cmd || mods.shift || mods.ctrl || mods.alt {
                InputCmd::KeyCombo { usage, mods }
            } else {
                InputCmd::KeyUsage(usage)
            }
        }
        ControlRequest::Button { name } => {
            InputCmd::Button(button_label(&name).ok_or_else(|| format!("unknown button: {name}"))?)
        }
        ControlRequest::Rotate { direction } => {
            let dir = match direction.as_str() {
                "left" => RotateDir::Left,
                "right" => RotateDir::Right,
                _ => return Err("direction must be left or right".into()),
            };
            InputCmd::Rotate(dir)
        }
        ControlRequest::Keyframe => return Ok(ControlAction::Keyframe),
    }))
}

/// Map a displayed-space point (CSS pixels within the canvas, plus the canvas's
/// pixel dimensions) into a normalized device touch coordinate, un-rotating for
/// the device's current orientation `turns`.
fn to_device(x: f32, y: f32, width: f32, height: f32, turns: u8) -> Result<(u16, u16), String> {
    if width <= 0.0 || height <= 0.0 {
        return Err("invalid display size".into());
    }
    let dx = (x / width).clamp(0.0, 1.0);
    let dy = (y / height).clamp(0.0, 1.0);
    let (nx, ny) = unrotate_norm(dx, dy, turns);
    Ok((norm(nx), norm(ny)))
}

fn key_usage(name: &str) -> Option<(u64, bool)> {
    if name.chars().count() == 1 {
        return ascii_to_usage(name.chars().next()?);
    }
    Some((match name.to_ascii_lowercase().as_str() {
        "enter" | "return" => 0x28,
        "escape" | "esc" => 0x29,
        "backspace" => 0x2a,
        "tab" => 0x2b,
        "delete" | "del" => 0x4c,
        "right" => 0x4f,
        "left" => 0x50,
        "down" => 0x51,
        "up" => 0x52,
        "home" => 0x4a,
        "end" => 0x4d,
        "pageup" => 0x4b,
        "pagedown" => 0x4e,
        "space" => return ascii_to_usage(' '),
        _ => return None,
    }, false))
}

fn ascii_to_usage(c: char) -> Option<(u64, bool)> {
    Some(match c {
        'a'..='z' => (0x04 + (c as u64 - 'a' as u64), false),
        'A'..='Z' => (0x04 + (c as u64 - 'A' as u64), true),
        '1'..='9' => (0x1e + (c as u64 - '1' as u64), false),
        '0' => (0x27, false),
        '\n' => (0x28, false),
        '\t' => (0x2b, false),
        ' ' => (0x2c, false),
        '!' => (0x1e, true),
        '@' => (0x1f, true),
        '#' => (0x20, true),
        '$' => (0x21, true),
        '%' => (0x22, true),
        '^' => (0x23, true),
        '&' => (0x24, true),
        '*' => (0x25, true),
        '(' => (0x26, true),
        ')' => (0x27, true),
        '-' => (0x2d, false),
        '_' => (0x2d, true),
        '=' => (0x2e, false),
        '+' => (0x2e, true),
        '[' => (0x2f, false),
        '{' => (0x2f, true),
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

fn button_label(name: &str) -> Option<&'static str> {
    Some(match name.to_ascii_lowercase().replace('_', "-").as_str() {
        "home" => "home",
        "lock" | "power" | "sleep" => "lock",
        "volume-up" | "volup" => "volume-up",
        "volume-down" | "voldown" => "volume-down",
        "mute" | "ring" => "mute",
        "siri" => "siri",
        "action" => "action",
        _ => return None,
    })
}

// === App bootstrap =========================================================

/// Run the Tauri app. Called from `main.rs`. Spawns the device session on a
/// dedicated OS thread with its own multi-thread tokio runtime (the session
/// does blocking-ish device I/O and shouldn't share the Tauri runtime), then
/// builds the window and registers the IPC commands.
#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,devicehub=info".into()),
        )
        .init();

    // UDID override from the environment (optional); defaults to the first device.
    let udid = std::env::var("DEVICEHUB_UDID").ok().filter(|s| !s.is_empty());

    tauri::Builder::default()
        .setup(|_app| {
            // Bring up the WS video server + device session on its own thread +
            // runtime. `web::run` is `!Send`-shaped (its device clients hold
            // `Box<dyn ReadWrite>`), so it can't be `tokio::spawn`'d — it runs
            // inline via `block_on`. It publishes the session handles + stream URL
            // through the two closures before entering its long-running `select!`,
            // so by the time the window loads the IPC commands have live targets.
            std::thread::Builder::new()
                .name("devicehub-web".into())
                .stack_size(16 * 1024 * 1024)
                .spawn(move || {
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .enable_all()
                        .build()
                        .expect("build tokio runtime");
                    rt.block_on(web::run(
                        udid,
                        |h| {
                            let _ = HANDLES.set(h);
                        },
                        |url| {
                            let _ = STREAM_URL.set(url);
                            tracing::info!("device session ready; frontend can connect");
                        },
                    ));
                    // `web::run` returned (session ended); keep the runtime alive so
                    // a later reconnect attempt could reuse it. In practice the app
                    // is closing by then.
                    rt.block_on(std::future::pending::<()>());
                })
                .expect("spawn web thread");
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![control, stream_url, meta])
        .run(tauri::generate_context!())
        .expect("error while running DeviceHub");
}
