// Shared types for the Tauri web session: input commands, coordinate helpers,
// orientation, and the clipboard-activity slot. The GUI/VNC-specific slots
// (frames, status, device list, VNC control, ...) were removed with those modes.

use std::sync::{Arc, Mutex};

/// A control command from the frontend to the device session.
///
/// Touch coordinates are normalized `0..=65535` across the screen
/// (resolution-independent), so the UI needn't know the device's pixel size.
#[derive(Debug, Clone)]
pub enum InputCmd {
    /// A tap at a normalized point.
    Tap {
        x: u16,
        y: u16,
    },
    /// Live touch phases for a continuous gesture: preserves velocity, allows
    /// press-and-hold, and lets iOS apply its own momentum on release.
    TouchDown {
        x: u16,
        y: u16,
    },
    TouchMove {
        x: u16,
        y: u16,
    },
    TouchUp {
        x: u16,
        y: u16,
    },
    /// Type printable text.
    Text(String),
    /// Press a single HID Keyboard/Keypad usage (enter, arrows...).
    KeyUsage(u64),
    /// Press a key with modifiers held (e.g. ⌘C); iOS reads these as
    /// hardware-keyboard shortcuts (⌘H home, ⌘Space search...).
    KeyCombo {
        usage: u64,
        mods: KeyMods,
    },
    /// Press a named hardware button for its default hold duration (see `NAMED_BUTTONS`).
    Button(&'static str),
    /// Press and hold a named hardware button until the matching `ButtonUp`.
    ButtonDown(&'static str),
    ButtonUp(&'static str),
    /// Rotate the device 90° via the CoreDevice orientation service.
    Rotate(RotateDir),
    /// Stop the media stream and tear the session down.
    Shutdown,
}

/// Which way to rotate the device by 90°.
#[derive(Debug, Clone, Copy)]
pub enum RotateDir {
    Left,
    Right,
}

/// The device's screen orientation, reported by the CoreDevice orientation service.
///
/// The video always arrives in native (portrait) orientation — the content is
/// rotated *within* a portrait frame, not the frame itself. The session uses this
/// to inverse-rotate pointer coords back into the device's touch space.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Orientation {
    #[default]
    Portrait,
    PortraitUpsideDown,
    LandscapeLeft,
    LandscapeRight,
}

impl Orientation {
    /// Quarter-turns *clockwise* to show the native-portrait frame upright. The
    /// `Landscape{Left,Right}` → turn assignment was verified against a device.
    pub fn quarter_turns_cw(self) -> u8 {
        match self {
            Orientation::Portrait => 0,
            Orientation::LandscapeRight => 1,
            Orientation::PortraitUpsideDown => 2,
            Orientation::LandscapeLeft => 3,
        }
    }
}

/// The device's current screen orientation, shared from the session to the frontend.
#[derive(Clone, Default)]
pub struct OrientationSlot(Arc<Mutex<Orientation>>);

impl OrientationSlot {
    pub fn set(&self, o: Orientation) {
        *self.0.lock().unwrap() = o;
    }

    pub fn get(&self) -> Orientation {
        *self.0.lock().unwrap()
    }
}

/// Keyboard modifiers held during a [`InputCmd::KeyCombo`].
#[derive(Debug, Clone, Copy, Default)]
pub struct KeyMods {
    pub cmd: bool,
    pub shift: bool,
    pub ctrl: bool,
    pub alt: bool,
}

/// Clamp a `0.0..=1.0` fraction to a normalized `0..=65535` touch coordinate.
pub fn norm(frac: f32) -> u16 {
    (frac.clamp(0.0, 1.0) * 65535.0).round() as u16
}

/// Inverse-map a point in the *displayed* (upright) normalized space back into
/// the device's *native* (unrotated framebuffer) normalized space.
///
/// The native (portrait) space is also the touch space, so upright points must
/// be un-rotated before sending; this doubles as the UV mapping for rendering.
/// The `Landscape{Left,Right}` mapping was verified against a device.
pub fn unrotate_norm(dx: f32, dy: f32, turns: u8) -> (f32, f32) {
    match turns % 4 {
        0 => (dx, dy),
        1 => (dy, 1.0 - dx),
        2 => (1.0 - dx, 1.0 - dy),
        _ => (1.0 - dy, dx),
    }
}

// === Clipboard activity ===

/// A clipboard sync event, surfaced as a transient "copied" indicator. The
/// Tauri frontend currently drops these (no toast wired up), but the slot stays
/// so the clipboard task's signature is unchanged.
#[derive(Clone)]
pub struct ClipboardEvent {
    /// `true` if the text came *from* the device, `false` if pushed host → device.
    pub from_device: bool,
    pub preview: String,
}

/// The most recent [`ClipboardEvent`]; the frontend `take`s it for a transient
/// indicator (unused in the Tauri UI for now, but kept for API parity).
#[derive(Clone, Default)]
pub struct ClipboardSlot(Arc<Mutex<Option<ClipboardEvent>>>);

impl ClipboardSlot {
    pub fn set(&self, event: ClipboardEvent) {
        *self.0.lock().unwrap() = Some(event);
    }

    pub fn take(&self) -> Option<ClipboardEvent> {
        self.0.lock().unwrap().take()
    }
}

/// Single-line clipboard preview: collapse whitespace and truncate to `max` chars.
pub fn clipboard_preview(text: &str, max: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > max {
        let mut s: String = collapsed.chars().take(max).collect();
        s.push_str("...");
        s
    } else {
        collapsed
    }
}
