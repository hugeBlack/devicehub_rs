//! Tauri web session: depacketize the device's RTP/HEVC stream and forward the
//! Annex-B access units to the WebView over a localhost WebSocket (`/stream`),
//! where WebCodecs decodes them onto a `<canvas>`. Input controls do NOT go
//! through here — they're Tauri `invoke` commands in `lib.rs`, which feed the
//! same `input` channel. This intentionally bypasses the ffmpeg/RGBA pipeline.
//!
//! `run` binds axum to `127.0.0.1:0` (an OS-chosen free port) and returns that
//! port so `lib.rs` can hand the frontend the `ws://127.0.0.1:<port>/stream` URL.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    routing::get,
};
use idevice::{
    IdeviceService, ReadWrite, RsdService,
    core_device::{
        CallInfoBlob, DisplayServiceClient, Orientation as DevOrientation,
        OrientationServiceClient, PasteboardServiceClient, ReportBlock, RotationDirection,
        RtpPacket, SenderReport, build_keyframe_request, build_liveness,
        build_screen_audio_offer, build_screen_video_offer, build_start_audio_parameters,
        build_start_video_parameters, hid::{IndigoHidClient, UniversalHidServiceClient}, is_rtcp,
    },
    core_device_proxy::CoreDeviceProxy,
    provider::IdeviceProvider,
    rsd::RsdHandshake,
    tcp::handle::{AdapterHandle, UdpSocketHandle},
    usbmuxd::{UsbmuxdAddr, UsbmuxdConnection},
};
use serde::Serialize;
use tokio::sync::{Notify, broadcast, mpsc::UnboundedReceiver};

use crate::protocol::{ClipboardSlot, InputCmd, RotateDir};
use crate::session;

const CLIENT_SUPPORTED_FEATURES: u64 = 140;
const VIDEO_SENDER_PORT: u16 = 50001;
const RTCP_REPORT_INTERVAL: Duration = Duration::from_secs(1);
const KEYFRAME_DEBOUNCE: Duration = Duration::from_millis(1500);
const STALL_TIMEOUT: Duration = Duration::from_secs(3);
const SSRC_TAKEOVER_GRACE: Duration = Duration::from_millis(250);
const HEVC_NAL_HEADER_LEN: usize = 2;
const NAL_TYPE_AP: u8 = 48;
const NAL_TYPE_FU: u8 = 49;
const NAL_TYPE_VPS: u8 = 32;
const NAL_TYPE_SPS: u8 = 33;
const NAL_TYPE_PPS: u8 = 34;
const NAL_TYPE_IRAP_LOW: u8 = 16;
const NAL_TYPE_IRAP_HIGH: u8 = 23;
const ANNEXB_START_CODE: [u8; 4] = [0, 0, 0, 1];
const AUD_NAL: [u8; 3] = [0x46, 0x01, 0x50];
const MAX_REORDER_BUFFER: usize = 128;

/// Handles the IPC commands talk to: the input channel (for `control`), the
/// stream metadata (for `meta` + coordinate un-rotation), and the keyframe
/// `Notify` (for `keyframe`). The video broadcast sender is kept private to this
/// module (only the `/stream` WebSocket reads it). Built by [`run`], published to
/// `lib.rs`, and cloned cheaply (all fields are `Arc`).
#[derive(Clone)]
pub struct WebHandles {
    pub input: tokio::sync::mpsc::UnboundedSender<InputCmd>,
    pub meta: Arc<Mutex<StreamMeta>>,
    pub keyframe: Arc<Notify>,
}

#[derive(Clone)]
struct AppState {
    video: broadcast::Sender<VideoChunk>,
}

#[derive(Clone)]
struct VideoChunk {
    timestamp: u64,
    key: bool,
    width: Option<u16>,
    height: Option<u16>,
    bytes: Arc<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct StreamMeta {
    pub orientation: BrowserOrientation,
    pub turns: u8,
    pub stream_width: Option<u32>,
    pub stream_height: Option<u32>,
    pub display_width: Option<u32>,
    pub display_height: Option<u32>,
}

impl Default for StreamMeta {
    fn default() -> Self {
        Self {
            orientation: BrowserOrientation::Portrait,
            turns: 0,
            stream_width: None,
            stream_height: None,
            display_width: None,
            display_height: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum BrowserOrientation {
    Portrait,
    PortraitUpsideDown,
    LandscapeLeft,
    LandscapeRight,
}

impl BrowserOrientation {
    fn quarter_turns_cw(self) -> u8 {
        match self {
            BrowserOrientation::Portrait => 0,
            BrowserOrientation::LandscapeRight => 1,
            BrowserOrientation::PortraitUpsideDown => 2,
            BrowserOrientation::LandscapeLeft => 3,
        }
    }
}

/// Bring up the localhost WebSocket video server and the device session, running
/// them concurrently until the session ends. Binds to `127.0.0.1:0` (an
/// OS-chosen free port). Before entering its long-running `select!`, it publishes
/// the session handles and the bound stream URL through the provided closures so
/// the Tauri IPC commands (in `lib.rs`) can reach the session.
///
/// Runs the `select!` inline (no `tokio::spawn`) because the device clients hold
/// `Box<dyn ReadWrite>` bounds that aren't `Send` across a spawn boundary. The
/// caller is expected to run this on `block_on` and let it park for the app's
/// lifetime.
pub async fn run<F, G>(udid: Option<String>, publish_handles: F, publish_url: G)
where
    F: FnOnce(WebHandles),
    G: FnOnce(String),
{
    let (video_tx, _) = broadcast::channel(128);
    let (input_tx, input_rx) = tokio::sync::mpsc::unbounded_channel();
    let meta = Arc::new(Mutex::new(StreamMeta::default()));
    let keyframe = Arc::new(Notify::new());

    let handles = WebHandles {
        input: input_tx,
        meta: meta.clone(),
        keyframe: keyframe.clone(),
    };

    let app = Router::new()
        .route("/stream", get(stream_ws))
        .with_state(AppState { video: video_tx.clone() });

    let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!("failed to bind video WS port: {e}");
            return;
        }
    };
    let port = match listener.local_addr() {
        Ok(a) => a.port(),
        Err(e) => {
            tracing::error!("failed to read bound WS port: {e}");
            return;
        }
    };
    let url = format!("ws://127.0.0.1:{port}/stream");
    tracing::info!("video websocket listening on {url}");

    // Publish before the long-running select!, so the IPC commands have targets
    // by the time the window loads.
    publish_handles(handles);
    publish_url(url);

    // Inline (not spawned): the session's device clients aren't `Send`. Both
    // halves run concurrently on this task until one ends.
    tokio::select! {
        _ = web_session(udid, video_tx, input_rx, meta, keyframe) => {}
        res = axum::serve(listener, app) => {
            if let Err(e) = res {
                tracing::error!("video websocket server stopped: {e}");
            }
        }
    }
}

async fn stream_ws(ws: WebSocketUpgrade, State(state): State<AppState>) -> axum::response::Response {
    ws.on_upgrade(move |socket| stream_client(socket, state))
}

async fn stream_client(mut socket: WebSocket, state: AppState) {
    let mut rx = state.video.subscribe();
    while let Ok(chunk) = rx.recv().await {
        // 16-byte header, then the HEVC Annex-B access unit at offset 16. The
        // frontend reads timestamp@0, key@8, width@10, height@12, data@16, so the
        // header must be exactly 16 bytes (8 ts + 1 key + 1 pad + 2 w + 2 h
        // + 2 pad).
        let mut msg = Vec::with_capacity(16 + chunk.bytes.len());
        msg.extend_from_slice(&chunk.timestamp.to_be_bytes());
        msg.push(u8::from(chunk.key));
        msg.push(0);
        msg.extend_from_slice(&chunk.width.unwrap_or(0).to_be_bytes());
        msg.extend_from_slice(&chunk.height.unwrap_or(0).to_be_bytes());
        msg.push(0);
        msg.push(0);
        msg.extend_from_slice(&chunk.bytes);
        if socket.send(Message::Binary(msg.into())).await.is_err() {
            break;
        }
    }
}

async fn web_session(
    udid: Option<String>,
    video_tx: broadcast::Sender<VideoChunk>,
    mut input_rx: UnboundedReceiver<InputCmd>,
    meta: Arc<Mutex<StreamMeta>>,
    manual_keyframe: Arc<Notify>,
) {
    if let Err(e) = web_session_inner(udid, video_tx, &mut input_rx, meta, manual_keyframe).await {
        tracing::error!("web session ended: {e}");
    }
}

async fn web_session_inner(
    udid: Option<String>,
    video_tx: broadcast::Sender<VideoChunk>,
    input_rx: &mut UnboundedReceiver<InputCmd>,
    meta: Arc<Mutex<StreamMeta>>,
    manual_keyframe: Arc<Notify>,
) -> Result<(), String> {
    let provider = connect_provider(udid).await?;
    let proxy = CoreDeviceProxy::connect(&*provider)
        .await
        .map_err(|e| format!("no core device proxy: {e:?}"))?;
    let rsd_port = proxy.tunnel_info().server_rsd_port;
    let adapter = proxy
        .create_software_tunnel()
        .map_err(|e| format!("no software tunnel: {e:?}"))?;
    let mut adapter = adapter.to_async_handle();
    let stream = adapter
        .connect(rsd_port)
        .await
        .map_err(|e| format!("RSD connect failed: {e:?}"))?;
    let mut handshake = RsdHandshake::new(stream)
        .await
        .map_err(|e| format!("RSD handshake failed: {e:?}"))?;
    let our_ssrc = uuid::Uuid::new_v4().as_u128() as u32;
    let media = start_screen_media_stream(&mut adapter, &mut handshake, our_ssrc).await?;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut touch = UniversalHidServiceClient::connect_rsd(&mut adapter, &mut handshake)
        .await
        .map_err(|e| format!("no universalhidservice: {e:?}"))?;
    let mut indigo = IndigoHidClient::connect_rsd(&mut adapter, &mut handshake)
        .await
        .map_err(|e| format!("no hid.indigo: {e:?}"))?;

    // Clipboard sync is best-effort: run without it if the service is unavailable.
    let pasteboard = match PasteboardServiceClient::connect_rsd(&mut adapter, &mut handshake).await
    {
        Ok(c) => Some(c),
        Err(e) => {
            tracing::warn!("no pasteboardservice; clipboard sync disabled: {e:?}");
            None
        }
    };

    let mut orientation =
        match OrientationServiceClient::connect_rsd(&mut adapter, &mut handshake).await {
            Ok(c) => Some(c),
            Err(e) => {
                tracing::warn!("no orientation service; rotate disabled: {e:?}");
                None
            }
        };

    let _audio_udp = media.audio_udp;
    let mut display = media.client;
    let video_udp = Arc::new(media.video_udp);
    let rtcp_udp = media.rtcp_udp.map(Arc::new);
    let rtcp = Arc::new(Mutex::new(RtcpShared::default()));
    let frame_beat = Arc::new(Notify::new());
    let corruption = Arc::new(Notify::new());
    let orientation_view = WebOrientationSlot { meta: meta.clone() };
    // The "copied" toast has no Tauri UI yet; events are dropped here. The slot
    // is kept so `clipboard_task`'s signature matches the shared implementation.
    let clipboard_slot = ClipboardSlot::default();
    let cname = format!("devicehub@{}", adapter.host_ip());

    tokio::select! {
        _ = video_task(video_udp.clone(), video_tx, rtcp.clone(), frame_beat.clone(), meta.clone()) => {
            tracing::warn!("web video task ended");
        }
        _ = stall_watchdog(frame_beat, &corruption) => {}
        _ = forward_manual_keyframes(manual_keyframe, &corruption) => {}
        _ = rtcp_recv_task(rtcp_udp.clone(), rtcp.clone()) => {}
        _ = rtcp_send_task(video_udp, rtcp_udp, rtcp, our_ssrc, cname, &corruption) => {}
        _ = session::clipboard_task(pasteboard, clipboard_slot, &mut adapter, &mut handshake) => {}
        _ = web_input_loop(&mut touch, &mut indigo, &mut orientation, &orientation_view, input_rx) => {}
    }

    display.stop_media_stream().await.ok();
    Ok(())
}

struct WebOrientationSlot {
    meta: Arc<Mutex<StreamMeta>>,
}

impl WebOrientationSlot {
    fn set(&self, orientation: BrowserOrientation) {
        let turns = orientation.quarter_turns_cw();
        let mut meta = self.meta.lock().unwrap();
        meta.orientation = orientation;
        meta.turns = turns;
        update_display_dims(&mut meta);
    }
}

async fn web_input_loop(
    touch: &mut UniversalHidServiceClient<Box<dyn ReadWrite>>,
    indigo: &mut IndigoHidClient<Box<dyn ReadWrite>>,
    orientation: &mut Option<OrientationServiceClient<Box<dyn ReadWrite>>>,
    orientation_view: &WebOrientationSlot,
    input_rx: &mut UnboundedReceiver<InputCmd>,
) {
    let unused_orientation = crate::protocol::OrientationSlot::default();
    while let Some(cmd) = input_rx.recv().await {
        if matches!(cmd, InputCmd::Shutdown) {
            break;
        }
        if let InputCmd::Rotate(dir) = cmd {
            if let Some(client) = orientation {
                let direction = match dir {
                    RotateDir::Left => RotationDirection::Left,
                    RotateDir::Right => RotationDirection::Right,
                };
                match client.rotate(direction).await {
                    Ok(state) => {
                        if let Some(view) = match state.non_flat_orientation {
                            DevOrientation::Portrait => Some(BrowserOrientation::Portrait),
                            DevOrientation::PortraitUpsideDown => {
                                Some(BrowserOrientation::PortraitUpsideDown)
                            }
                            DevOrientation::LandscapeLeft => {
                                Some(BrowserOrientation::LandscapeLeft)
                            }
                            DevOrientation::LandscapeRight => {
                                Some(BrowserOrientation::LandscapeRight)
                            }
                            DevOrientation::FaceUp
                            | DevOrientation::FaceDown
                            | DevOrientation::Unknown(_) => None,
                        } {
                            orientation_view.set(view);
                        }
                    }
                    Err(e) => tracing::warn!("rotate failed: {e:?}"),
                }
            }
            continue;
        }
        if let Err(e) = session::dispatch(touch, indigo, &mut None, &unused_orientation, cmd).await
        {
            tracing::warn!("web input dispatch failed: {e:?}");
        }
    }
}

async fn video_task(
    udp: Arc<UdpSocketHandle>,
    video_tx: broadcast::Sender<VideoChunk>,
    rtcp: Arc<Mutex<RtcpShared>>,
    frame_beat: Arc<Notify>,
    meta: Arc<Mutex<StreamMeta>>,
) {
    let mut depacketizer = WebHevcDepacketizer::new();
    let mut locked_ssrc: Option<u32> = None;
    let mut last_locked = Instant::now();
    let mut sent_frames = 0u64;
    loop {
        match udp.recv().await {
            Ok(dg) => {
                let now = Instant::now();
                if is_rtcp(&dg.data) {
                    rtcp.lock()
                        .unwrap()
                        .note_inbound(&dg.data, dg.source_port, false, now);
                    continue;
                }
                let Some(pkt) = RtpPacket::parse(&dg.data) else {
                    continue;
                };
                match locked_ssrc {
                    Some(s) if s == pkt.ssrc => last_locked = now,
                    Some(s) => {
                        if now.duration_since(last_locked) < SSRC_TAKEOVER_GRACE {
                            continue;
                        }
                        tracing::info!("web RTP stream {s:#x} migrated to {:#x}", pkt.ssrc);
                        depacketizer = WebHevcDepacketizer::new();
                        locked_ssrc = Some(pkt.ssrc);
                        last_locked = now;
                        let mut s = rtcp.lock().unwrap();
                        s.media_ssrc = Some(pkt.ssrc);
                        s.stats = RtpStats::default();
                    }
                    None => {
                        locked_ssrc = Some(pkt.ssrc);
                        last_locked = now;
                    }
                }
                {
                    let mut s = rtcp.lock().unwrap();
                    s.media_ssrc.get_or_insert(pkt.ssrc);
                    s.stats.on_packet(pkt.sequence_number);
                    if pkt.marker {
                        s.frames = s.frames.wrapping_add(1);
                    }
                }
                if let Some(chunk) =
                    depacketizer.push(pkt.sequence_number, pkt.timestamp, pkt.marker, pkt.payload)
                {
                    update_stream_dims_from_annexb(&chunk.bytes, &meta);
                    let (width, height) = {
                        let meta = meta.lock().unwrap();
                        (
                            meta.stream_width.and_then(|w| u16::try_from(w).ok()),
                            meta.stream_height.and_then(|h| u16::try_from(h).ok()),
                        )
                    };
                    frame_beat.notify_one();
                    let _ = video_tx.send(VideoChunk {
                        timestamp: sent_frames * 16_667,
                        key: chunk.key,
                        width,
                        height,
                        bytes: Arc::new(chunk.bytes),
                    });
                    sent_frames = sent_frames.wrapping_add(1);
                }
            }
            Err(e) => {
                tracing::warn!("web video udp recv error: {e:?}");
                break;
            }
        }
    }
}

struct WebVideoAccessUnit {
    key: bool,
    bytes: Vec<u8>,
}

struct WebHevcDepacketizer {
    reorder: std::collections::BTreeMap<u16, (u32, bool, Vec<u8>)>,
    next_seq: Option<u16>,
    current_ts: Option<u32>,
    current: Vec<u8>,
    current_key: bool,
    fu_buffer: Vec<u8>,
    fu_active: bool,
    vps: Option<Vec<u8>>,
    sps: Option<Vec<u8>>,
    pps: Option<Vec<u8>>,
}

impl WebHevcDepacketizer {
    fn new() -> Self {
        Self {
            reorder: std::collections::BTreeMap::new(),
            next_seq: None,
            current_ts: None,
            current: Vec::new(),
            current_key: false,
            fu_buffer: Vec::new(),
            fu_active: false,
            vps: None,
            sps: None,
            pps: None,
        }
    }

    fn push(
        &mut self,
        seq: u16,
        timestamp: u32,
        marker: bool,
        payload: &[u8],
    ) -> Option<WebVideoAccessUnit> {
        if self.next_seq.is_none() {
            self.next_seq = Some(seq);
        }
        if let Some(next) = self.next_seq
            && seq_less_than(seq, next)
        {
            return None;
        }
        self.reorder
            .insert(seq, (timestamp, marker, payload.to_vec()));
        if self.reorder.len() > MAX_REORDER_BUFFER
            && let Some((&lowest, _)) = self.reorder.iter().next()
        {
            self.reset_fu();
            self.next_seq = Some(lowest);
        }

        let mut finished = None;
        while let Some(next) = self.next_seq {
            let Some((ts, marker, payload)) = self.reorder.remove(&next) else {
                break;
            };
            self.next_seq = Some(next.wrapping_add(1));

            if self.current_ts.is_none() {
                self.current_ts = Some(ts);
            } else if self.current_ts != Some(ts) && !self.current.is_empty() {
                finished = self.finish_current();
                self.current_ts = Some(ts);
            }

            self.process_payload(&payload);
            if marker && self.current_ts == Some(ts) {
                finished = self.finish_current();
            }
        }

        finished
    }

    fn process_payload(&mut self, payload: &[u8]) {
        if payload.len() < HEVC_NAL_HEADER_LEN {
            return;
        }
        match nal_type(payload[0]) {
            NAL_TYPE_AP => self.process_aggregation(payload),
            NAL_TYPE_FU => self.process_fragmentation(payload),
            _ => {
                self.reset_fu();
                self.emit_nal(payload);
            }
        }
    }

    fn process_aggregation(&mut self, payload: &[u8]) {
        self.reset_fu();
        let mut off = HEVC_NAL_HEADER_LEN;
        while off + 2 <= payload.len() {
            let size = u16::from_be_bytes([payload[off], payload[off + 1]]) as usize;
            off += 2;
            let Some(nal) = payload.get(off..off + size) else {
                break;
            };
            self.emit_nal(nal);
            off += size;
        }
    }

    fn process_fragmentation(&mut self, payload: &[u8]) {
        if payload.len() < HEVC_NAL_HEADER_LEN + 1 {
            return;
        }
        let fu_header = payload[2];
        let start = fu_header & 0x80 != 0;
        let end = fu_header & 0x40 != 0;
        let fu_type = fu_header & 0x3f;
        let fragment = &payload[3..];

        if start {
            let b0 = (payload[0] & 0x81) | (fu_type << 1);
            let b1 = payload[1];
            self.fu_buffer.clear();
            self.fu_buffer.push(b0);
            self.fu_buffer.push(b1);
            self.fu_buffer.extend_from_slice(fragment);
            self.fu_active = true;
        } else if self.fu_active {
            self.fu_buffer.extend_from_slice(fragment);
        } else {
            return;
        }

        if end && self.fu_active {
            let nal = std::mem::take(&mut self.fu_buffer);
            self.fu_active = false;
            self.emit_nal(&nal);
        }
    }

    fn emit_nal(&mut self, nal: &[u8]) {
        if nal.len() < HEVC_NAL_HEADER_LEN {
            return;
        }
        let t = nal_type(nal[0]);
        match t {
            NAL_TYPE_VPS => {
                self.vps = Some(nal.to_vec());
            }
            NAL_TYPE_SPS => {
                self.sps = Some(nal.to_vec());
            }
            NAL_TYPE_PPS => {
                self.pps = Some(nal.to_vec());
            }
            _ => {}
        }

        if is_irap(t) {
            self.current_key = true;
        }

        self.write_nal(nal);
    }

    fn write_nal(&mut self, nal: &[u8]) {
        self.current.extend_from_slice(&ANNEXB_START_CODE);
        self.current.extend_from_slice(nal);
    }

    fn finish_current(&mut self) -> Option<WebVideoAccessUnit> {
        if self.current.is_empty() {
            self.current_ts = None;
            self.current_key = false;
            return None;
        }
        self.current_ts.take()?;
        let key = self.current_key;
        self.current_key = false;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&ANNEXB_START_CODE);
        bytes.extend_from_slice(&AUD_NAL);
        if key {
            for set in [&self.vps, &self.sps, &self.pps].into_iter().flatten() {
                bytes.extend_from_slice(&ANNEXB_START_CODE);
                bytes.extend_from_slice(set);
            }
        }
        bytes.extend_from_slice(&self.current);
        self.current.clear();
        Some(WebVideoAccessUnit { key, bytes })
    }

    fn reset_fu(&mut self) {
        self.fu_buffer.clear();
        self.fu_active = false;
    }
}

#[inline]
fn nal_type(nal_header_byte0: u8) -> u8 {
    (nal_header_byte0 >> 1) & 0x3f
}

#[inline]
fn is_irap(t: u8) -> bool {
    (NAL_TYPE_IRAP_LOW..=NAL_TYPE_IRAP_HIGH).contains(&t)
}

#[inline]
fn seq_less_than(a: u16, b: u16) -> bool {
    let diff = b.wrapping_sub(a);
    diff != 0 && diff < 0x8000
}

fn update_stream_dims_from_annexb(buf: &[u8], meta: &Arc<Mutex<StreamMeta>>) {
    for nal in annexb_nals(buf) {
        if nal.len() < 2 || ((nal[0] >> 1) & 0x3f) != 33 {
            continue;
        }
        if let Some((w, h)) = parse_hevc_sps_dimensions(nal) {
            let mut meta = meta.lock().unwrap();
            if meta.stream_width != Some(w) || meta.stream_height != Some(h) {
                meta.stream_width = Some(w);
                meta.stream_height = Some(h);
                update_display_dims(&mut meta);
                tracing::info!(
                    "web stream dimensions from HEVC SPS: {}x{} (display {:?}x{:?})",
                    w,
                    h,
                    meta.display_width,
                    meta.display_height
                );
            }
        }
    }
}

fn update_display_dims(meta: &mut StreamMeta) {
    let (Some(w), Some(h)) = (meta.stream_width, meta.stream_height) else {
        meta.display_width = None;
        meta.display_height = None;
        return;
    };
    let (dw, dh) = if meta.turns % 2 == 1 { (h, w) } else { (w, h) };
    meta.display_width = Some(dw);
    meta.display_height = Some(dh);
}

fn annexb_nals(buf: &[u8]) -> Vec<&[u8]> {
    let mut ranges = Vec::new();
    let mut i = 0;
    let mut current: Option<usize> = None;
    while i + 3 <= buf.len() {
        let start_len = if i + 4 <= buf.len() && buf[i..].starts_with(&[0, 0, 0, 1]) {
            4
        } else if buf[i..].starts_with(&[0, 0, 1]) {
            3
        } else {
            i += 1;
            continue;
        };
        if let Some(start) = current {
            ranges.push(&buf[start..i]);
        }
        current = Some(i + start_len);
        i += start_len;
    }
    if let Some(start) = current
        && start < buf.len()
    {
        ranges.push(&buf[start..]);
    }
    ranges
}

fn parse_hevc_sps_dimensions(nal: &[u8]) -> Option<(u32, u32)> {
    if nal.len() <= 2 {
        return None;
    }
    let rbsp = ebsp_to_rbsp(&nal[2..]);
    let mut r = BitReader::new(&rbsp);

    r.read_bits(4)?; // sps_video_parameter_set_id
    let max_sub_layers_minus1 = r.read_bits(3)? as usize;
    r.read_bit()?; // sps_temporal_id_nesting_flag
    skip_profile_tier_level(&mut r, max_sub_layers_minus1)?;
    r.read_ue()?; // sps_seq_parameter_set_id
    let chroma_format_idc = r.read_ue()?;
    if chroma_format_idc == 3 {
        r.read_bit()?; // separate_colour_plane_flag
    }
    let pic_width = r.read_ue()?;
    let pic_height = r.read_ue()?;
    let conformance_window_flag = r.read_bit()?;
    let mut left = 0;
    let mut right = 0;
    let mut top = 0;
    let mut bottom = 0;
    if conformance_window_flag {
        left = r.read_ue()?;
        right = r.read_ue()?;
        top = r.read_ue()?;
        bottom = r.read_ue()?;
    }

    let (sub_width_c, sub_height_c) = match chroma_format_idc {
        0 | 3 => (1, 1),
        1 => (2, 2),
        2 => (2, 1),
        _ => (1, 1),
    };
    let width = pic_width.saturating_sub((left + right) * sub_width_c);
    let height = pic_height.saturating_sub((top + bottom) * sub_height_c);
    if width == 0 || height == 0 {
        None
    } else {
        Some((width, height))
    }
}

fn skip_profile_tier_level(r: &mut BitReader<'_>, max_sub_layers_minus1: usize) -> Option<()> {
    r.read_bits(2)?; // general_profile_space
    r.read_bit()?; // general_tier_flag
    r.read_bits(5)?; // general_profile_idc
    r.read_bits(32)?; // general_profile_compatibility_flags
    r.read_bits(48)?; // constraint flags
    r.read_bits(8)?; // general_level_idc

    let mut sub_layer_profile_present = [false; 8];
    let mut sub_layer_level_present = [false; 8];
    for i in 0..max_sub_layers_minus1 {
        sub_layer_profile_present[i] = r.read_bit()?;
        sub_layer_level_present[i] = r.read_bit()?;
    }
    if max_sub_layers_minus1 > 0 {
        for _ in max_sub_layers_minus1..8 {
            r.read_bits(2)?; // reserved_zero_2bits
        }
    }
    for i in 0..max_sub_layers_minus1 {
        if sub_layer_profile_present[i] {
            r.read_bits(2)?;
            r.read_bit()?;
            r.read_bits(5)?;
            r.read_bits(32)?;
            r.read_bits(48)?;
        }
        if sub_layer_level_present[i] {
            r.read_bits(8)?;
        }
    }
    Some(())
}

fn ebsp_to_rbsp(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut zeros = 0;
    for &b in bytes {
        if zeros == 2 && b == 0x03 {
            zeros = 0;
            continue;
        }
        out.push(b);
        zeros = if b == 0 { zeros + 1 } else { 0 };
    }
    out
}

struct BitReader<'a> {
    bytes: &'a [u8],
    bit: usize,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, bit: 0 }
    }

    fn read_bit(&mut self) -> Option<bool> {
        if self.bit >= self.bytes.len() * 8 {
            return None;
        }
        let b = self.bytes[self.bit / 8];
        let v = (b >> (7 - (self.bit % 8))) & 1;
        self.bit += 1;
        Some(v != 0)
    }

    fn read_bits(&mut self, n: usize) -> Option<u64> {
        let mut v = 0;
        for _ in 0..n {
            v = (v << 1) | u64::from(self.read_bit()?);
        }
        Some(v)
    }

    fn read_ue(&mut self) -> Option<u32> {
        let mut leading_zero_bits = 0;
        while !self.read_bit()? {
            leading_zero_bits += 1;
            if leading_zero_bits > 31 {
                return None;
            }
        }
        let suffix = if leading_zero_bits == 0 {
            0
        } else {
            self.read_bits(leading_zero_bits)? as u32
        };
        Some((1u32 << leading_zero_bits) - 1 + suffix)
    }
}

async fn forward_manual_keyframes(manual: Arc<Notify>, corruption: &Notify) {
    loop {
        manual.notified().await;
        corruption.notify_one();
    }
}

async fn stall_watchdog(frame_beat: Arc<Notify>, corruption: &Notify) {
    loop {
        if tokio::time::timeout(STALL_TIMEOUT, frame_beat.notified())
            .await
            .is_err()
        {
            corruption.notify_one();
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
enum RtcpPeer {
    #[default]
    Unknown,
    Mux(u16),
    Separate(u16),
}

#[derive(Debug, Clone, Copy)]
struct SrEcho {
    ntp_middle: u32,
    received_at: Instant,
}

#[derive(Debug, Default)]
struct RtpStats {
    initialized: bool,
    base_seq: u32,
    ext_max: u32,
    received: u32,
    expected_prior: u32,
    received_prior: u32,
}

impl RtpStats {
    fn on_packet(&mut self, seq: u16) {
        let seq = seq as u32;
        if !self.initialized {
            self.initialized = true;
            self.base_seq = seq;
            self.ext_max = seq;
            self.received = 1;
            return;
        }
        let cycles = self.ext_max & !0xffff;
        let max_lo = self.ext_max & 0xffff;
        let ext = if seq >= max_lo {
            if seq - max_lo < 0x8000 {
                cycles | seq
            } else {
                cycles.wrapping_sub(0x10000) | seq
            }
        } else if max_lo - seq < 0x8000 {
            cycles | seq
        } else {
            (cycles + 0x10000) | seq
        };
        if ext > self.ext_max {
            self.ext_max = ext;
        }
        self.received += 1;
    }

    fn report_block(&mut self, source_ssrc: u32, lsr: u32, dlsr: u32) -> ReportBlock {
        let expected = self.ext_max.wrapping_sub(self.base_seq).wrapping_add(1);
        let cumulative_lost = expected.saturating_sub(self.received);
        let expected_interval = expected.wrapping_sub(self.expected_prior);
        let received_interval = self.received.wrapping_sub(self.received_prior);
        self.expected_prior = expected;
        self.received_prior = self.received;
        let lost_interval = expected_interval.saturating_sub(received_interval);
        let fraction_lost = if expected_interval == 0 || lost_interval == 0 {
            0
        } else {
            ((lost_interval << 8) / expected_interval) as u8
        };
        ReportBlock {
            source_ssrc,
            fraction_lost,
            cumulative_lost: cumulative_lost & 0x00ff_ffff,
            highest_seq: self.ext_max,
            jitter: 0,
            lsr,
            dlsr,
        }
    }
}

#[derive(Default)]
struct RtcpShared {
    media_ssrc: Option<u32>,
    stats: RtpStats,
    sr_echo: Option<SrEcho>,
    peer: RtcpPeer,
    frames: u32,
}

impl RtcpShared {
    fn note_inbound(&mut self, buf: &[u8], source_port: u16, separate: bool, now: Instant) {
        self.peer = if separate {
            RtcpPeer::Separate(source_port)
        } else {
            RtcpPeer::Mux(source_port)
        };
        if let Some(sr) = SenderReport::parse_first(buf) {
            self.sr_echo = Some(SrEcho {
                ntp_middle: sr.ntp_middle,
                received_at: now,
            });
            self.media_ssrc.get_or_insert(sr.ssrc);
        }
    }

    fn report_blocks(&mut self, now: Instant) -> Vec<ReportBlock> {
        let Some(ssrc) = self.media_ssrc else {
            return Vec::new();
        };
        let (lsr, dlsr) = match self.sr_echo {
            Some(e) => {
                let delay = now.saturating_duration_since(e.received_at);
                (e.ntp_middle, (delay.as_secs_f64() * 65536.0) as u32)
            }
            None => (0, 0),
        };
        vec![self.stats.report_block(ssrc, lsr, dlsr)]
    }
}

async fn rtcp_recv_task(udp: Option<Arc<UdpSocketHandle>>, rtcp: Arc<Mutex<RtcpShared>>) {
    let Some(udp) = udp else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        match udp.recv().await {
            Ok(dg) => {
                if is_rtcp(&dg.data) {
                    rtcp.lock().unwrap().note_inbound(
                        &dg.data,
                        dg.source_port,
                        true,
                        Instant::now(),
                    );
                }
            }
            Err(e) => {
                tracing::warn!("web rtcp udp recv error: {e:?}");
                break;
            }
        }
    }
}

async fn rtcp_send_task(
    rtp_udp: Arc<UdpSocketHandle>,
    rtcp_udp: Option<Arc<UdpSocketHandle>>,
    rtcp: Arc<Mutex<RtcpShared>>,
    our_ssrc: u32,
    cname: String,
    corruption: &Notify,
) {
    let send = |peer: RtcpPeer, pkt: Vec<u8>| {
        let rtp_udp = rtp_udp.clone();
        let rtcp_udp = rtcp_udp.clone();
        async move {
            match peer {
                RtcpPeer::Mux(port) => {
                    rtp_udp.send_to(port, pkt).await.ok();
                }
                RtcpPeer::Separate(port) => {
                    if let Some(s) = &rtcp_udp {
                        s.send_to(port, pkt).await.ok();
                    }
                }
                RtcpPeer::Unknown => {
                    rtp_udp.send_to(VIDEO_SENDER_PORT, pkt.clone()).await.ok();
                    if let Some(s) = &rtcp_udp {
                        s.send_to(VIDEO_SENDER_PORT + 1, pkt).await.ok();
                    }
                }
            }
        }
    };
    let mut fir_seq: u8 = 0;
    let mut rr_tick = tokio::time::interval(RTCP_REPORT_INTERVAL);
    loop {
        tokio::select! {
            _ = rr_tick.tick() => {
                let (peer, pkt) = {
                    let mut s = rtcp.lock().unwrap();
                    let blocks = s.report_blocks(Instant::now());
                    (s.peer, build_liveness(our_ssrc, &cname, &blocks))
                };
                send(peer, pkt).await;
            }
            _ = corruption.notified() => {
                let built = {
                    let mut s = rtcp.lock().unwrap();
                    match s.media_ssrc {
                        Some(media_ssrc) => {
                            let blocks = s.report_blocks(Instant::now());
                            fir_seq = fir_seq.wrapping_add(1);
                            Some((s.peer, build_keyframe_request(
                                our_ssrc, &cname, media_ssrc, &blocks, fir_seq,
                            )))
                        }
                        None => None,
                    }
                };
                if let Some((peer, pkt)) = built {
                    send(peer, pkt).await;
                }
                tokio::time::sleep(KEYFRAME_DEBOUNCE).await;
            }
        }
    }
}

struct ScreenMediaStream {
    client: DisplayServiceClient<Box<dyn ReadWrite>>,
    audio_udp: UdpSocketHandle,
    video_udp: UdpSocketHandle,
    rtcp_udp: Option<UdpSocketHandle>,
}

async fn start_screen_media_stream(
    adapter: &mut AdapterHandle,
    handshake: &mut RsdHandshake,
    our_ssrc: u32,
) -> Result<ScreenMediaStream, String> {
    let mut client = DisplayServiceClient::connect_rsd(adapter, handshake)
        .await
        .map_err(|e| format!("no display service: {e:?}"))?;
    let audio_udp = adapter
        .bind_udp(0)
        .await
        .map_err(|e| format!("bind_udp(audio) failed: {e:?}"))?;
    let video_udp = adapter
        .bind_udp(0)
        .await
        .map_err(|e| format!("bind_udp(video) failed: {e:?}"))?;
    let receiver_ip = adapter.host_ip().to_string();
    let audio_receiver_port = audio_udp.local_port();
    let receiver_port = video_udp.local_port();
    let sender_ip = adapter.peer_ip().to_string();
    let rtcp_udp = adapter.bind_udp(receiver_port + 1).await.ok();
    let session_id = uuid::Uuid::new_v4();
    let audio_call_id = uuid::Uuid::new_v4().to_string().to_uppercase();
    let audio_offer = build_screen_audio_offer(&audio_call_id, &call_info())
        .map_err(|e| format!("audio offer build failed: {e:?}"))?;
    let audio_params = build_start_audio_parameters(
        &receiver_ip,
        audio_receiver_port,
        &sender_ip,
        50000,
        audio_offer,
        CLIENT_SUPPORTED_FEATURES,
        session_id,
    );
    client
        .start_media_stream(audio_params)
        .await
        .map_err(|e| format!("audio startMediaStream failed: {e:?}"))?;
    let call_id = uuid::Uuid::new_v4().to_string().to_uppercase();
    let offer = build_screen_video_offer(&call_id, &call_info(), our_ssrc)
        .map_err(|e| format!("video offer build failed: {e:?}"))?;
    let params = build_start_video_parameters(
        &receiver_ip,
        receiver_port,
        &sender_ip,
        VIDEO_SENDER_PORT,
        offer,
        CLIENT_SUPPORTED_FEATURES,
        1,
        session_id,
    );
    client
        .start_media_stream(params)
        .await
        .map_err(|e| format!("video startMediaStream failed: {e:?}"))?;
    Ok(ScreenMediaStream {
        client,
        audio_udp,
        video_udp,
        rtcp_udp,
    })
}

fn call_info() -> CallInfoBlob {
    CallInfoBlob {
        call_id: 0,
        client_version: 1,
        device_type: "Mac17,7".into(),
        framework_version: "2205.3.1".into(),
        os_version: "25F71".into(),
        device_name: None,
        audio_device_uid: None,
    }
}

async fn connect_provider(udid: Option<String>) -> Result<Box<dyn IdeviceProvider>, String> {
    let mut usbmuxd = UsbmuxdConnection::default()
        .await
        .map_err(|e| format!("unable to connect to usbmuxd: {e:?}"))?;
    let addr = UsbmuxdAddr::from_env_var().map_err(|e| format!("bad usbmuxd addr: {e:?}"))?;
    let dev = match udid {
        Some(udid) => usbmuxd
            .get_device(&udid)
            .await
            .map_err(|e| format!("device {udid} not found: {e:?}"))?,
        None => usbmuxd
            .get_devices()
            .await
            .map_err(|e| format!("unable to list devices: {e:?}"))?
            .into_iter()
            .next()
            .ok_or_else(|| "no devices connected".to_string())?,
    };
    Ok(Box::new(dev.to_provider(addr, "devicehub_rs_web")))
}
