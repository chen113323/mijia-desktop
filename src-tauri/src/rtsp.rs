//! Built-in RTSP server (RTP-over-TCP, H.264 and H.265).
//!
//! Exposes logged-in cameras as `rtsp://<bind>:<port>/<did>`. Streams are
//! created on demand when a client asks for a DID and shut down after an idle
//! period, so enabling the server does not keep every camera connected. Each
//! camera uses the desktop app's shared `camera::Connections` registry: when the
//! app already previews a camera the RTSP worker attaches as a shared-live
//! mirror, and when RTSP owns the camera the app can attach as a mirror too.
//! The TS chunks emitted as `media` events are demuxed back into Annex-B frames
//! and packetized into RTP (RFC 6184 FU-A / RFC 7798) over the RTSP TCP
//! connection (interleaved channels 0/1). No transcoding: the camera's own
//! stream is forwarded as-is, so CPU cost stays low.
//!
//! Logs go to stderr with a `[rtsp]` prefix and never contain credentials.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{broadcast, mpsc, Notify};
use tokio_util::sync::CancellationToken;

use crate::app_settings::{RtspSettings, Store};
use crate::auth;
use crate::camera;
use crate::camera::power;
use crate::cloud::Cloud;
use crate::error::{AppError, Result};
use crate::models::{Device, Home};
use crate::spec::SpecRepository;

const RTP_MTU: usize = 1400;
const RTP_PAYLOAD_TYPE: u8 = 96;
const DESCRIBE_WAIT: Duration = Duration::from_secs(15);
/// On-demand streaming: a camera session is closed after this long without any
/// RTSP client attached.
const IDLE_TTL: Duration = Duration::from_secs(60);
const REAP_INTERVAL: Duration = Duration::from_secs(5);
/// Hard limits so a LAN client (or a port scanner) cannot spawn unbounded
/// connections or camera workers.
const MAX_CONNECTIONS: usize = 32;
const MAX_STREAMS: usize = 16;
/// A connection that has not issued PLAY is closed after this long.
const SESSION_IDLE: Duration = Duration::from_secs(60);
/// A playing connection without any RTSP request for this long is reclaimed.
const PLAYING_IDLE: Duration = Duration::from_secs(600);
/// Maximum size of a single RTSP request line or header line.
const MAX_LINE: usize = 4096;
/// A client that stops reading must not block the connection task forever.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Log file cap before rotating to `rtsp.log.1`.
const LOG_MAX_BYTES: u64 = 2 * 1024 * 1024;

fn log_path() -> Option<PathBuf> {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    PATH.get_or_init(|| {
        Some(
            dirs::data_local_dir()?
                .join("io.mijiadesktop.client")
                .join("rtsp.log"),
        )
    })
    .clone()
}

/// Append a diagnostic line to `rtsp.log` as well as stderr: release builds use
/// the Windows GUI subsystem, so stderr is not visible anywhere.
fn elog(msg: impl AsRef<str>) {
    let line = format!(
        "{} [rtsp] {}\n",
        chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
        msg.as_ref()
    );
    eprint!("{line}");
    let Some(path) = log_path() else { return };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if std::fs::metadata(&path).is_ok_and(|meta| meta.len() > LOG_MAX_BYTES) {
        let _ = std::fs::rename(&path, path.with_extension("log.1"));
    }
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        use std::io::Write;
        let _ = file.write_all(line.as_bytes());
    }
}

fn mask(did: &str) -> String {
    let chars: Vec<char> = did.chars().collect();
    if chars.len() <= 6 {
        "***".to_string()
    } else {
        let head: String = chars[..4].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}****{tail}")
    }
}

fn next_id() -> u32 {
    static BASE: OnceLock<u32> = OnceLock::new();
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    // Unpredictable per-process base so session ids / SSRCs cannot be guessed.
    let base = *BASE.get_or_init(rand::random::<u32>);
    base.wrapping_add(COUNTER.fetch_add(0x9e37_79b9, Ordering::Relaxed))
}

/// Best-effort primary IPv4 address of this machine (no packet is sent; the
/// UDP connect only asks the OS which interface would route outbound traffic).
fn local_ipv4() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}

fn io_error(context: &str, error: impl std::fmt::Display) -> AppError {
    AppError::new("rtspIo", format!("{context}: {error}"), false)
}

// ---------------------------------------------------------------------------
// Settings -> running server
// ---------------------------------------------------------------------------

/// Owns the RTSP server lifecycle; `apply` is idempotent and called whenever
/// application settings change or the app starts.
pub struct Manager {
    settings: Arc<Store>,
    connections: Arc<camera::Connections>,
    state: Mutex<Option<Running>>,
    last_error: Mutex<Option<String>>,
    /// Serializes `apply`/`stop` so concurrent settings changes cannot race on
    /// the listening socket.
    operation: tokio::sync::Mutex<()>,
}

struct Running {
    addr: SocketAddr,
    settings: Mutex<RtspSettings>,
    hub: Arc<Hub>,
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Manager {
    pub fn new(settings: Arc<Store>) -> Self {
        Self::with_connections(settings, Arc::new(camera::Connections::default()))
    }

    /// Share the desktop app's camera connection registry so RTSP and the
    /// preview windows coordinate instead of opening competing sessions.
    pub(crate) fn with_connections(
        settings: Arc<Store>,
        connections: Arc<camera::Connections>,
    ) -> Self {
        Self {
            settings,
            connections,
            state: Mutex::new(None),
            last_error: Mutex::new(None),
            operation: tokio::sync::Mutex::new(()),
        }
    }

    pub fn status(&self) -> serde_json::Value {
        let settings = self.settings.get().rtsp;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let error = self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(run) = guard.as_ref() {
            let bind = run.addr.ip();
            let host = if bind.is_unspecified() {
                local_ipv4().map(|ip| ip.to_string()).unwrap_or_else(|| "0.0.0.0".to_string())
            } else {
                bind.to_string()
            };
            return serde_json::json!({
                "state": "running",
                "port": run.addr.port(),
                "bind": bind.to_string(),
                "host": host,
                "error": error,
                "streams": run.hub.status(&host, run.addr.port()),
            });
        }
        let state = if !settings.enabled {
            "stopped"
        } else if error.is_some() {
            "error"
        } else {
            "starting"
        };
        serde_json::json!({
            "state": state,
            "port": settings.port,
            "bind": settings.bind,
            "error": error,
            "streams": [],
        })
    }

    /// Apply the current settings: stop the old server (if any) and start a new
    /// one when enabled. When only the quality changed the listener is kept and
    /// camera streams are restarted instead of rebinding the port.
    pub async fn apply(&self) {
        let _operation = self.operation.lock().await;
        let settings = self.settings.get().rtsp;
        if !settings.enabled {
            self.stop_locked().await;
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return;
        }
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(run) = guard.as_ref() {
                if run.addr.port() == settings.port && run.addr.ip().to_string() == settings.bind {
                    let mut current = run.settings.lock().unwrap_or_else(|e| e.into_inner());
                    if current.quality != settings.quality {
                        run.hub.change_quality(&settings.quality);
                        *current = settings.clone();
                    }
                    *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                    return;
                }
            }
        }
        let previous = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|run| run.settings.lock().unwrap_or_else(|e| e.into_inner()).clone());
        self.stop_locked().await;
        match start(&settings, self.connections.clone()).await {
            Ok(run) => {
                elog(format!("listening on rtsp://{}:{}", run.addr.ip(), run.addr.port()));
                *self.state.lock().unwrap_or_else(|e| e.into_inner()) = Some(run);
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            }
            Err(error) => {
                elog(format!("start failed: {}", error.message));
                let mut rolled_back = false;
                if let Some(old) = previous.filter(|old| old.enabled) {
                    match start(&old, self.connections.clone()).await {
                        Ok(run) => {
                            elog(format!(
                                "rolled back to rtsp://{}:{}",
                                run.addr.ip(),
                                run.addr.port()
                            ));
                            *self.state.lock().unwrap_or_else(|e| e.into_inner()) = Some(run);
                            rolled_back = true;
                        }
                        Err(rollback) => {
                            elog(format!("rollback failed: {}", rollback.message));
                        }
                    }
                }
                let message = if rolled_back {
                    format!("新设置启动失败，已恢复原配置: {}", error.message)
                } else {
                    error.message
                };
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(message);
            }
        }
    }

    pub async fn stop(&self) {
        let _operation = self.operation.lock().await;
        self.stop_locked().await;
    }

    async fn stop_locked(&self) {
        let old = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(run) = old {
            run.cancel.cancel();
            run.hub.shutdown();
            // Wait until the listener and reaper have actually exited so a
            // following start() can rebind the same port without a race.
            for task in run.tasks {
                let _ = task.await;
            }
        }
    }

    /// Cancel every active camera stream while keeping the listener alive.
    /// Used when the account logs out or changes so streams from the previous
    /// account stop immediately.
    pub fn drop_streams(&self) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(run) = guard.as_ref() {
            run.hub.shutdown();
        }
    }
}

async fn start(settings: &RtspSettings, connections: Arc<camera::Connections>) -> Result<Running> {
    let ip: IpAddr = settings
        .bind
        .parse()
        .map_err(|_| AppError::new("rtspBind", format!("无效的绑定地址: {}", settings.bind), false))?;
    let addr = SocketAddr::new(ip, settings.port);
    let listener = TcpListener::bind(addr).await.map_err(|e| {
        AppError::new(
            "rtspBind",
            format!("无法监听 RTSP 端口 {}（可能被占用或被防火墙拦截）: {e}", settings.port),
            false,
        )
    })?;
    let cancel = CancellationToken::new();
    let hub = Arc::new(Hub::new(settings.quality.clone(), connections));
    let reaper = hub.spawn_reaper(cancel.clone());
    let accept = {
        let hub = hub.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move { accept_loop(listener, hub, cancel).await })
    };
    Ok(Running {
        addr,
        settings: Mutex::new(settings.clone()),
        hub,
        cancel,
        tasks: vec![reaper, accept],
    })
}

// ---------------------------------------------------------------------------
// Stream hub: one camera session per DID, fanned out to RTSP clients
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Codec {
    H264,
    Hevc,
}

#[derive(Clone)]
struct Frame {
    pts: u32,
    data: Vec<u8>,
    keyframe: bool,
    codec: Codec,
}

#[derive(Clone, PartialEq, Eq)]
struct CodecParameters {
    codec: Codec,
    vps: Option<Vec<u8>>,
    sps: Vec<u8>,
    pps: Vec<u8>,
}

struct Stream {
    did: String,
    quality: String,
    params: RwLock<Option<CodecParameters>>,
    params_ready: Notify,
    tx: broadcast::Sender<Arc<Frame>>,
    cancel: CancellationToken,
    subscribers: AtomicUsize,
    /// RTSP connections that currently hold a SETUP session on this stream.
    connections: AtomicUsize,
    /// Last time this stream had a client attached (or any RTSP activity).
    last_active: Mutex<Instant>,
    state: Mutex<&'static str>,
    last_error: Mutex<Option<String>>,
    last_frame: Mutex<Option<Instant>>,
    /// Timestamp of the most recent published frame, used for RTP-Info.
    last_pts: AtomicU32,
}

impl Stream {
    fn new(did: &str, quality: &str) -> Self {
        let (tx, _) = broadcast::channel(64);
        Self {
            did: did.to_string(),
            quality: quality.to_string(),
            params: RwLock::new(None),
            params_ready: Notify::new(),
            tx,
            cancel: CancellationToken::new(),
            subscribers: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            last_active: Mutex::new(Instant::now()),
            state: Mutex::new("connecting"),
            last_error: Mutex::new(None),
            last_frame: Mutex::new(None),
            last_pts: AtomicU32::new(0),
        }
    }

    fn touch(&self) {
        *self.last_active.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }

    fn attach(&self) {
        self.subscribers.fetch_add(1, Ordering::AcqRel);
        self.touch();
    }

    fn detach(&self) {
        let _ = self.subscribers.fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            Some(value.saturating_sub(1))
        });
        self.touch();
    }

    fn add_connection(&self) {
        self.connections.fetch_add(1, Ordering::AcqRel);
        self.touch();
    }

    fn remove_connection(&self) {
        let _ = self.connections.fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            Some(value.saturating_sub(1))
        });
        self.touch();
    }

    fn is_idle(&self, ttl: Duration) -> bool {
        self.subscribers.load(Ordering::Acquire) == 0
            && self.connections.load(Ordering::Acquire) == 0
            && self
                .last_active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .elapsed()
                >= ttl
    }

    fn set_state(&self, state: &'static str, error: Option<String>) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = state;
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = error;
    }

    fn publish(&self, pts: u32, annexb: Vec<u8>, codec: Codec) {
        let nals = split_annexb(&annexb);
        if nals.is_empty() {
            return;
        }
        let mut keyframe = false;
        let mut vps: Option<Vec<u8>> = None;
        let mut sps: Option<Vec<u8>> = None;
        let mut pps: Option<Vec<u8>> = None;
        for nal in &nals {
            match codec {
                Codec::H264 => match nal[0] & 0x1f {
                    5 => keyframe = true,
                    7 => sps = Some(nal.to_vec()),
                    8 => pps = Some(nal.to_vec()),
                    _ => {}
                },
                Codec::Hevc => match (nal[0] >> 1) & 0x3f {
                    16..=21 => keyframe = true,
                    32 => vps = Some(nal.to_vec()),
                    33 => sps = Some(nal.to_vec()),
                    34 => pps = Some(nal.to_vec()),
                    _ => {}
                },
            }
        }
        let previous = self.current_params().filter(|p| p.codec == codec);
        let next = match codec {
            Codec::H264 => match (sps, pps) {
                (Some(sps), Some(pps)) => Some(CodecParameters {
                    codec,
                    vps: None,
                    sps,
                    pps,
                }),
                _ => None,
            },
            Codec::Hevc => {
                let vps = vps.or_else(|| previous.as_ref().and_then(|p| p.vps.clone()));
                let sps = sps.or_else(|| previous.as_ref().map(|p| p.sps.clone()));
                let pps = pps.or_else(|| previous.as_ref().map(|p| p.pps.clone()));
                match (vps, sps, pps) {
                    (Some(vps), Some(sps), Some(pps)) => Some(CodecParameters {
                        codec,
                        vps: Some(vps),
                        sps,
                        pps,
                    }),
                    _ => None,
                }
            }
        };
        if let Some(next) = next {
            let mut guard = self.params.write().unwrap_or_else(|e| e.into_inner());
            if guard.as_ref() != Some(&next) {
                *guard = Some(next);
                drop(guard);
                self.params_ready.notify_waiters();
            }
        }
        *self.last_frame.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        self.last_pts.store(pts, Ordering::Relaxed);
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = "streaming";
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let _ = self.tx.send(Arc::new(Frame {
            pts,
            data: annexb,
            keyframe,
            codec,
        }));
    }

    fn current_params(&self) -> Option<CodecParameters> {
        self.params.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Wait until VPS/SPS/PPS (or SPS/PPS for H.264) are known from the first keyframe.
    async fn wait_params(&self, timeout: Duration) -> Option<CodecParameters> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(params) = self.current_params() {
                return Some(params);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return self.current_params();
            };
            let notified = self.params_ready.notified();
            tokio::pin!(notified);
            // Poll as a fallback so a notification fired between the check
            // above and the first poll cannot be lost.
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(50))) => {}
            }
        }
    }
}

struct Hub {
    quality: RwLock<String>,
    connections: Arc<camera::Connections>,
    streams: Mutex<HashMap<String, Arc<Stream>>>,
    active_connections: AtomicUsize,
}

impl Hub {
    fn new(quality: String, connections: Arc<camera::Connections>) -> Self {
        Self {
            quality: RwLock::new(quality),
            connections,
            streams: Mutex::new(HashMap::new()),
            active_connections: AtomicUsize::new(0),
        }
    }

    /// Get or lazily create the stream for a DID and make sure its worker runs.
    /// Returns `None` once `MAX_STREAMS` distinct cameras are active.
    fn stream(self: &Arc<Self>, did: &str) -> Option<Arc<Stream>> {
        let mut map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, stream| !stream.cancel.is_cancelled());
        if let Some(stream) = map.get(did) {
            stream.touch();
            return Some(stream.clone());
        }
        if map.len() >= MAX_STREAMS {
            return None;
        }
        let quality = self.quality.read().unwrap_or_else(|e| e.into_inner()).clone();
        let stream = Arc::new(Stream::new(did, &quality));
        map.insert(did.to_string(), stream.clone());
        drop(map);
        let worker_stream = stream.clone();
        let connections = self.connections.clone();
        let hub = self.clone();
        tokio::spawn(async move { worker(hub, worker_stream, connections).await });
        Some(stream)
    }

    fn remove_stream(&self, did: &str, stream: &Arc<Stream>) {
        let mut map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        if map.get(did).is_some_and(|current| Arc::ptr_eq(current, stream)) {
            map.remove(did);
        }
    }

    /// Change the preferred quality: update the setting and restart all camera
    /// streams at the new quality without rebinding the RTSP listener.
    fn change_quality(&self, quality: &str) {
        *self.quality.write().unwrap_or_else(|e| e.into_inner()) = quality.to_string();
        let streams: Vec<Arc<Stream>> = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, stream)| stream)
            .collect();
        for stream in streams {
            elog(format!(
                "quality changed to {quality}, restarting did={}",
                mask(&stream.did)
            ));
            stream.cancel.cancel();
        }
    }

    /// On-demand: stop camera sessions that have had no RTSP client for IDLE_TTL.
    fn spawn_reaper(self: &Arc<Self>, cancel: CancellationToken) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(REAP_INTERVAL) => {}
                }
                let expired: Vec<(String, Arc<Stream>)> = {
                    let mut map = hub.streams.lock().unwrap_or_else(|e| e.into_inner());
                    let stale: Vec<String> = map
                        .iter()
                        .filter(|(_, stream)| stream.is_idle(IDLE_TTL))
                        .map(|(did, _)| did.clone())
                        .collect();
                    stale
                        .into_iter()
                        .filter_map(|did| map.remove(&did).map(|stream| (did, stream)))
                        .collect()
                };
                for (did, stream) in expired {
                    elog(format!(
                        "idle stop did={} (no client for {}s)",
                        mask(&did),
                        IDLE_TTL.as_secs()
                    ));
                    stream.cancel.cancel();
                }
            }
        })
    }

    fn shutdown(&self) {
        let streams: Vec<Arc<Stream>> = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, s)| s)
            .collect();
        for stream in streams {
            stream.cancel.cancel();
        }
    }

    fn status(&self, host: &str, port: u16) -> serde_json::Value {
        let map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        let mut rows: Vec<serde_json::Value> = map
            .values()
            .map(|s| {
                serde_json::json!({
                    "did": s.did,
                    "url": format!("rtsp://{}:{}/{}", host, port, s.did),
                    "state": *s.state.lock().unwrap_or_else(|e| e.into_inner()),
                    "clients": s.subscribers.load(Ordering::Relaxed),
                    "error": s.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone(),
                })
            })
            .collect();
        rows.sort_by(|a, b| a["did"].as_str().cmp(&b["did"].as_str()));
        serde_json::Value::Array(rows)
    }
}

async fn camera_dids() -> Result<Vec<String>> {
    let creds = auth::load()?
        .ok_or_else(|| AppError::new("notLoggedIn", "尚未登录小米账号", false))?;
    let cloud = Cloud::new(creds)?;
    let homes = cloud.homes().await?;
    let mut out: Vec<String> = Vec::new();
    for home in &homes {
        match cloud.devices(home, false).await {
            Ok(devices) => {
                for device in devices {
                    if camera::category_supported(&device) && !out.contains(&device.did) {
                        out.push(device.did.clone());
                    }
                }
            }
            Err(error) => elog(format!(
                "devices({}) failed: [{}] {}",
                home.id, error.kind, error.message
            )),
        }
    }
    Ok(out)
}

/// List DIDs of cameras visible to the logged-in account (diagnostics).
pub async fn discover_cameras() -> Result<Vec<String>> {
    camera_dids().await
}

async fn find_device(cloud: &Arc<Cloud>, did: &str) -> Result<(Home, Device)> {
    let homes = cloud.homes().await?;
    for home in &homes {
        if let Ok(devices) = cloud.devices(home, false).await {
            if let Some(device) = devices.into_iter().find(|d| d.did == did) {
                return Ok((home.clone(), device));
            }
        }
    }
    Err(AppError::new(
        "deviceNotFound",
        format!("设备 {} 不在当前账号的任何家庭中", mask(did)),
        false,
    ))
}

/// Reconnecting worker: opens the camera session and feeds frames to the hub.
async fn worker(hub: Arc<Hub>, stream: Arc<Stream>, connections: Arc<camera::Connections>) {
    let cancel = stream.cancel.clone();
    let mut backoff = 1u64;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        stream.set_state("connecting", None);
        let mut produced = false;
        match run_session(&stream, &connections, &cancel, &mut produced).await {
            Ok(()) => {
                if cancel.is_cancelled() {
                    break;
                }
                // The camera ended the session on its own; keep the RTSP client
                // attached and reconnect with backoff instead of leaving a dead
                // stream in the hub.
                elog(format!(
                    "stream {} ended by camera, reconnecting",
                    mask(&stream.did)
                ));
                stream.set_state("stopped", None);
                if produced {
                    backoff = 1;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = (backoff * 2).min(30);
            }
            Err(error) => {
                if cancel.is_cancelled() {
                    break;
                }
                elog(format!(
                    "stream {} error: [{}] {}",
                    mask(&stream.did),
                    error.kind,
                    error.message
                ));
                stream.set_state("error", Some(format!("[{}] {}", error.kind, error.message)));
                if produced || error.kind == "cameraInUse" {
                    backoff = 1;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
    cancel.cancel();
    hub.remove_stream(&stream.did, &stream);
}

/// One camera session, mirroring the live monitor's open flow.
async fn run_session(
    stream: &Arc<Stream>,
    connections: &Arc<camera::Connections>,
    cancel: &CancellationToken,
    produced: &mut bool,
) -> Result<()> {
    let did = stream.did.clone();
    let creds = auth::load()?
        .ok_or_else(|| AppError::new("notLoggedIn", "尚未登录小米账号", false))?;
    let cloud = Arc::new(Cloud::new(creds)?);
    let (home, device) = tokio::time::timeout(
        Duration::from_secs(20),
        find_device(&cloud, &did),
    )
    .await
    .map_err(|_| AppError::new("deviceLookupTimeout", "查询摄像头超时", true))??;
    if !camera::category_supported(&device) {
        return Err(AppError::new("unsupported", "设备不是摄像头", false));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let sessions = camera::Sessions::default();
    let ticket = sessions.begin();
    // If a desktop window already previews this camera, mirror its shared live
    // transport instead of opening a competing session to the device.
    let (session_id, mirrored) = if let Some(id) = sessions.subscribe_live(
        connections,
        cloud.clone(),
        &home.id,
        1,
        &device,
        ticket,
    )? {
        elog(format!("mirroring desktop live did={}", mask(&did)));
        (id, true)
    } else {
        let panel = SpecRepository::new()?.panel(&device).await?;
        let gate = connections.privacy(&cloud, &device)?;
        let revision = gate.revision()?;
        let intent = power::PlaybackIntent {
            manual: true,
            single_wake: true,
        };
        let mut reading = power::inspect_for_playback(
            &cloud,
            &panel,
            device.shared_read_only,
            device.online,
            intent,
        )
        .await?;
        let (privacy, revision) = gate.observe(reading.privacy, revision)?;
        reading.privacy = privacy;
        power::allow_playback(privacy, reading.prior.as_ref(), intent)?;
        // Claim the camera in the shared registry before negotiating so a
        // desktop preview cannot open a second session concurrently.
        let claim = connections.claim(&did, "rtsp", cloud.clone())?;
        let host = camera::resolve_camera_host(&cloud, &home, &device)
            .await
            .unwrap_or(None);
        let mut config = tokio::time::timeout(
            Duration::from_secs(18),
            camera::open_live(
                &cloud, &home, &device, &panel, host, &reading, intent, gate, revision,
                || !cancel.is_cancelled(),
            ),
        )
        .await
        .map_err(|_| AppError::new("videoConnectTimeout", "camera video connect timeout (18s)", true))??;
        config.select_quality(&stream.quality)?;
        camera::cloud_live::prepare(&mut config, &cloud, &home, &device, &panel, &reading);
        config.cancellable(stop.clone());
        // Publish a shared live stream so desktop windows can attach as mirrors.
        config.share_live(cloud.clone(), &home.id, &device);
        let id = sessions.start_reserved(
            home.id.clone(),
            1,
            did.clone(),
            config,
            ticket,
            Some(claim),
        )?;
        (id, false)
    };
    elog(format!(
        "session started did={} quality={} mode={}",
        mask(&did),
        stream.quality,
        if mirrored { "mirror" } else { "owner" }
    ));
    let outcome: Result<()> = 'session: loop {
        if cancel.is_cancelled() {
            break Ok(());
        }
        let events = match sessions.read(&home.id, 1, &did, &session_id) {
            Ok(events) => events,
            Err(error) => break Err(error),
        };
        for event in events {
            match event.state {
                "media" => {
                    let Some(data) = event.data.as_deref() else { continue };
                    let Ok(bytes) = STANDARD.decode(data) else {
                        elog("warn: media chunk base64 decode failed");
                        continue;
                    };
                    let codec = match event.codec {
                        Some("hevc") => Codec::Hevc,
                        _ => Codec::H264,
                    };
                    for (pts, annexb) in demux_ts(&bytes) {
                        *produced = true;
                        stream.publish(pts, annexb, codec);
                    }
                }
                "error" => {
                    let error = event.error.unwrap_or_else(|| {
                        AppError::new("videoError", "session error without detail", true)
                    });
                    break 'session Err(error);
                }
                "stopped" => break 'session Ok(()),
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    stop.store(true, Ordering::Release);
    let _ = sessions.stop(&home.id, 1, &did, &session_id);
    outcome
}

// ---------------------------------------------------------------------------
// RTSP protocol (RTP-over-TCP only)
// ---------------------------------------------------------------------------

async fn accept_loop(listener: TcpListener, hub: Arc<Hub>, cancel: CancellationToken) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((socket, peer)) => {
                        let count = hub.active_connections.fetch_add(1, Ordering::AcqRel) + 1;
                        if count > MAX_CONNECTIONS {
                            hub.active_connections.fetch_sub(1, Ordering::AcqRel);
                            elog(format!("rejecting {peer}: connection limit reached"));
                            drop(socket);
                            continue;
                        }
                        let hub = hub.clone();
                        let cancel = cancel.clone();
                        tokio::spawn(async move {
                            let _ = socket.set_nodelay(true);
                            if let Err(error) = handle_connection(socket, hub.clone(), cancel).await {
                                elog(format!("client {peer} closed: {}", error.message));
                            }
                            hub.active_connections.fetch_sub(1, Ordering::AcqRel);
                        });
                    }
                    Err(error) => {
                        elog(format!("accept failed: {error}"));
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }
}

struct Request {
    method: String,
    uri: String,
    cseq: u32,
    headers: HashMap<String, String>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

enum SessionTransport {
    /// RTP over the RTSP TCP connection with `$` interleaved framing.
    Tcp,
    /// RTP as UDP datagrams to the client's `client_port` (RTCP port is unused).
    Udp { socket: Arc<UdpSocket>, peer: SocketAddr },
}

struct ClientSession {
    guard: ConnectionGuard,
    session_id: String,
    rx: Option<broadcast::Receiver<Arc<Frame>>>,
    rtp: RtpSender,
    transport: SessionTransport,
    playing: bool,
    /// New clients (and clients that lagged behind) start at a keyframe so the
    /// decoder never receives frames with missing references.
    need_keyframe: bool,
}

/// Owns the stream's SETUP/PLAY counters so every exit path (error, early
/// return, TEARDOWN, server shutdown) releases them exactly once.
struct ConnectionGuard {
    stream: Arc<Stream>,
    subscribed: bool,
}

impl ConnectionGuard {
    fn new(stream: Arc<Stream>) -> Self {
        stream.add_connection();
        Self {
            stream,
            subscribed: false,
        }
    }

    fn subscribe(&mut self) {
        if !self.subscribed {
            self.stream.attach();
            self.subscribed = true;
        }
    }

    fn unsubscribe(&mut self) {
        if self.subscribed {
            self.stream.detach();
            self.subscribed = false;
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if self.subscribed {
            self.stream.detach();
        }
        self.stream.remove_connection();
    }
}

/// Cancels the per-connection token on every exit path (including `?` errors)
/// so the reader task releases the read half promptly.
struct CancelGuard(CancellationToken);

impl Drop for CancelGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Read one line with a hard length limit so a client cannot grow memory by
/// sending a header line without a newline.
async fn read_line_limited(
    reader: &mut BufReader<OwnedReadHalf>,
    line: &mut String,
    max: usize,
) -> std::io::Result<usize> {
    line.clear();
    let mut total = 0usize;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        let (consume, done) = match available.iter().position(|&byte| byte == b'\n') {
            Some(index) => (index + 1, true),
            None => (available.len(), false),
        };
        total += consume;
        if total > max {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "rtsp line too long",
            ));
        }
        line.push_str(&String::from_utf8_lossy(&available[..consume]));
        reader.consume(consume);
        if done {
            return Ok(total);
        }
    }
}

async fn read_request(reader: &mut BufReader<OwnedReadHalf>) -> std::io::Result<Option<Request>> {
    let mut line = String::new();
    loop {
        if read_line_limited(reader, &mut line, MAX_LINE).await? == 0 {
            return Ok(None);
        }
        if !line.trim().is_empty() {
            break;
        }
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let uri = parts.next().unwrap_or("").to_string();
    if method.is_empty() {
        return Ok(None);
    }
    let mut headers = HashMap::new();
    loop {
        if read_line_limited(reader, &mut line, MAX_LINE).await? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((key, value)) = trimmed.split_once(':') {
            headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_string());
        }
        if headers.len() > 64 {
            return Ok(None);
        }
    }
    let content_length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    if content_length > 0 {
        if content_length > 64 * 1024 {
            return Ok(None);
        }
        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).await?;
    }
    let cseq = headers
        .get("cseq")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    Ok(Some(Request {
        method,
        uri,
        cseq,
        headers,
    }))
}

async fn respond(
    writer: &mut OwnedWriteHalf,
    status: u16,
    reason: &str,
    cseq: u32,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<()> {
    let mut text = format!("RTSP/1.0 {status} {reason}\r\nCSeq: {cseq}\r\n");
    for (key, value) in headers {
        text.push_str(key);
        text.push_str(": ");
        text.push_str(value);
        text.push_str("\r\n");
    }
    text.push_str("\r\n");
    write_with_timeout(writer, text.as_bytes()).await?;
    if !body.is_empty() {
        write_with_timeout(writer, body).await?;
    }
    tokio::time::timeout(WRITE_TIMEOUT, writer.flush())
        .await
        .map_err(|_| io_error("rtsp flush", "timeout"))?
        .map_err(|e| io_error("rtsp flush", e))
}

async fn write_with_timeout(writer: &mut OwnedWriteHalf, data: &[u8]) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.write_all(data))
        .await
        .map_err(|_| io_error("rtsp write", "timeout"))?
        .map_err(|e| io_error("rtsp write", e))
}

async fn handle_connection(
    socket: TcpStream,
    hub: Arc<Hub>,
    cancel: CancellationToken,
) -> Result<()> {
    let local_ip = socket.local_addr().ok().map(|addr| addr.ip());
    let peer_ip = socket.peer_addr().ok().map(|addr| addr.ip());
    let (read_half, mut writer) = socket.into_split();
    let (request_tx, mut request_rx) = mpsc::channel::<Option<Request>>(8);
    let connection_cancel = cancel.child_token();
    let _cancel_guard = CancelGuard(connection_cancel.clone());
    let reader_cancel = connection_cancel.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(read_half);
        loop {
            tokio::select! {
                _ = reader_cancel.cancelled() => break,
                result = read_request(&mut reader) => {
                    match result {
                        Ok(Some(request)) => {
                            if request_tx.send(Some(request)).await.is_err() {
                                break;
                            }
                        }
                        _ => {
                            let _ = request_tx.send(None).await;
                            break;
                        }
                    }
                }
            }
        }
    });

    let mut session: Option<ClientSession> = None;
    let mut last_request = Instant::now();
    loop {
        let playing = session.as_ref().is_some_and(|s| s.playing);
        let idle = if playing { PLAYING_IDLE } else { SESSION_IDLE };
        let idle_deadline = tokio::time::Instant::from_std(last_request + idle);
        let incoming = if playing {
            let active = session.as_mut().expect("playing session");
            let stream = active.guard.stream.clone();
            let stream_cancel = stream.cancel.clone();
            let rx = active.rx.as_mut().expect("playing session has receiver");
            let rtp = &mut active.rtp;
            let transport = &active.transport;
            let need_keyframe = &mut active.need_keyframe;
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = stream_cancel.cancelled() => break,
                _ = tokio::time::sleep_until(idle_deadline) => break,
                incoming = request_rx.recv() => incoming,
                frame = rx.recv() => {
                    match frame {
                        Ok(frame) => {
                            if *need_keyframe {
                                if !frame.keyframe { continue; }
                                *need_keyframe = false;
                            }
                            let params = if frame.keyframe { stream.current_params() } else { None };
                            match transport {
                                SessionTransport::Tcp => {
                                    let mut buffer = Vec::with_capacity(frame.data.len() + 256);
                                    rtp.packetize_frame(frame.as_ref(), params.as_ref(), &mut buffer);
                                    write_with_timeout(&mut writer, &buffer).await?;
                                }
                                SessionTransport::Udp { socket, peer } => {
                                    let mut packets = Vec::new();
                                    rtp.packetize_frame_packets(
                                        frame.as_ref(),
                                        params.as_ref(),
                                        &mut packets,
                                    );
                                    for packet in &packets {
                                        if let Err(error) = socket.send_to(packet, *peer).await {
                                            elog(format!("udp send to {peer} failed: {error}"));
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => { *need_keyframe = true; }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                    continue;
                }
            }
        } else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep_until(idle_deadline) => break,
                incoming = request_rx.recv() => incoming,
            }
        };
        let Some(Some(request)) = incoming else {
            break;
        };
        last_request = Instant::now();
        let cseq = request.cseq;
        match request.method.as_str() {
            "OPTIONS" => {
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Public", "OPTIONS, DESCRIBE, SETUP, PLAY, PAUSE, TEARDOWN, GET_PARAMETER, SET_PARAMETER")],
                    &[],
                )
                .await?;
            }
            "DESCRIBE" => {
                let Some(did) = did_from_uri(&request.uri) else {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                let Some(stream) = hub.stream(&did) else {
                    let message = "too many concurrent streams";
                    respond(
                        &mut writer,
                        503,
                        "Service Unavailable",
                        cseq,
                        &[
                            ("Content-Type", "text/plain"),
                            ("Content-Length", &message.len().to_string()),
                        ],
                        message.as_bytes(),
                    )
                    .await?;
                    continue;
                };
                match stream.wait_params(DESCRIBE_WAIT).await {
                    Some(params) => {
                        let sdp = sdp(&did, &params, local_ip);
                        let content_base = format!("{}/", request.uri.trim_end_matches('/'));
                        let length = sdp.len().to_string();
                        respond(
                            &mut writer,
                            200,
                            "OK",
                            cseq,
                            &[
                                ("Content-Type", "application/sdp"),
                                ("Content-Base", &content_base),
                                ("Content-Length", &length),
                            ],
                            sdp.as_bytes(),
                        )
                        .await?;
                    }
                    None => {
                        let message = "camera stream not ready";
                        respond(
                            &mut writer,
                            503,
                            "Service Unavailable",
                            cseq,
                            &[
                                ("Content-Type", "text/plain"),
                                ("Content-Length", &message.len().to_string()),
                            ],
                            message.as_bytes(),
                        )
                        .await?;
                    }
                }
            }
            "SETUP" => {
                if session.is_some() {
                    // One session per TCP connection; replace is not supported.
                    respond(&mut writer, 455, "Method Not Valid in This State", cseq, &[], &[]).await?;
                    continue;
                }
                let Some(did) = did_from_uri(&request.uri) else {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                let Some(transport) = request.header("transport") else {
                    respond(&mut writer, 400, "Bad Request", cseq, &[], &[]).await?;
                    continue;
                };
                let Some(parsed) = parse_setup_transport(transport) else {
                    respond(
                        &mut writer,
                        461,
                        "Unsupported Transport",
                        cseq,
                        &[("Transport", transport)],
                        &[],
                    )
                    .await?;
                    continue;
                };
                let Some(stream) = hub.stream(&did) else {
                    let message = "too many concurrent streams";
                    respond(
                        &mut writer,
                        503,
                        "Service Unavailable",
                        cseq,
                        &[
                            ("Content-Type", "text/plain"),
                            ("Content-Length", &message.len().to_string()),
                        ],
                        message.as_bytes(),
                    )
                    .await?;
                    continue;
                };
                let guard = ConnectionGuard::new(stream);
                let session_id = format!("{:08X}", next_id());
                let ssrc = next_id();
                let (rtp, session_transport, reply_transport) = match parsed {
                    SetupTransport::Tcp(channel) => {
                        let reply = format!(
                            "RTP/AVP/TCP;unicast;interleaved={}-{};ssrc={:08X}",
                            channel,
                            channel.wrapping_add(1),
                            ssrc
                        );
                        (RtpSender::new(channel, ssrc), SessionTransport::Tcp, reply)
                    }
                    SetupTransport::Udp {
                        client_rtp,
                        client_rtcp,
                    } => {
                        let bind_ip = local_ip
                            .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
                        let socket = match UdpSocket::bind(SocketAddr::new(bind_ip, 0)).await {
                            Ok(socket) => Arc::new(socket),
                            Err(error) => {
                                elog(format!("udp bind on {bind_ip} failed: {error}"));
                                respond(&mut writer, 500, "Internal Server Error", cseq, &[], &[])
                                    .await?;
                                continue;
                            }
                        };
                        let Some(peer_ip) = peer_ip else {
                            respond(&mut writer, 500, "Internal Server Error", cseq, &[], &[])
                                .await?;
                            continue;
                        };
                        let server_port = socket.local_addr().map(|addr| addr.port()).unwrap_or(0);
                        let peer = SocketAddr::new(peer_ip, client_rtp);
                        let reply = format!(
                            "RTP/AVP;unicast;client_port={}-{};server_port={}-{};ssrc={:08X}",
                            client_rtp,
                            client_rtcp,
                            server_port,
                            server_port.wrapping_add(1),
                            ssrc
                        );
                        (
                            RtpSender::new(0, ssrc),
                            SessionTransport::Udp { socket, peer },
                            reply,
                        )
                    }
                };
                let session_header = format!("{session_id};timeout=60");
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Transport", &reply_transport), ("Session", &session_header)],
                    &[],
                )
                .await?;
                session = Some(ClientSession {
                    guard,
                    session_id,
                    rx: None,
                    rtp,
                    transport: session_transport,
                    playing: false,
                    need_keyframe: true,
                });
            }
            "PLAY" => {
                let Some(active) = session.as_mut() else {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                if !session_header_matches(active, &request) {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                if !active.playing {
                    active.rx = Some(active.guard.stream.tx.subscribe());
                    active.guard.subscribe();
                    active.playing = true;
                }
                // Always resume at a keyframe so the decoder never starts (or
                // resumes) from a P-frame with missing references.
                active.need_keyframe = true;
                let rtptime = active.guard.stream.last_pts.load(Ordering::Relaxed);
                let seq = active.rtp.seq;
                let rtp_info = format!("url={};seq={seq};rtptime={rtptime}", request.uri);
                let session_header = format!("{};timeout=60", active.session_id);
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Session", &session_header), ("RTP-Info", &rtp_info)],
                    &[],
                )
                .await?;
            }
            "PAUSE" => {
                let Some(active) = session.as_mut() else {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                if !session_header_matches(active, &request) {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                active.rx = None;
                active.playing = false;
                active.need_keyframe = true;
                active.guard.unsubscribe();
                let session_header = format!("{};timeout=60", active.session_id);
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Session", &session_header)],
                    &[],
                )
                .await?;
            }
            "TEARDOWN" => {
                if let Some(active) = session.as_ref() {
                    if !session_header_matches(active, &request) {
                        respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                        continue;
                    }
                    let session_header = active.session_id.clone();
                    respond(
                        &mut writer,
                        200,
                        "OK",
                        cseq,
                        &[("Session", &session_header)],
                        &[],
                    )
                    .await?;
                } else {
                    respond(&mut writer, 200, "OK", cseq, &[], &[]).await?;
                }
                break;
            }
            "GET_PARAMETER" | "SET_PARAMETER" => {
                let headers: Vec<(&str, &str)> = session
                    .as_ref()
                    .map(|active| vec![("Session", active.session_id.as_str())])
                    .unwrap_or_default();
                respond(&mut writer, 200, "OK", cseq, &headers, &[]).await?;
            }
            _ => {
                respond(&mut writer, 501, "Not Implemented", cseq, &[], &[]).await?;
            }
        }
    }
    Ok(())
}

fn did_from_uri(uri: &str) -> Option<String> {
    let path = if let Some(rest) = uri.strip_prefix("rtsp://") {
        rest.find('/').map(|index| &rest[index + 1..])?
    } else {
        uri.strip_prefix('/')?
    };
    let did = path.split(['/', '?']).next().unwrap_or("");
    if (4..=32).contains(&did.len())
        && did
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        Some(did.to_string())
    } else {
        None
    }
}

fn parse_interleaved(transport: &str) -> Option<(u8, u8)> {
    for part in transport.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("interleaved") {
            continue;
        }
        let mut parts = value.trim().split('-');
        let first: u8 = parts.next()?.trim().parse().ok()?;
        let second: u8 = parts
            .next()
            .and_then(|item| item.trim().parse().ok())
            .unwrap_or(first.wrapping_add(1));
        return Some((first, second));
    }
    None
}

#[derive(Debug, PartialEq, Eq)]
enum SetupTransport {
    Tcp(u8),
    Udp {
        client_rtp: u16,
        client_rtcp: u16,
    },
}

/// Parse the client's `Transport` header for SETUP. RTP-over-TCP is preferred
/// when offered; otherwise a UDP `client_port` pair selects UDP delivery.
fn parse_setup_transport(transport: &str) -> Option<SetupTransport> {
    let lower = transport.to_ascii_lowercase();
    if lower.contains("tcp") {
        return Some(SetupTransport::Tcp(
            parse_interleaved(transport).map(|channels| channels.0).unwrap_or(0),
        ));
    }
    parse_client_port(transport).map(|(client_rtp, client_rtcp)| SetupTransport::Udp {
        client_rtp,
        client_rtcp,
    })
}

fn parse_client_port(transport: &str) -> Option<(u16, u16)> {
    for part in transport.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("client_port") {
            continue;
        }
        let mut parts = value.trim().split('-');
        let first: u16 = parts.next()?.trim().parse().ok()?;
        let second: u16 = parts
            .next()
            .and_then(|item| item.trim().parse().ok())
            .unwrap_or(first.wrapping_add(1));
        return Some((first, second));
    }
    None
}

fn session_header_matches(active: &ClientSession, request: &Request) -> bool {
    match request.header("session") {
        Some(value) => {
            let requested = value.split(';').next().unwrap_or("").trim();
            requested.is_empty() || requested == active.session_id
        }
        None => true,
    }
}

/// Remove H.264/H.265 emulation prevention bytes (`00 00 03` → `00 00`).
fn unescape_nal(nal: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(nal.len());
    let mut zeros = 0usize;
    for &byte in nal {
        if zeros >= 2 && byte == 0x03 {
            zeros = 0;
            continue;
        }
        out.push(byte);
        if byte == 0 {
            zeros += 1;
        } else {
            zeros = 0;
        }
    }
    out
}

fn sdp(did: &str, params: &CodecParameters, local_ip: Option<IpAddr>) -> String {
    let origin = local_ip.map(|ip| ip.to_string()).unwrap_or_else(|| "0.0.0.0".to_string());
    let header = format!(
        "v=0\r\n\
         o=- 0 0 IN IP4 {origin}\r\n\
         s=mijia-desktop {did}\r\n\
         c=IN IP4 {origin}\r\n\
         t=0 0\r\n\
         a=control:*\r\n\
         m=video 0 RTP/AVP {RTP_PAYLOAD_TYPE}\r\n"
    );
    let media = match params.codec {
        Codec::H264 => {
            let sps = STANDARD.encode(&params.sps);
            let pps = STANDARD.encode(&params.pps);
            let profile = if params.sps.len() >= 4 {
                format!("{:02X}{:02X}{:02X}", params.sps[1], params.sps[2], params.sps[3])
            } else {
                "42001F".to_string()
            };
            format!(
                "a=rtpmap:{RTP_PAYLOAD_TYPE} H264/90000\r\n\
                 a=fmtp:{RTP_PAYLOAD_TYPE} packetization-mode=1;profile-level-id={profile};sprop-parameter-sets={sps},{pps}\r\n\
                 a=control:trackID=0\r\n"
            )
        }
        Codec::Hevc => {
            let vps = STANDARD.encode(params.vps.as_deref().unwrap_or(&[]));
            let sps = STANDARD.encode(&params.sps);
            let pps = STANDARD.encode(&params.pps);
            // RFC 7798 fmtp: profile/tier/level from the HEVC SPS
            // profile_tier_level (after removing emulation prevention bytes).
            let unescaped = unescape_nal(&params.sps);
            let extra = if unescaped.len() >= 15 {
                format!(
                    ";profile-id={};tier-flag={};level-id={}",
                    unescaped[3] & 0x1f,
                    (unescaped[3] >> 5) & 1,
                    unescaped[14]
                )
            } else {
                String::new()
            };
            format!(
                "a=rtpmap:{RTP_PAYLOAD_TYPE} H265/90000\r\n\
                 a=fmtp:{RTP_PAYLOAD_TYPE} sprop-vps={vps};sprop-sps={sps};sprop-pps={pps}{extra}\r\n\
                 a=control:trackID=0\r\n"
            )
        }
    };
    format!("{header}{media}")
}

// ---------------------------------------------------------------------------
// RTP / H.264 + H.265 packetization
// ---------------------------------------------------------------------------

struct RtpSender {
    channel: u8,
    seq: u16,
    ssrc: u32,
}

impl RtpSender {
    fn new(channel: u8, ssrc: u32) -> Self {
        Self {
            channel,
            seq: (ssrc >> 16) as u16,
            ssrc,
        }
    }

    /// Packetize one access unit (Annex-B) into interleaved RTP packets for
    /// RTP-over-TCP delivery.
    fn packetize_frame(&mut self, frame: &Frame, params: Option<&CodecParameters>, out: &mut Vec<u8>) {
        let mut packets = Vec::new();
        self.packetize_frame_packets(frame, params, &mut packets);
        for packet in &packets {
            out.push(b'$');
            out.push(self.channel);
            out.extend_from_slice(&(packet.len() as u16).to_be_bytes());
            out.extend_from_slice(packet);
        }
    }

    /// Packetize one access unit into raw RTP packets (used for UDP delivery
    /// and by the interleaved TCP wrapper above).
    fn packetize_frame_packets(
        &mut self,
        frame: &Frame,
        params: Option<&CodecParameters>,
        out: &mut Vec<Vec<u8>>,
    ) {
        let nals = split_annexb(&frame.data);
        let mut units: Vec<&[u8]> = Vec::with_capacity(nals.len() + 3);
        if let Some(params) = params {
            if let Some(vps) = params.vps.as_deref() {
                units.push(vps);
            }
            units.push(&params.sps);
            units.push(&params.pps);
            for nal in nals {
                let is_parameter = match frame.codec {
                    Codec::H264 => matches!(nal[0] & 0x1f, 7 | 8),
                    Codec::Hevc => matches!((nal[0] >> 1) & 0x3f, 32 | 33 | 34),
                };
                if !is_parameter {
                    units.push(nal);
                }
            }
        } else {
            units.extend(nals);
        }
        let total = units.len();
        for (index, nal) in units.iter().enumerate() {
            let marker = index + 1 == total;
            self.packetize_nal(frame.codec, nal, frame.pts, marker, out);
        }
    }

    fn packetize_nal(
        &mut self,
        codec: Codec,
        nal: &[u8],
        timestamp: u32,
        marker: bool,
        out: &mut Vec<Vec<u8>>,
    ) {
        if nal.is_empty() {
            return;
        }
        if nal.len() + 12 <= RTP_MTU {
            self.packet(timestamp, marker, nal, out);
            return;
        }
        match codec {
            Codec::H264 => {
                let indicator = (nal[0] & 0xe0) | 28;
                let header = nal[0] & 0x1f;
                let body = &nal[1..];
                let chunk = RTP_MTU - 12 - 2;
                let mut offset = 0usize;
                while offset < body.len() {
                    let end = (offset + chunk).min(body.len());
                    let first = offset == 0;
                    let last = end == body.len();
                    let mut fragment = Vec::with_capacity(2 + end - offset);
                    fragment.push(indicator);
                    let mut fu_header = header;
                    if first {
                        fu_header |= 0x80;
                    }
                    if last {
                        fu_header |= 0x40;
                    }
                    fragment.push(fu_header);
                    fragment.extend_from_slice(&body[offset..end]);
                    self.packet(timestamp, marker && last, &fragment, out);
                    offset = end;
                }
            }
            Codec::Hevc => {
                // RFC 7798 FU: 2-byte PayloadHdr (type 49) + 1-byte FU header + fragment of NAL body.
                if nal.len() < 2 {
                    return;
                }
                let payload_header = [(nal[0] & 0x81) | (49 << 1), nal[1]];
                let nal_type = (nal[0] >> 1) & 0x3f;
                let body = &nal[2..];
                let chunk = RTP_MTU - 12 - 3;
                let mut offset = 0usize;
                while offset < body.len() {
                    let end = (offset + chunk).min(body.len());
                    let first = offset == 0;
                    let last = end == body.len();
                    let mut fragment = Vec::with_capacity(3 + end - offset);
                    fragment.extend_from_slice(&payload_header);
                    let mut fu_header = nal_type;
                    if first {
                        fu_header |= 0x80;
                    }
                    if last {
                        fu_header |= 0x40;
                    }
                    fragment.push(fu_header);
                    fragment.extend_from_slice(&body[offset..end]);
                    self.packet(timestamp, marker && last, &fragment, out);
                    offset = end;
                }
            }
        }
    }

    fn packet(&mut self, timestamp: u32, marker: bool, payload: &[u8], out: &mut Vec<Vec<u8>>) {
        let mut packet = Vec::with_capacity(12 + payload.len());
        packet.push(0x80);
        packet.push(if marker {
            0x80 | RTP_PAYLOAD_TYPE
        } else {
            RTP_PAYLOAD_TYPE
        });
        packet.extend_from_slice(&self.seq.to_be_bytes());
        self.seq = self.seq.wrapping_add(1);
        packet.extend_from_slice(&timestamp.to_be_bytes());
        packet.extend_from_slice(&self.ssrc.to_be_bytes());
        packet.extend_from_slice(payload);
        out.push(packet);
    }
}

// ---------------------------------------------------------------------------
// TS demux + Annex-B helpers
// ---------------------------------------------------------------------------

/// Split an Annex-B byte stream into NAL units (start codes removed).
fn split_annexb(data: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let len = data.len();
    let mut index = 0usize;
    let mut start: Option<usize> = None;
    while index + 2 < len {
        if data[index] == 0 && data[index + 1] == 0 && data[index + 2] == 1 {
            if let Some(begin) = start {
                let mut end = index;
                while end > begin && data[end - 1] == 0 {
                    end -= 1;
                }
                if end > begin {
                    out.push(&data[begin..end]);
                }
            }
            index += 3;
            start = Some(index);
        } else {
            index += 1;
        }
    }
    if let Some(begin) = start {
        let mut end = len;
        while end > begin && data[end - 1] == 0 {
            end -= 1;
        }
        if end > begin {
            out.push(&data[begin..end]);
        }
    }
    out
}

/// Extract video PES frames from an MPEG-TS chunk produced by `camera::ts::Mux`.
/// Returns `(pts_90k, annex_b)` pairs in order.
fn demux_ts(bytes: &[u8]) -> Vec<(u32, Vec<u8>)> {
    let mut frames: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut current: Option<(u32, Vec<u8>)> = None;
    for packet in bytes.chunks_exact(188) {
        if packet[0] != 0x47 {
            continue;
        }
        let pid = u16::from_be_bytes([packet[1] & 0x1f, packet[2]]);
        if pid == 0 || pid == 0x100 {
            continue;
        }
        let pusi = packet[1] & 0x40 != 0;
        let adaptation = (packet[3] >> 4) & 0x03;
        if adaptation == 0 || adaptation == 2 {
            continue;
        }
        let mut offset = 4usize;
        if adaptation == 3 {
            offset = 5 + packet[4] as usize;
        }
        if offset >= 188 {
            continue;
        }
        let payload = &packet[offset..];
        if pusi {
            if let Some(frame) = current.take() {
                frames.push(frame);
            }
            if payload.len() < 9
                || payload[0] != 0
                || payload[1] != 0
                || payload[2] != 1
                || payload[3] & 0xf0 != 0xe0
            {
                continue;
            }
            let flags = payload[7];
            let header_len = payload[8] as usize;
            let pts = if flags & 0x80 != 0 && payload.len() >= 14 {
                ((payload[9] as u32 & 0x0e) << 29)
                    | ((payload[10] as u32) << 22)
                    | ((payload[11] as u32 & 0xfe) << 14)
                    | ((payload[12] as u32) << 7)
                    | ((payload[13] as u32) >> 1)
            } else {
                0
            };
            let data_start = 9 + header_len;
            if data_start <= payload.len() {
                current = Some((pts, payload[data_start..].to_vec()));
            }
        } else if let Some((_, buffer)) = current.as_mut() {
            buffer.extend_from_slice(payload);
        }
    }
    if let Some(frame) = current {
        frames.push(frame);
    }
    frames
        .into_iter()
        .filter(|(_, data)| !data.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::camera::ts::Mux;

    #[test]
    fn split_annexb_handles_three_and_four_byte_start_codes() {
        let data = [0, 0, 0, 1, 0x67, 1, 2, 0, 0, 1, 0x68, 3, 0, 0, 0, 1, 0x65, 4, 5];
        let nals = split_annexb(&data);
        assert_eq!(nals.len(), 3);
        assert_eq!(nals[0], &[0x67, 1, 2]);
        assert_eq!(nals[1], &[0x68, 3]);
        assert_eq!(nals[2], &[0x65, 4, 5]);
    }

    #[test]
    fn demux_ts_recovers_the_muxed_annex_b_frame() {
        let frame = [0, 0, 0, 1, 0x65, 9, 8, 7, 6];
        let ts = Mux::default().video(4, 0, &frame, true).unwrap();
        let frames = demux_ts(&ts);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, frame);
        assert!(frames[0].0 > 0);
    }

    #[test]
    fn rtp_packetizer_fragments_large_nals_with_fu_a() {
        let mut sender = RtpSender::new(0, 0x1122_3344);
        let mut nal = vec![0x65];
        nal.extend(std::iter::repeat(0xaa).take(4000));
        let frame = Frame {
            pts: 90000,
            data: [&[0, 0, 0, 1][..], &nal].concat(),
            keyframe: true,
            codec: Codec::H264,
        };
        let mut out = Vec::new();
        sender.packetize_frame(&frame, None, &mut out);
        // 4001-byte NAL -> 3 FU-A fragments
        let mut packets = Vec::new();
        let mut cursor = 0;
        while cursor < out.len() {
            assert_eq!(out[cursor], b'$');
            let len = u16::from_be_bytes([out[cursor + 2], out[cursor + 3]]) as usize;
            packets.push(&out[cursor + 4..cursor + 4 + len]);
            cursor += 4 + len;
        }
        assert_eq!(packets.len(), 3);
        assert_eq!(packets[0][0], 0x80);
        assert_eq!(packets[0][1] & 0x7f, RTP_PAYLOAD_TYPE);
        assert_eq!(packets[0][12] & 0x1f, 28);
        assert_eq!(packets[0][13] & 0x80, 0x80);
        assert_eq!(packets[2][13] & 0x40, 0x40);
        assert_eq!(packets[2][1] & 0x80, 0x80);
    }

    #[test]
    fn hevc_packetizer_emits_single_nal_and_fu_packets() {
        let mut sender = RtpSender::new(0, 0x5566_7788);
        let vps = [0x40u8, 0x01, 0x0c, 0x01];
        let sps = [0x42u8, 0x01, 0x01, 0x01];
        let pps = [0x44u8, 0x01, 0xc1, 0x72];
        let mut idr = vec![0x26u8, 0x01];
        idr.extend(std::iter::repeat(0xbb).take(5000));
        let frame = Frame {
            pts: 90000,
            data: keyframe_annexb(&vps, &sps, &pps).into_iter().chain(
                std::iter::once(0u8)
                    .chain(std::iter::once(0u8))
                    .chain(std::iter::once(0u8))
                    .chain(std::iter::once(1u8))
                    .chain(idr.iter().copied()),
            ).collect(),
            keyframe: true,
            codec: Codec::Hevc,
        };
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vps.to_vec()),
            sps: sps.to_vec(),
            pps: pps.to_vec(),
        };
        let mut out = Vec::new();
        sender.packetize_frame(&frame, Some(&params), &mut out);
        let mut packets = Vec::new();
        let mut cursor = 0;
        while cursor < out.len() {
            assert_eq!(out[cursor], b'$');
            let len = u16::from_be_bytes([out[cursor + 2], out[cursor + 3]]) as usize;
            packets.push(&out[cursor + 4..cursor + 4 + len]);
            cursor += 4 + len;
        }
        // VPS, SPS, PPS single packets then FU fragments of the IDR
        assert_eq!(packets.len(), 3 + 4);
        assert_eq!((packets[0][12] >> 1) & 0x3f, 32);
        assert_eq!((packets[1][12] >> 1) & 0x3f, 33);
        assert_eq!((packets[2][12] >> 1) & 0x3f, 34);
        assert_eq!((packets[3][12] >> 1) & 0x3f, 49);
        assert_eq!(packets[3][13], 0x01);
        assert_eq!(packets[3][14], 0x80 | 19);
        assert_eq!(packets[6][14], 0x40 | 19);
        assert_eq!(packets[6][1] & 0x80, 0x80);
        assert_eq!(packets[0][12] >> 1, 32);
    }

    #[test]
    fn hevc_sdp_uses_h265_and_sprop_parameters() {
        // HEVC SPS with emulation prevention bytes (00 00 03) before level_idc.
        let sps = vec![
            0x42, 0x01, 0x01, 0x01, 0x60, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03,
            0x00, 0x00, 0x03, 0x00, 0x5d,
        ];
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps,
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &params, Some(IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 0, 2))));
        assert!(text.contains("a=rtpmap:96 H265/90000"));
        assert!(text.contains("sprop-vps="));
        assert!(text.contains("sprop-sps="));
        assert!(text.contains("sprop-pps="));
        assert!(text.contains("profile-id=1;tier-flag=0;level-id=93"));
        assert!(text.contains("a=control:trackID=0"));
        assert!(text.contains("c=IN IP4 192.168.0.2"));
        let short = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps: vec![0x42, 0x01],
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &short, None);
        assert!(!text.contains("profile-id="));
        assert!(text.contains("c=IN IP4 0.0.0.0"));
        // Real camera SPS contains emulation prevention bytes before level_idc.
        let escaped = [
            0x42, 0x01, 0x01, 0x01, 0x60, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03,
            0x00, 0x00, 0x03, 0x00, 0x96, 0xa0,
        ];
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps: escaped.to_vec(),
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &params, None);
        assert!(text.contains("profile-id=1;tier-flag=0;level-id=150"), "{text}");
    }

    #[test]
    fn uri_and_transport_parsing() {
        assert_eq!(did_from_uri("rtsp://127.0.0.1:8554/1234567890").as_deref(), Some("1234567890"));
        assert_eq!(did_from_uri("rtsp://127.0.0.1:8554/1234567890/trackID=0").as_deref(), Some("1234567890"));
        assert_eq!(did_from_uri("/123456").as_deref(), Some("123456"));
        assert!(did_from_uri("rtsp://127.0.0.1:8554/").is_none());
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;interleaved=0-1"), Some((0, 1)));
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;INTERLEAVED=2-3"), Some((2, 3)));
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast"), None);
    }

    async fn read_response(stream: &mut TcpStream) -> (u16, String, Vec<u8>) {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
                .await
                .expect("response timeout")
                .unwrap();
            assert!(read > 0, "connection closed before response");
            head.push(byte[0]);
            if head.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let text = String::from_utf8_lossy(&head).to_string();
        let status = text
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .expect("status line");
        let length = text
            .lines()
            .find_map(|line| {
                let lower = line.to_ascii_lowercase();
                lower
                    .strip_prefix("content-length:")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        if length > 0 {
            tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut body))
                .await
                .expect("body timeout")
                .unwrap();
        }
        (status, text, body)
    }

    fn keyframe_annexb(sps: &[u8], pps: &[u8], idr: &[u8]) -> Vec<u8> {
        let mut data = Vec::new();
        for unit in [sps, pps, idr] {
            data.extend_from_slice(&[0, 0, 0, 1]);
            data.extend_from_slice(unit);
        }
        data
    }

    #[tokio::test]
    async fn rtsp_handshake_serves_sdp_and_rtp_over_tcp() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();

        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        client
            .write_all(b"OPTIONS rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("DESCRIBE"));

        client
            .write_all(b"DESCRIBE rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nAccept: application/sdp\r\n\r\n")
            .await
            .unwrap();
        let (status, head, body) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("application/sdp"));
        let sdp = String::from_utf8(body).unwrap();
        assert!(sdp.contains("m=video 0 RTP/AVP 96"));
        assert!(sdp.contains("profile-level-id=42001F"));
        assert!(sdp.contains("sprop-parameter-sets="));

        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 3\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("RTP/AVP/TCP;unicast;interleaved=0-1"));
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\nRange: npt=0.000-\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("RTP-Info:"));
        let expected_seq = head
            .lines()
            .find_map(|line| line.strip_prefix("RTP-Info:"))
            .and_then(|value| value.split(';').find_map(|part| part.strip_prefix("seq=")))
            .and_then(|value| value.trim().parse::<u16>().ok())
            .expect("RTP-Info seq");

        // A P-frame published right after PLAY must be held back until the next
        // keyframe so the decoder never starts with missing references.
        let p_frame = [0u8, 0, 0, 1, 0x41, 9, 9];
        stream.publish(90000, p_frame.to_vec(), Codec::H264);
        let mut probe = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), client.read_exact(&mut probe))
                .await
                .is_err(),
            "P-frame must not be sent before a keyframe"
        );

        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut first_seq = None;
        while seen.len() < 3 {
            let mut header = [0u8; 4];
            tokio::time::timeout_at(deadline, client.read_exact(&mut header))
                .await
                .expect("rtp timeout")
                .unwrap();
            assert_eq!(header[0], b'$');
            assert_eq!(header[1], 0);
            let length = u16::from_be_bytes([header[2], header[3]]) as usize;
            let mut packet = vec![0u8; length];
            tokio::time::timeout_at(deadline, client.read_exact(&mut packet))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(packet[0], 0x80);
            assert_eq!(packet[1] & 0x7f, RTP_PAYLOAD_TYPE);
            if first_seq.is_none() {
                first_seq = Some(u16::from_be_bytes([packet[2], packet[3]]));
            }
            seen.push(packet[12] & 0x1f);
        }
        assert_eq!(seen, vec![7, 8, 5]);
        assert_eq!(first_seq, Some(expected_seq));

        // A second SETUP on the same connection is rejected and does not leak
        // connection counts.
        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 455);
        assert_eq!(stream.connections.load(Ordering::Acquire), 1);

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 6\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        for _ in 0..50 {
            if stream.subscribers.load(Ordering::Acquire) == 0
                && stream.connections.load(Ordering::Acquire) == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(stream.subscribers.load(Ordering::Acquire), 0);
        assert_eq!(stream.connections.load(Ordering::Acquire), 0);
        cancel.cancel();
    }

    #[test]
    fn mask_and_setup_transport_parsing() {
        assert_eq!(mask("9876543210"), "9876****3210");
        assert_eq!(mask("123456"), "***");
        // Multi-byte characters must not panic on byte slicing.
        assert_eq!(mask("摄像头摄像头摄像头"), "摄像头摄****头摄像头");
        assert_eq!(
            parse_setup_transport("RTP/AVP/TCP;unicast;interleaved=2-3"),
            Some(SetupTransport::Tcp(2))
        );
        assert_eq!(
            parse_setup_transport("RTP/AVP;unicast;client_port=5000-5001"),
            Some(SetupTransport::Udp {
                client_rtp: 5000,
                client_rtcp: 5001
            })
        );
        assert_eq!(
            parse_setup_transport("RTP/AVP/UDP;unicast;client_port=6000"),
            Some(SetupTransport::Udp {
                client_rtp: 6000,
                client_rtcp: 6001
            })
        );
        assert_eq!(parse_setup_transport("RTP/AVP;multicast"), None);
    }

    #[tokio::test]
    async fn rtsp_setup_accepts_udp_and_sends_rtp_datagrams() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let client_udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_port = client_udp.local_addr().unwrap().port();
        let mut client = TcpStream::connect(addr).await.unwrap();

        let setup = format!(
            "SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP;unicast;client_port={client_port}-{}\r\n\r\n",
            client_port + 1
        );
        client.write_all(setup.as_bytes()).await.unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains(&format!("client_port={client_port}-{}", client_port + 1)), "{head}");
        assert!(head.contains("server_port="), "{head}");
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();
        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut buffer = [0u8; 2048];
        while seen.len() < 3 {
            let (length, _) = tokio::time::timeout_at(deadline, client_udp.recv_from(&mut buffer))
                .await
                .expect("udp rtp timeout")
                .unwrap();
            let packet = &buffer[..length];
            assert!(packet.len() > 12);
            assert_eq!(packet[0] >> 6, 2);
            assert_eq!(packet[1] & 0x7f, RTP_PAYLOAD_TYPE);
            seen.push(packet[12] & 0x1f);
        }
        assert_eq!(seen, vec![7, 8, 5]);

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 3\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        cancel.cancel();
    }

    #[tokio::test]
    async fn rtsp_pause_stops_rtp_and_rejects_wrong_session() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();

        // Wrong session id is rejected for PLAY, PAUSE and TEARDOWN.
        client
            .write_all(b"PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nSession: DEADBEEF\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 454);

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 3\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        let pause = format!(
            "PAUSE rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(pause.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);
        let mut probe = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), client.read_exact(&mut probe))
                .await
                .is_err(),
            "PAUSE must stop RTP delivery"
        );

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 5\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);
        let mut header = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(5), client.read_exact(&mut header))
            .await
            .expect("rtp after resume")
            .unwrap();
        assert_eq!(header[0], b'$');

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 6\r\nSession: WRONG\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 454);
        cancel.cancel();
    }
}
