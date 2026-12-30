//! Headless live streaming (方案 B): reuse the in-crate camera/cloud stack without
//! Tauri/WebView, write video-only MPEG-TS to stdout, logs to stderr.
//!
//! stdout: MPEG-TS bytes only (each `media` event carries one base64 TS chunk).
//! stderr: `[headless] ...` logs, never credentials.
//! Exit codes: 0 ok, 1 other, 2 authExpired (no retry), 3 usage/credentials, 4 retries exhausted.

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

use crate::auth;
use crate::camera;
use crate::camera::power;
use crate::cloud::Cloud;
use crate::error::{AppError, Result};
use crate::models::{Device, DevicePanel, Home};
use crate::spec::SpecRepository;

pub const EXIT_OK: i32 = 0;
pub const EXIT_OTHER: i32 = 1;
pub const EXIT_AUTH_EXPIRED: i32 = 2;
pub const EXIT_USAGE: i32 = 3;
pub const EXIT_EXHAUSTED: i32 = 4;

#[derive(Debug, Clone)]
pub struct Options {
    pub did: String,
    pub quality: String, // auto | sd | hd
    pub creds_path: Option<String>,
    pub region: Option<String>,
    pub lan: bool, // false = --no-lan (default): cross-network, skip LAN discovery
    pub duration_s: u64,
    pub max_retries: u32,
}

fn elog(msg: impl AsRef<str>) {
    let _ = writeln!(std::io::stderr(), "[headless] {}", msg.as_ref());
}

fn usage(msg: impl Into<String>) -> AppError {
    AppError::new("usage", msg, false)
}

fn mask(did: &str) -> String {
    let n = did.len();
    if n <= 6 {
        "***".to_string()
    } else {
        format!("{}****{}", &did[..4], &did[n - 4..])
    }
}

fn load_credentials(opts: &Options) -> Result<auth::Credentials> {
    let creds = match opts.creds_path.as_deref() {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| usage(format!("credentials file not readable: {path}: {e}")))?;
            let creds: auth::Credentials = serde_json::from_str(&text).map_err(|_| {
                usage("credentials JSON is invalid (expect user_id/security/service_token/region/device_id/service_id/c_user_id)")
            })?;
            creds
        }
        None => auth::load()?.ok_or_else(|| {
            usage("no credentials: log in with the desktop app or pass --creds <file>")
        })?,
    };
    if let Some(region) = opts.region.as_deref() {
        if !region.is_empty() && region != creds.region {
            return Err(usage(format!(
                "region mismatch: --region {region} but credentials region is {}",
                creds.region
            )));
        }
    }
    creds.validate()?;
    Ok(creds)
}

async fn find_device(cloud: &Arc<Cloud>, did: &str) -> Result<(Home, Device)> {
    let homes = cloud.homes().await?;
    for home in &homes {
        match cloud.devices(home, false).await {
            Ok(devices) => {
                if let Some(device) = devices.into_iter().find(|d| d.did == did) {
                    return Ok((home.clone(), device));
                }
            }
            Err(e) => elog(format!(
                "warn: devices({}) failed: [{}] {}",
                home.id, e.kind, e.message
            )),
        }
    }
    Err(usage(format!(
        "device {} not found in any home of this account",
        mask(did)
    )))
}

/// One live session: open, pump events to stdout, return when stopped / duration reached.
async fn stream_once(
    cloud: &Arc<Cloud>,
    home: &Home,
    device: &Device,
    panel: &DevicePanel,
    opts: &Options,
    tx: &mpsc::SyncSender<Vec<u8>>,
) -> Result<()> {
    let conns = Arc::new(camera::Connections::default());
    let gate = conns.privacy(cloud, device)?;
    let revision = gate.revision()?;
    let intent = power::PlaybackIntent {
        manual: true,
        single_wake: true,
    };
    let mut reading = power::inspect_for_playback(
        cloud,
        panel,
        device.shared_read_only,
        device.online,
        intent,
    )
    .await?;
    let (privacy, revision) = gate.observe(reading.privacy, revision)?;
    reading.privacy = privacy;
    power::allow_playback(privacy, reading.prior.as_ref(), intent)?;

    // Cross-network: host=None skips LAN discovery + auth and goes straight to TUTK relay / CS2.
    let host = if opts.lan {
        camera::resolve_camera_host(cloud, home, device).await?
    } else {
        None
    };

    let mut config = tokio::time::timeout(
        Duration::from_secs(18),
        camera::open_live(
            cloud, home, device, panel, host, &reading, intent, gate, revision, || true,
        ),
    )
    .await
    .map_err(|_| AppError::new("videoConnectTimeout", "camera video connect timeout (18s)", true))??;
    config.select_quality(&opts.quality)?;
    camera::cloud_live::prepare(&mut config, cloud, home, device, panel, &reading);

    let stop = Arc::new(AtomicBool::new(false));
    config.cancellable(stop.clone());

    let sessions = camera::Sessions::default();
    let session_id = sessions.start(home.id.clone(), 1, device.did.clone(), config)?;
    elog(format!(
        "session started id={} did={} quality={} lan={}",
        session_id,
        mask(&device.did),
        opts.quality,
        opts.lan
    ));

    let started = Instant::now();
    let mut frames: u64 = 0;
    let mut bytes_total: u64 = 0;
    let mut stdout_open = true;

    let outcome: Result<()> = 'session: loop {
        if opts.duration_s > 0 && started.elapsed() >= Duration::from_secs(opts.duration_s) {
            elog("duration reached; stopping");
            break Ok(());
        }
        if !stdout_open {
            elog("stdout closed; stopping");
            break Ok(());
        }
        let events = match sessions.read(&home.id, 1, &device.did, &session_id) {
            Ok(events) => events,
            Err(e) => break Err(e),
        };
        for ev in events {
            match ev.state {
                "media" => {
                    if let Some(b64) = ev.data.as_deref() {
                        match STANDARD.decode(b64) {
                            Ok(bytes) if !bytes.is_empty() => {
                                bytes_total += bytes.len() as u64;
                                match tx.try_send(bytes) {
                                    Ok(()) => frames += 1,
                                    // queue full: drop this chunk; the stack resumes on next keyframe
                                    Err(mpsc::TrySendError::Full(_)) => {}
                                    Err(mpsc::TrySendError::Disconnected(_)) => stdout_open = false,
                                }
                            }
                            Ok(_) => {}
                            Err(_) => elog("warn: media chunk base64 decode failed"),
                        }
                    }
                }
                "error" => {
                    let error = ev.error.unwrap_or_else(|| {
                        AppError::new("videoError", "session error without detail", true)
                    });
                    break 'session Err(error);
                }
                "stopped" => {
                    elog("session stopped");
                    break 'session Ok(());
                }
                "authenticated" => elog("authenticated"),
                "waiting-frame" => elog("waiting-frame"),
                "throughput" => {
                    if let Some(bps) = ev.receive_bytes_per_second {
                        elog(format!("throughput {bps} B/s"));
                    }
                }
                other => {
                    if other != "shared-live" {
                        elog(format!("state={other}"));
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    stop.store(true, Ordering::Release);
    let _ = sessions.stop(&home.id, 1, &device.did, &session_id);
    elog(format!("stream finished; frames={frames} bytes={bytes_total}"));
    outcome
}

fn exit_code_for(error: &AppError) -> i32 {
    match error.kind.as_str() {
        "authExpired" => EXIT_AUTH_EXPIRED,
        "usage" => EXIT_USAGE,
        _ => EXIT_OTHER,
    }
}

/// Process entry: load credentials, locate device, stream with retries; returns exit code.
pub async fn run(opts: Options) -> i32 {
    let creds = match load_credentials(&opts) {
        Ok(c) => c,
        Err(e) => {
            elog(format!("error: [{}] {}", e.kind, e.message));
            return EXIT_USAGE;
        }
    };
    let cloud = match Cloud::new(creds) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            elog(format!("error: [{}] {}", e.kind, e.message));
            return EXIT_USAGE;
        }
    };
    let (home, device) = match find_device(&cloud, &opts.did).await {
        Ok(x) => x,
        Err(e) => {
            elog(format!("error: [{}] {}", e.kind, e.message));
            return exit_code_for(&e);
        }
    };
    if !camera::category_supported(&device) {
        elog("error: device is not a camera");
        return EXIT_USAGE;
    }
    if !device.online {
        elog("warn: device reports offline; attempting anyway");
    }
    let panel = match SpecRepository::new().and_then(|specs| Ok(specs)) {
        Ok(specs) => match specs.panel(&device).await {
            Ok(p) => p,
            Err(e) => {
                elog(format!("error: panel: [{}] {}", e.kind, e.message));
                return exit_code_for(&e);
            }
        },
        Err(e) => {
            elog(format!("error: spec repository: [{}] {}", e.kind, e.message));
            return EXIT_OTHER;
        }
    };

    // Dedicated stdout writer thread: decouples pipe backpressure from the 50 ms keepalive loop.
    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(256);
    let writer = std::thread::spawn(move || {
        let stdout = std::io::stdout();
        let mut out = stdout.lock();
        while let Ok(buf) = rx.recv() {
            if out.write_all(&buf).is_err() {
                break;
            }
            let _ = out.flush();
        }
    });

    let mut attempt: u32 = 0;
    let code = loop {
        match stream_once(&cloud, &home, &device, &panel, &opts, &tx).await {
            Ok(()) => break EXIT_OK,
            Err(e) if e.kind == "authExpired" => {
                elog(format!(
                    "error: authExpired: 小米服务拒绝访问，请重新登录。({})",
                    e.message
                ));
                break EXIT_AUTH_EXPIRED;
            }
            Err(e) => {
                attempt += 1;
                if attempt > opts.max_retries {
                    elog(format!(
                        "error: giving up after {attempt} attempts: [{}] {}",
                        e.kind, e.message
                    ));
                    break EXIT_EXHAUSTED;
                }
                let backoff = std::cmp::min(30u64, 1u64 << std::cmp::min(attempt, 5));
                elog(format!(
                    "stream error: [{}] {}; reconnecting in {}s (attempt {}/{})",
                    e.kind, e.message, backoff, attempt, opts.max_retries
                ));
                tokio::time::sleep(Duration::from_secs(backoff)).await;
            }
        }
    };

    drop(tx);
    let _ = writer.join();
    elog("stop requested; exit");
    code
}
