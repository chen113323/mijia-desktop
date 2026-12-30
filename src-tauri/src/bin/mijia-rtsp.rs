//! Standalone diagnostic runner for the built-in RTSP server.
//!
//! Build: cargo build --release --no-default-features --features headless --bin mijia-rtsp
//! Uses the credentials saved by the desktop login and a temporary settings file,
//! so it does not touch the real application settings.

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use mijia_desktop::app_settings::Store;
use mijia_desktop::rtsp::{self, Manager};

fn fail(message: impl AsRef<str>, code: i32) -> ! {
    eprintln!("error: {}", message.as_ref());
    std::process::exit(code);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut port: u16 = 8554;
    let mut bind = "127.0.0.1".to_string();
    let mut quality = "hd".to_string();
    let mut list_only = false;
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "--port" => {
                index += 1;
                port = args
                    .get(index)
                    .and_then(|value| value.parse::<u16>().ok())
                    .filter(|value| *value >= 1024)
                    .unwrap_or_else(|| fail("invalid --port (>=1024)", 3));
            }
            "--bind" => {
                index += 1;
                bind = args.get(index).cloned().unwrap_or_else(|| fail("--bind needs a value", 3));
                if !matches!(bind.as_str(), "127.0.0.1" | "0.0.0.0") {
                    fail("--bind must be 127.0.0.1 or 0.0.0.0", 3);
                }
            }
            "--quality" => {
                index += 1;
                quality = args.get(index).cloned().unwrap_or_else(|| fail("--quality needs a value", 3));
                if !matches!(quality.as_str(), "auto" | "sd" | "hd") {
                    fail("--quality must be auto, sd or hd", 3);
                }
            }
            "--list" => list_only = true,
            "--help" | "-h" => {
                println!("Usage: mijia-rtsp [--port 8554] [--bind 127.0.0.1] [--quality hd] [--list]");
                return;
            }
            other => fail(format!("unknown argument {other:?}"), 3),
        }
        index += 1;
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| fail(format!("tokio runtime: {error}"), 1));
    runtime.block_on(async move {
        if list_only {
            match rtsp::discover_cameras().await {
                Ok(dids) => {
                    for did in dids {
                        println!("{did}");
                    }
                }
                Err(error) => fail(format!("[{}] {}", error.kind, error.message), 1),
            }
            return;
        }
        // Keep the temporary settings in a private directory so the shared
        // `app-settings-v1.json` schema and other running instances are untouched.
        let dir = std::env::temp_dir().join(format!("mijia-rtsp-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rtsp_path = dir.join("rtsp-settings-v1.json");
        let content = format!(
            "{{\"enabled\":true,\"port\":{port},\"bind\":\"{bind}\",\"quality\":\"{quality}\"}}"
        );
        if let Err(error) = std::fs::write(&rtsp_path, content) {
            fail(format!("write temp settings: {error}"), 1);
        }
        let store = match Store::open(dir.join("app-settings-v1.json")) {
            Ok(store) => Arc::new(store),
            Err(error) => fail(format!("settings: {}", error.message), 1),
        };
        let _ = std::fs::remove_dir_all(&dir);
        let manager = Manager::new(store);
        manager.apply().await;
        eprintln!("status: {}", manager.status());
        match rtsp::discover_cameras().await {
            Ok(dids) => {
                for did in dids {
                    println!("rtsp://{bind}:{port}/{did}");
                }
                let _ = std::io::stdout().flush();
            }
            Err(error) => eprintln!("warn: discover: [{}] {}", error.kind, error.message),
        }
        eprintln!("running; press Ctrl+C to stop");
        loop {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    });
}
