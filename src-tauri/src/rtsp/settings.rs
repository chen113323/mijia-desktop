//! RTSP settings stored in their own file (`rtsp-settings-v1.json`) so the
//! shared `app-settings-v1.json` remains compatible with released clients and
//! upstream changes to `AppSettings` never touch RTSP state.

use std::path::{Path, PathBuf};
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use crate::app_settings::{atomic_write, directory, storage};
use crate::error::{AppError, Result};

pub const FILE_NAME: &str = "rtsp-settings-v1.json";

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct RtspSettings {
    pub enabled: bool,
    pub port: u16,
    /// `127.0.0.1` = local only, `0.0.0.0` = LAN accessible.
    pub bind: String,
    /// `auto` | `sd` | `hd`
    pub quality: String,
}

impl Default for RtspSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            port: 8554,
            bind: "127.0.0.1".to_string(),
            quality: "hd".to_string(),
        }
    }
}

impl RtspSettings {
    /// Basic validation (range / bind / quality). The MCP port clash is checked
    /// where both ports are known (`rtsp::desktop` and `RtspStore::avoid_mcp_port`).
    pub fn validate(&self) -> Result<()> {
        if self.port < 1024
            || !matches!(self.bind.as_str(), "127.0.0.1" | "0.0.0.0")
            || !matches!(self.quality.as_str(), "auto" | "sd" | "hd")
        {
            return Err(AppError::invalid("RTSP 串流设置无效。"));
        }
        Ok(())
    }
}

/// Invalid values fall back to defaults so a stale RTSP file never blocks the app.
pub fn sanitize(rtsp: RtspSettings) -> RtspSettings {
    if rtsp.validate().is_ok() {
        return rtsp;
    }
    eprintln!("[rtsp] ignoring invalid RTSP settings");
    RtspSettings::default()
}

pub struct RtspStore {
    path: PathBuf,
    value: RwLock<RtspSettings>,
}

impl RtspStore {
    pub fn new() -> Result<Self> {
        Self::open(directory()?.join(FILE_NAME))
    }

    pub fn open(path: PathBuf) -> Result<Self> {
        let value = read_rtsp_file(&path).unwrap_or_default();
        Ok(Self {
            path,
            value: RwLock::new(sanitize(value)),
        })
    }

    pub fn get(&self) -> RtspSettings {
        self.value.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn save(&self, value: RtspSettings) -> Result<()> {
        value.validate()?;
        let mut guard = self.value.write().map_err(storage)?;
        atomic_write(&self.path, &serde_json::to_vec_pretty(&value).map_err(storage)?)?;
        *guard = value;
        Ok(())
    }

    /// If the RTSP port equals the MCP port, move RTSP to the next port and
    /// persist the change (keeps the old `AppSettings::validate` guarantee
    /// that the two listeners never share a port).
    pub fn avoid_mcp_port(&self, mcp_port: u16) {
        let mut current = self.get();
        if current.port != mcp_port {
            return;
        }
        current.port = match mcp_port.checked_add(1) {
            Some(port) if port >= 1024 => port,
            _ => 8554,
        };
        if let Err(error) = self.save(current) {
            eprintln!("[rtsp] failed to persist adjusted port: {}", error.message);
        }
    }
}

fn read_rtsp_file(path: &Path) -> Option<RtspSettings> {
    match std::fs::read(path) {
        Ok(bytes) => match serde_json::from_slice::<RtspSettings>(&bytes) {
            Ok(value) => Some(value),
            Err(_) => {
                eprintln!("[rtsp] ignoring unreadable RTSP settings file");
                None
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            eprintln!("[rtsp] failed to read RTSP settings file: {error}");
            None
        }
    }
}

/// Remove an inline `rtsp` object written by early fork builds from the shared
/// settings JSON and migrate it into the standalone RTSP file. Returns `true`
/// when the shared file no longer matches the released schema and must be
/// rewritten without the field.
pub fn migrate_inline(stored: &mut serde_json::Value, app_settings_path: &Path) -> bool {
    let Some(object) = stored.as_object_mut() else {
        return false;
    };
    let Some(value) = object.remove("rtsp") else {
        return false;
    };
    let rtsp_path = app_settings_path.with_file_name(FILE_NAME);
    if !rtsp_path.exists() {
        if let Ok(rtsp) = serde_json::from_value::<RtspSettings>(value) {
            let _ = atomic_write(
                &rtsp_path,
                &serde_json::to_vec_pretty(&sanitize(rtsp)).unwrap_or_default(),
            );
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> PathBuf {
        std::env::temp_dir().join(format!("mijia-rtsp-settings-{}", uuid::Uuid::new_v4()))
    }

    #[test]
    fn defaults_and_validation() {
        let legacy: RtspSettings = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(legacy, RtspSettings::default());
        assert!(!legacy.enabled && legacy.port == 8554);
        assert_eq!(legacy.bind, "127.0.0.1");
        assert_eq!(legacy.quality, "hd");
        legacy.validate().unwrap();

        let mut bad_port = RtspSettings::default();
        bad_port.port = 80;
        assert!(bad_port.validate().is_err());
        let mut bad_bind = RtspSettings::default();
        bad_bind.bind = "192.168.1.2".into();
        assert!(bad_bind.validate().is_err());
        let mut bad_quality = RtspSettings::default();
        bad_quality.quality = "4k".into();
        assert!(bad_quality.validate().is_err());
        let enabled = RtspSettings {
            enabled: true,
            port: 8555,
            bind: "0.0.0.0".into(),
            quality: "sd".into(),
        };
        enabled.validate().unwrap();
        assert_eq!(sanitize(bad_port), RtspSettings::default());
    }

    #[test]
    fn store_round_trips_and_rejects_invalid_values() {
        let root = temp_dir();
        let path = root.join(FILE_NAME);
        let store = RtspStore::open(path.clone()).unwrap();
        assert_eq!(store.get(), RtspSettings::default());

        let value = RtspSettings {
            enabled: true,
            port: 8555,
            bind: "0.0.0.0".into(),
            quality: "sd".into(),
        };
        store.save(value.clone()).unwrap();
        let reopened = RtspStore::open(path.clone()).unwrap();
        assert_eq!(reopened.get(), value);

        let mut bad = value.clone();
        bad.port = 80;
        assert!(store.save(bad).is_err());
        assert_eq!(store.get(), value);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn corrupt_or_invalid_file_falls_back_to_defaults() {
        let root = temp_dir();
        let path = root.join(FILE_NAME);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(&path, b"{not json").unwrap();
        assert_eq!(RtspStore::open(path.clone()).unwrap().get(), RtspSettings::default());
        std::fs::write(&path, br#"{"enabled":true,"port":80,"bind":"bad","quality":"4k"}"#).unwrap();
        assert_eq!(RtspStore::open(path.clone()).unwrap().get(), RtspSettings::default());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn inline_settings_migrate_to_the_standalone_file() {
        let root = temp_dir();
        let app_path = root.join("app-settings-v1.json");
        let rtsp_path = root.join(FILE_NAME);
        let mut stored = serde_json::json!({
            "version": 1,
            "closeToTray": false,
            "rtsp": {"enabled": true, "port": 8555, "bind": "127.0.0.1", "quality": "hd"}
        });
        assert!(migrate_inline(&mut stored, &app_path));
        assert!(stored.get("rtsp").is_none());
        let migrated: RtspSettings =
            serde_json::from_slice(&std::fs::read(&rtsp_path).unwrap()).unwrap();
        assert!(migrated.enabled && migrated.port == 8555);

        // An existing standalone file is never overwritten by migration.
        let mut again = serde_json::json!({"version":1,"rtsp":{"enabled":false,"port":9000,"bind":"127.0.0.1","quality":"sd"}});
        assert!(migrate_inline(&mut again, &app_path));
        assert_eq!(RtspStore::open(rtsp_path).unwrap().get().port, 8555);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn avoid_mcp_port_moves_conflicting_port() {
        let root = temp_dir();
        let path = root.join(FILE_NAME);
        let store = RtspStore::open(path.clone()).unwrap();
        store
            .save(RtspSettings {
                enabled: true,
                port: 8554,
                bind: "127.0.0.1".into(),
                quality: "hd".into(),
            })
            .unwrap();
        store.avoid_mcp_port(8554);
        assert_ne!(store.get().port, 8554);
        assert_eq!(RtspStore::open(path).unwrap().get().port, store.get().port);
        let _ = std::fs::remove_dir_all(root);
    }
}
