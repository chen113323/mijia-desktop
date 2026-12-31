//! Application settings are independent of account presentation preferences.
use crate::error::{AppError, Result};
use serde::{Deserialize, Serialize};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        RwLock,
    },
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeTarget {
    pub scope: String,
    pub home_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged,deny_unknown_fields)]
pub enum StartupTarget {
    Home(HomeTarget),
    All { scope: String, #[serde(rename="allHomes")] all_homes: bool },
}
impl StartupTarget {
    fn valid(&self) -> bool {
        let scope = match self { Self::Home(h) => &h.scope, Self::All {scope,..} => scope };
        scope.len()==64 && scope.bytes().all(|c|c.is_ascii_hexdigit()) && match self {
            Self::Home(h) => !h.home_id.is_empty() && h.home_id.len()<=256,
            Self::All {all_homes,..} => *all_homes,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct McpSettings {
    pub enabled: bool,
    pub excluded_homes: Vec<HomeTarget>,
    pub local_port: u16,
}
impl Default for McpSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            excluded_homes: vec![],
            local_port: 8765,
        }
    }
}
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
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct AppSettings {
    pub version: u32,
    pub startup_monitor: bool,
    pub startup_home: Option<StartupTarget>,
    pub close_to_tray: bool,
    pub keep_awake: bool,
    pub mcp: McpSettings,
    pub rtsp: RtspSettings,
}
impl Default for AppSettings {
    fn default() -> Self {
        Self {
            version: 1,
            startup_monitor: false,
            startup_home: None,
            close_to_tray: true,
            keep_awake: true,
            mcp: McpSettings::default(),
            rtsp: RtspSettings::default(),
        }
    }
}
impl AppSettings {
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 || self.mcp.local_port < 1024 || self.mcp.excluded_homes.len() > 10000
        {
            return Err(AppError::invalid("应用设置无效。"));
        }
        if self.rtsp.port < 1024
            || self.rtsp.port == self.mcp.local_port
            || !matches!(self.rtsp.bind.as_str(), "127.0.0.1" | "0.0.0.0")
            || !matches!(self.rtsp.quality.as_str(), "auto" | "sd" | "hd")
        {
            return Err(AppError::invalid("RTSP 串流设置无效。"));
        }
        let mut identities = std::collections::HashSet::new();
        for home in &self.mcp.excluded_homes {
            if home.scope.len() != 64
                || !home.scope.bytes().all(|c| c.is_ascii_hexdigit())
                || home.home_id.is_empty()
                || home.home_id.len() > 256
                || !identities.insert((&home.scope, &home.home_id))
            {
                return Err(AppError::invalid("MCP 家庭选择无效。"));
            }
        }
        if self.startup_home.as_ref().is_some_and(|target| !target.valid()) {
            return Err(AppError::invalid("启动家庭无效。"));
        }
        Ok(())
    }
}
// Keep the original settings file readable by the released 0.1.0 client.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct DesktopOptions {
    pub auto_check_updates: bool,
    pub monitor_separate_window: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub monitor_split_lenses: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub silent_autostart: bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DesktopOption {
    AutoCheckUpdates,
    MonitorSeparateWindow,
    MonitorSplitLenses,
    SilentAutostart,
}

pub struct Store {
    value: RwLock<AppSettings>,
    desktop: RwLock<DesktopOptions>,
    pub revision: AtomicU64,
    pub grant_epoch: AtomicU64,
    path: PathBuf,
}
impl Store {
    pub fn new() -> Result<Self> {
        let root = directory()?;
        archive_retired_memory(&root)?;
        Self::open(root.join("app-settings-v1.json"))
    }
    pub fn open(path: PathBuf) -> Result<Self> {
        let desktop_path = path.with_file_name("desktop-options-v1.json");
        let rtsp_path = path.with_file_name(RTSP_FILE);
        let saved_desktop = match std::fs::read(&desktop_path) {
            Ok(bytes) => {
                // Retire the old key without discarding unrelated settings or accepting unknown ones.
                let mut stored: serde_json::Value = serde_json::from_slice(&bytes).map_err(storage)?;
                let migrated = stored.as_object_mut().and_then(|s| s.remove("strictCameraPrivacy")).is_some();
                let options: DesktopOptions = serde_json::from_value(stored).map_err(storage)?;
                if migrated {
                    atomic_write(&desktop_path, &serde_json::to_vec_pretty(&options).map_err(storage)?)?;
                }
                Some(options)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(storage(error)),
        };
        let mut desktop = saved_desktop.unwrap_or_default();
        // RTSP settings live in their own file so `app-settings-v1.json` stays
        // readable by released clients that reject unknown fields.
        let saved_rtsp = read_rtsp_file(&rtsp_path);
        let value = if path.exists() {
            if std::fs::metadata(&path).map_err(storage)?.len() > 2 * 1024 * 1024 {
                return Err(AppError::invalid("应用设置文件过大。"));
            }
            let bytes = std::fs::read(&path).map_err(storage)?;
            let (mut stored, migrated) = migrate(&bytes)?;
            let old_desktop = take_desktop_options(&mut stored)?;
            let old_rtsp = take_rtsp_settings(&mut stored);
            let old_rtsp_present = old_rtsp.is_some();
            let mut value: AppSettings = serde_json::from_value(stored).map_err(storage)?;
            let mut write_rtsp = false;
            if let Some(rtsp) = saved_rtsp {
                value.rtsp = rtsp;
            } else if let Some(rtsp) = old_rtsp {
                value.rtsp = rtsp;
                write_rtsp = true;
            }
            value.rtsp = sanitize_rtsp(value.rtsp, value.mcp.local_port);
            value.validate()?;
            if write_rtsp {
                atomic_write(&rtsp_path, &serde_json::to_vec_pretty(&value.rtsp).map_err(storage)?)?;
            }
            if let (None, Some(options)) = (saved_desktop, old_desktop) {
                atomic_write(&desktop_path, &serde_json::to_vec_pretty(&options).map_err(storage)?)?;
                desktop = options;
            }
            if migrated {
                let backup = path.with_file_name("app-settings-before-family-mcp-v1.json");
                if !backup.exists() {
                    std::fs::write(&backup, &bytes).map_err(storage)?;
                }
            }
            if migrated || old_desktop.is_some() || old_rtsp_present {
                atomic_write(&path, &settings_json(&value)?)?;
            }
            value
        } else {
            let mut value = AppSettings::default();
            if let Some(rtsp) = saved_rtsp {
                value.rtsp = rtsp;
            }
            value.rtsp = sanitize_rtsp(value.rtsp, value.mcp.local_port);
            value
        };
        value.validate()?;
        Ok(Self {
            value: RwLock::new(value),
            desktop: RwLock::new(desktop),
            revision: AtomicU64::new(0),
            grant_epoch: AtomicU64::new(0),
            path,
        })
    }
    pub fn get(&self) -> AppSettings {
        self.value.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn desktop_options(&self) -> DesktopOptions {
        *self.desktop.read().unwrap_or_else(|e| e.into_inner())
    }
    pub fn change_desktop_option(&self, option: DesktopOption, enabled: bool) -> Result<()> {
        let mut guard = self.desktop.write().map_err(storage)?;
        let mut next = *guard;
        match option {
            DesktopOption::AutoCheckUpdates => next.auto_check_updates = enabled,
            DesktopOption::MonitorSeparateWindow => next.monitor_separate_window = enabled,
            DesktopOption::MonitorSplitLenses => next.monitor_split_lenses = enabled,
            DesktopOption::SilentAutostart => next.silent_autostart = enabled,
        }
        if next != *guard {
            atomic_write(&self.path.with_file_name("desktop-options-v1.json"), &serde_json::to_vec_pretty(&next).map_err(storage)?)?;
            *guard = next;
        }
        Ok(())
    }
    pub fn save(&self, value: AppSettings) -> Result<()> {
        let mut guard = self.value.write().map_err(storage)?;
        value.validate()?;
        if matches!(value.startup_home,Some(StartupTarget::All{..})) && self.path.exists() {
            let backup=self.path.with_file_name("app-settings-before-all-home-monitor-v1.json");
            if !backup.exists(){std::fs::copy(&self.path,backup).map_err(storage)?;}
        }
        let rtsp_path = self.path.with_file_name(RTSP_FILE);
        if guard.rtsp != value.rtsp || !rtsp_path.exists() {
            atomic_write(&rtsp_path, &serde_json::to_vec_pretty(&value.rtsp).map_err(storage)?)?;
        }
        atomic_write(&self.path, &settings_json(&value)?)?;
        if guard.mcp.excluded_homes != value.mcp.excluded_homes
            || guard.mcp.enabled != value.mcp.enabled
        {
            self.grant_epoch.fetch_add(1, Ordering::AcqRel);
        }
        *guard = value;
        self.revision.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
    pub fn home_selected(&self, scope: &str, home: &str) -> bool {
        !self
            .get()
            .mcp
            .excluded_homes
            .iter()
            .any(|h| h.scope == scope && h.home_id == home)
    }
}
fn archive_retired_memory(root: &std::path::Path) -> Result<()> {
    let source = root.join("mcp/memories");
    if !source.exists() {
        return Ok(());
    }
    let base = root.canonicalize().map_err(storage)?;
    let actual = source.canonicalize().map_err(storage)?;
    if !actual.starts_with(&base) {
        return Err(storage("retired memory path escapes application directory"));
    }
    let parent = root.join("mcp/retired");
    std::fs::create_dir_all(&parent).map_err(storage)?;
    if !parent.canonicalize().map_err(storage)?.starts_with(&base) {
        return Err(storage("archive path escapes application directory"));
    }
    let destination = parent.join(format!("memories-{}", uuid::Uuid::new_v4()));
    std::fs::rename(source, destination).map_err(storage)?;
    Ok(())
}
fn migrate(bytes: &[u8]) -> Result<(serde_json::Value, bool)> {
    let mut stored: serde_json::Value = serde_json::from_slice(bytes).map_err(storage)?;
    let mut changed = false;
    if let Some(object) = stored.as_object_mut() {
        changed |= object.remove("autoUpdate").is_some();
    }
    if let Some(mcp) = stored.get_mut("mcp").and_then(|v| v.as_object_mut()) {
        for key in [
            "home",
            "grants",
            "lightingChannels",
            "lanEnabled",
            "lanPort",
            "interface",
        ] {
            changed |= mcp.remove(key).is_some();
        }
    }
    Ok((stored, changed))
}

fn take_desktop_options(stored: &mut serde_json::Value) -> Result<Option<DesktopOptions>> {
    let Some(object) = stored.as_object_mut() else { return Ok(None) };
    let migrated: serde_json::Map<_, _> = ["autoCheckUpdates", "monitorSeparateWindow"]
        .into_iter()
        .filter_map(|key| object.remove(key).map(|value| (key.to_owned(), value)))
        .collect();
    if migrated.is_empty() { return Ok(None) }
    serde_json::from_value(serde_json::Value::Object(migrated)).map(Some).map_err(storage)
}

/// File that stores RTSP settings separately from the shared settings file.
const RTSP_FILE: &str = "rtsp-settings-v1.json";

/// Pull an inline `rtsp` object out of the shared settings file (written by
/// early fork builds) so the shared file can be rewritten without it.
fn take_rtsp_settings(stored: &mut serde_json::Value) -> Option<RtspSettings> {
    let value = stored.as_object_mut()?.remove("rtsp")?;
    serde_json::from_value(value).ok()
}

/// Serialize the shared settings file without the fork-only `rtsp` field.
fn settings_json(value: &AppSettings) -> Result<Vec<u8>> {
    let mut stored = serde_json::to_value(value).map_err(storage)?;
    if let Some(object) = stored.as_object_mut() {
        object.remove("rtsp");
    }
    serde_json::to_vec_pretty(&stored).map_err(storage)
}

/// RTSP settings are auxiliary: an unreadable file must never block the app
/// from starting, so fall back to defaults instead of returning an error.
fn read_rtsp_file(path: &std::path::Path) -> Option<RtspSettings> {
    match std::fs::read(path) {
        Ok(bytes) => match serde_json::from_slice::<RtspSettings>(&bytes) {
            Ok(value) => Some(value),
            Err(_) => {
                eprintln!("[settings] ignoring unreadable RTSP settings file");
                None
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            eprintln!("[settings] failed to read RTSP settings file: {error}");
            None
        }
    }
}

/// Replace invalid RTSP settings (bad port/bind/quality or a port clash with
/// MCP) with defaults so the shared settings file can never fail validation
/// because of a stale RTSP value.
fn sanitize_rtsp(rtsp: RtspSettings, mcp_port: u16) -> RtspSettings {
    let valid = rtsp.port >= 1024
        && rtsp.port != mcp_port
        && matches!(rtsp.bind.as_str(), "127.0.0.1" | "0.0.0.0")
        && matches!(rtsp.quality.as_str(), "auto" | "sd" | "hd");
    if valid {
        return rtsp;
    }
    eprintln!("[settings] ignoring invalid RTSP settings");
    let mut fallback = RtspSettings::default();
    while fallback.port == mcp_port {
        fallback.port = fallback.port.saturating_add(1);
    }
    fallback
}

pub fn directory() -> Result<PathBuf> {
    Ok(crate::platform_paths::local_data_dir()
        .ok_or_else(|| AppError::new("storage", "无法取得用户目录。", false))?
        .join("io.mijiadesktop.client"))
}
pub fn storage(_: impl std::fmt::Display) -> AppError {
    AppError::new("storage", "无法读取或保存应用设置。", true)
}
pub fn atomic_write(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(storage)?;
    }
    let temporary = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&temporary, bytes).map_err(storage)?;
    std::fs::rename(&temporary, path).map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn startup_target_reads_legacy_and_all_households_without_virtual_home_id() {
        let scope="a".repeat(64);
        for target in [serde_json::json!({"scope":scope,"homeId":"1"}),serde_json::json!({"scope":scope,"allHomes":true})] {
            let value:AppSettings=serde_json::from_value(serde_json::json!({"startupHome":target})).unwrap();value.validate().unwrap();assert_eq!(serde_json::to_value(value).unwrap()["startupHome"],target);
        }
        let value:AppSettings=serde_json::from_value(serde_json::json!({"startupHome":{"scope":scope,"allHomes":false}})).unwrap();assert!(value.validate().is_err());
        assert!(serde_json::from_value::<AppSettings>(serde_json::json!({"startupHome":{"scope":scope,"homeId":"1","allHomes":true}})).is_err());
    }
    #[test]
    fn homes_default_selected_and_exclusions_are_account_scoped() {
        let mut value = AppSettings::default();
        assert!(!value.mcp.enabled && value.mcp.excluded_homes.is_empty());
        value.mcp.excluded_homes.push(HomeTarget {
            scope: "a".repeat(64),
            home_id: "1".into(),
        });
        let store = Store {
            value: RwLock::new(value),
            desktop: RwLock::new(DesktopOptions::default()),
            revision: AtomicU64::new(0),
            grant_epoch: AtomicU64::new(0),
            path: PathBuf::new(),
        };
        assert!(!store.home_selected(&"a".repeat(64), "1"));
        assert!(store.home_selected(&"b".repeat(64), "1"));
        assert!(store.home_selected(&"a".repeat(64), "new-home"));
    }
    #[test]
    fn migration_discards_device_grants_but_preserves_enable_port_and_other_settings() {
        let (v,changed)=migrate(br#"{"version":1,"closeToTray":false,"mcp":{"enabled":true,"localPort":9020,"home":{"scope":"old","homeId":"1"},"grants":[{"did":"old"}],"lightingChannels":[]}}"#).unwrap();
        assert!(changed);
        let s: AppSettings = serde_json::from_value(v).unwrap();
        assert!(
            s.mcp.enabled
                && !s.close_to_tray
                && s.mcp.local_port == 9020
                && s.mcp.excluded_homes.is_empty()
        );
        let (_, again) = migrate(&serde_json::to_vec(&s).unwrap()).unwrap();
        assert!(!again);
    }
    #[test]
    fn duplicate_exclusions_and_unknown_ipc_fields_rejected() {
        let mut s = AppSettings::default();
        let h = HomeTarget {
            scope: "a".repeat(64),
            home_id: "1".into(),
        };
        s.mcp.excluded_homes = vec![h.clone(), h];
        assert!(s.validate().is_err());
        assert!(serde_json::from_value::<McpSettings>(serde_json::json!({"grants":[]})).is_err());
    }
    #[test]
    fn retired_desktop_key_preserves_startup_and_monitor_preferences() {
        let root = std::env::temp_dir().join(format!("mijia-retired-option-{}", uuid::Uuid::new_v4()));
        let path = root.join("desktop-options-v1.json");
        atomic_write(&path, br#"{"strictCameraPrivacy":true,"silentAutostart":true,"monitorSplitLenses":true}"#).unwrap();
        let store = Store::open(root.join("app-settings-v1.json")).unwrap();
        let options = store.desktop_options();
        assert!(options.silent_autostart && options.monitor_split_lenses);
        assert_eq!(serde_json::from_slice::<DesktopOptions>(&std::fs::read(&path).unwrap()).unwrap(), options);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(root).unwrap();
    }
    #[test]
    fn desktop_options_migrate_without_changing_the_released_settings_schema() {
        let root = std::env::temp_dir().join(format!("mijia-desktop-options-{}", uuid::Uuid::new_v4()));
        let path = root.join("app-settings-v1.json");
        atomic_write(&path, br#"{"version":1,"closeToTray":false,"autoUpdate":true}"#).unwrap();
        assert_eq!(Store::open(path.clone()).unwrap().desktop_options(), DesktopOptions::default());
        let early = br#"{"version":1,"closeToTray":false,"autoCheckUpdates":true}"#;
        atomic_write(&path, early).unwrap();
        let store = Store::open(path.clone()).unwrap();
        assert!(store.desktop_options().auto_check_updates);
        assert!(!store.desktop_options().monitor_separate_window);
        assert!(!store.desktop_options().monitor_split_lenses);
        assert!(!store.desktop_options().silent_autostart);
        store.change_desktop_option(DesktopOption::SilentAutostart, true).unwrap();
        store.change_desktop_option(DesktopOption::MonitorSeparateWindow, true).unwrap();
        store.change_desktop_option(DesktopOption::MonitorSplitLenses, true).unwrap();
        assert!(serde_json::from_slice::<AppSettings>(&std::fs::read(&path).unwrap()).is_ok());
        assert!(!store.get().close_to_tray);
        // Simulate restarting after the sidecar was written, before cleanup.
        store.change_desktop_option(DesktopOption::AutoCheckUpdates, false).unwrap();
        atomic_write(&path, early).unwrap();
        let reopened = Store::open(path).unwrap();
        assert!(!reopened.desktop_options().auto_check_updates);
        assert!(reopened.desktop_options().monitor_separate_window);
        assert!(reopened.desktop_options().monitor_split_lenses);
        assert!(reopened.desktop_options().silent_autostart);
    }
    #[test]
    fn rtsp_settings_are_backward_compatible_and_validated() {
        let legacy: AppSettings = serde_json::from_value(serde_json::json!({"version":1})).unwrap();
        assert_eq!(legacy.rtsp, RtspSettings::default());
        assert!(!legacy.rtsp.enabled && legacy.rtsp.port == 8554);
        assert_eq!(legacy.rtsp.bind, "127.0.0.1");
        assert_eq!(legacy.rtsp.quality, "hd");
        legacy.validate().unwrap();
        let mut bad_port = AppSettings::default();
        bad_port.rtsp.port = 80;
        assert!(bad_port.validate().is_err());
        let mut clash = AppSettings::default();
        clash.rtsp.port = clash.mcp.local_port;
        assert!(clash.validate().is_err());
        let mut bad_bind = AppSettings::default();
        bad_bind.rtsp.bind = "192.168.1.2".into();
        assert!(bad_bind.validate().is_err());
        let mut bad_quality = AppSettings::default();
        bad_quality.rtsp.quality = "4k".into();
        assert!(bad_quality.validate().is_err());
        let mut enabled = AppSettings::default();
        enabled.rtsp.enabled = true;
        enabled.rtsp.bind = "0.0.0.0".into();
        enabled.rtsp.quality = "sd".into();
        enabled.validate().unwrap();
    }
    #[test]
    fn rtsp_settings_are_stored_outside_the_released_settings_file() {
        let root = std::env::temp_dir()
            .join(format!("mijia-rtsp-settings-{}", uuid::Uuid::new_v4()));
        let path = root.join("app-settings-v1.json");
        // Schema of the released client: unknown fields are rejected.
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Released {
            version: u32,
            startup_monitor: bool,
            startup_home: Option<serde_json::Value>,
            close_to_tray: bool,
            keep_awake: bool,
            mcp: serde_json::Value,
        }
        let store = Store::open(path.clone()).unwrap();
        let mut value = AppSettings::default();
        value.rtsp.enabled = true;
        value.rtsp.bind = "0.0.0.0".into();
        value.rtsp.quality = "sd".into();
        store.save(value.clone()).unwrap();
        let main: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(main.get("rtsp").is_none());
        let _: Released = serde_json::from_value(main).unwrap();
        assert!(root.join(RTSP_FILE).is_file());
        let reopened = Store::open(path.clone()).unwrap();
        assert_eq!(reopened.get().rtsp, value.rtsp);

        // Inline `rtsp` from early fork builds migrates out of the shared file.
        let legacy = serde_json::json!({"version":1,"closeToTray":false,"rtsp":{"enabled":true,"port":8555,"bind":"127.0.0.1","quality":"hd"}});
        atomic_write(&path, &serde_json::to_vec_pretty(&legacy).unwrap()).unwrap();
        std::fs::remove_file(root.join(RTSP_FILE)).unwrap();
        let migrated = Store::open(path.clone()).unwrap();
        assert!(migrated.get().rtsp.enabled && migrated.get().rtsp.port == 8555);
        assert!(!migrated.get().close_to_tray);
        let main: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(main.get("rtsp").is_none());
        let saved: RtspSettings =
            serde_json::from_slice(&std::fs::read(root.join(RTSP_FILE)).unwrap()).unwrap();
        assert_eq!(saved, migrated.get().rtsp);

        // A corrupt or invalid RTSP file must never block startup.
        std::fs::write(root.join(RTSP_FILE), b"{not json").unwrap();
        assert!(Store::open(path.clone()).is_ok());
        std::fs::write(
            root.join(RTSP_FILE),
            br#"{"enabled":true,"port":80,"bind":"bad","quality":"4k"}"#,
        )
        .unwrap();
        assert_eq!(
            Store::open(path.clone()).unwrap().get().rtsp,
            RtspSettings::default()
        );

        // A saved MCP port clash is sanitized instead of failing validation.
        std::fs::write(
            root.join(RTSP_FILE),
            br#"{"enabled":true,"port":8554,"bind":"127.0.0.1","quality":"hd"}"#,
        )
        .unwrap();
        atomic_write(&path, br#"{"version":1,"mcp":{"localPort":8554}}"#).unwrap();
        let sanitized = Store::open(path).unwrap();
        assert_ne!(sanitized.get().rtsp.port, 8554);
        assert!(sanitized.get().validate().is_ok());
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn retired_memories_are_archived_once_without_changing_other_preferences() {
        let root =
            std::env::temp_dir().join(format!("mijia-family-migration-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("mcp/memories")).unwrap();
        std::fs::write(root.join("mcp/memories/old.json"), b"old memory").unwrap();
        std::fs::write(root.join("desktop-widgets-v3.json"), b"layout unchanged").unwrap();
        archive_retired_memory(&root).unwrap();
        archive_retired_memory(&root).unwrap();
        assert!(!root.join("mcp/memories").exists());
        let archives = std::fs::read_dir(root.join("mcp/retired"))
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(archives.len(), 1);
        assert_eq!(
            std::fs::read(archives[0].path().join("old.json")).unwrap(),
            b"old memory"
        );
        assert_eq!(
            std::fs::read(root.join("desktop-widgets-v3.json")).unwrap(),
            b"layout unchanged"
        );
    }
}
