//! Tauri bridge for the built-in RTSP server: managed state, commands and
//! lifecycle hooks. Keeping the bridge here leaves upstream files with only
//! tiny hooks (startup, shutdown, logout cleanup and MCP port validation).

use std::sync::Arc;

use serde_json::{json, Value};
use tauri::Manager as _;

use super::settings::{RtspSettings, RtspStore};
use super::{discover_cameras, elog, Manager};
use crate::app_runtime::Runtime;
use crate::error::{AppError, Result};

/// Create the RTSP store and manager, register the manager as Tauri managed
/// state and start the server according to the saved settings.
pub fn install(app: &tauri::AppHandle) {
    let mcp_port = app.state::<Runtime>().settings.get().mcp.local_port;
    let store = match RtspStore::new() {
        Ok(store) => store,
        Err(error) => {
            elog(format!("failed to load rtsp settings: {}", error.message));
            return;
        }
    };
    store.avoid_mcp_port(mcp_port);
    let connections = app.state::<crate::state::AppState>().camera_connections();
    let manager = Arc::new(Manager::with_connections(Arc::new(store), connections));
    app.manage(manager.clone());
    tauri::async_runtime::spawn(async move {
        manager.apply().await;
    });
}

pub async fn shutdown(app: &tauri::AppHandle) {
    if let Some(manager) = manager(app) {
        manager.stop().await;
    }
}

pub fn manager(app: &tauri::AppHandle) -> Option<Arc<Manager>> {
    app.try_state::<Arc<Manager>>()
        .map(|state| state.inner().clone())
}

/// Called by `state_camera::stop_camera_sessions` on logout, account switch,
/// home switch and session expiry.
pub fn stop_streams(app: Option<&tauri::AppHandle>) {
    if let Some(app) = app {
        if let Some(manager) = manager(app) {
            manager.drop_streams();
        }
    }
}

/// Reject moving the MCP port onto the RTSP port (keeps the validation the
/// shared settings store used to perform when RTSP lived inside AppSettings).
pub fn validate_mcp_port(app: &tauri::AppHandle, mcp_port: u16) -> Result<()> {
    if manager(app).is_some_and(|manager| manager.port() == mcp_port) {
        return Err(AppError::invalid("RTSP 串流设置无效。"));
    }
    Ok(())
}

fn snapshot(app: &tauri::AppHandle) -> Value {
    match manager(app) {
        Some(manager) => json!({
            "settings": manager.settings_snapshot(),
            "status": manager.status(),
        }),
        None => json!({
            "settings": RtspSettings::default(),
            "status": {"state": "stopped", "error": null, "streams": []},
        }),
    }
}

#[tauri::command]
pub fn rtsp_settings(app: tauri::AppHandle) -> Result<Value> {
    Ok(snapshot(&app))
}

#[tauri::command]
pub fn rtsp_status(app: tauri::AppHandle) -> Value {
    manager(&app)
        .map(|manager| manager.status())
        .unwrap_or_else(|| json!({"state": "stopped", "error": null, "streams": []}))
}

#[tauri::command]
pub async fn change_rtsp_settings(app: tauri::AppHandle, value: RtspSettings) -> Result<Value> {
    value.validate()?;
    let mcp_port = app.state::<Runtime>().settings.get().mcp.local_port;
    if value.port == mcp_port {
        return Err(AppError::invalid("RTSP 串流设置无效。"));
    }
    let Some(manager) = manager(&app) else {
        return Err(AppError::new("rtspUnavailable", "RTSP 服务未初始化", false));
    };
    manager.save_settings(value)?;
    manager.apply().await;
    Ok(snapshot(&app))
}

#[tauri::command]
pub async fn rtsp_cameras() -> Result<Vec<String>> {
    discover_cameras().await
}
