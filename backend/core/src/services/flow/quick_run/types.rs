//! Types and data structures for the Flow workspace Quick Run feature.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex as SyncMutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Notify;

use crate::utils::types::remotes::{OperationType, dest_path, source_paths};

/// A saved "quick run" record stored in `quick_runs` sub-settings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QuickRun {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub operation_type: OperationType,
    pub remote_name: String,
    pub config: Value,
}

impl QuickRun {
    #[must_use]
    pub(crate) fn with_current_options(mut self) -> Self {
        if self.operation_type == OperationType::Bisync {
            crate::utils::json_helpers::normalize_bisync_config(&mut self.config);
        }
        if let Some(rclone) = self.config.get_mut("rclone").and_then(Value::as_object_mut) {
            crate::rclone::commands::sync::normalize_dry_run(rclone);
            if let Some(backend) = rclone.get_mut("backend").and_then(Value::as_object_mut) {
                crate::rclone::commands::sync::normalize_dry_run(backend);
            }
        }
        self
    }

    /// The app-level settings (scheduling, watching, tray); all of them are optional.
    fn app(&self) -> Option<&Value> {
        self.config.get("app")
    }

    #[must_use]
    pub fn is_autostart(&self) -> bool {
        self.app_flag("autoStart")
    }

    /// Seconds to wait after startup before auto-starting.
    #[must_use]
    pub fn autostart_delay_secs(&self) -> u64 {
        self.app_number("autoStartDelay").unwrap_or(0)
    }

    #[must_use]
    pub fn is_cron_enabled(&self) -> bool {
        self.app_flag("cronEnabled")
    }

    #[must_use]
    pub fn cron_expression(&self) -> Option<String> {
        self.app()?
            .get("cronExpression")?
            .as_str()
            .map(String::from)
    }

    #[must_use]
    pub fn is_watch_enabled(&self) -> bool {
        self.app_flag("watchEnabled")
    }

    /// Seconds to wait after a change before the watcher runs; `None` means the default.
    #[must_use]
    pub fn watch_delay(&self) -> Option<u64> {
        self.app_number("watchDelay")
    }

    #[must_use]
    pub fn watch_changed_only(&self) -> bool {
        self.app_flag("watchChangedOnly")
    }

    #[cfg(any(feature = "tray", test))]
    #[must_use]
    pub fn is_show_on_tray(&self) -> bool {
        self.app()
            .and_then(|app| app.get("showOnTray"))
            .and_then(Value::as_bool)
            .unwrap_or(true)
    }

    /// What the watcher observes: the paths set for watching, else the paths the run reads from.
    #[must_use]
    pub fn watch_paths(&self) -> Vec<String> {
        let chosen: Vec<String> = self
            .app()
            .and_then(|app| app.get("watchPaths"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|path| !path.trim().is_empty())
            .map(String::from)
            .collect();
        if !chosen.is_empty() {
            return chosen;
        }
        self.config
            .get("rclone")
            .map(source_paths)
            .unwrap_or_default()
            .into_iter()
            .filter(|path| !path.trim().is_empty())
            .collect()
    }

    /// Where the run writes to, for the automation that watches or schedules it.
    #[must_use]
    pub fn dest_path(&self) -> Option<String> {
        self.config
            .get("rclone")
            .and_then(dest_path)
            .filter(|path| !path.trim().is_empty())
    }

    fn app_flag(&self, key: &str) -> bool {
        self.app()
            .and_then(|app| app.get(key))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    fn app_number(&self, key: &str) -> Option<u64> {
        self.app()?.get(key)?.as_u64()
    }
}

/// Input payload sent from frontend when creating or updating a quick run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QuickRunInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub operation_type: OperationType,
    pub remote_name: String,
    pub config: Value,
}

/// Identifies a wizard preview before rclone has returned a job ID.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuickRunPreview {
    pub backend_name: String,
    pub execute_id: String,
    #[serde(default)]
    pub profile: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ActiveQuickRunPreview {
    pub(crate) record: QuickRun,
    pub(crate) backend: crate::rclone::backend::types::Backend,
    pub(crate) profile: bool,
    pub(crate) start_submitted: bool,
    pub(crate) job_id: Option<u64>,
    pub(crate) created_at: Instant,
}

#[derive(Debug, Clone)]
pub(crate) struct RecoveredQuickRunPreview {
    pub(crate) quick_run_id: String,
    pub(crate) recovered_at: Instant,
}

/// Temporary runs and recovery confirmations for one backend, keyed by execution ID.
#[derive(Default)]
pub(crate) struct QuickRunPreviews {
    pub(crate) active: HashMap<String, ActiveQuickRunPreview>,
    pub(crate) recovered: HashMap<String, RecoveredQuickRunPreview>,
    pub(crate) profile_snapshots: HashMap<String, BisyncProfilePreview>,
}

pub(crate) struct BisyncProfilePreview {
    pub(crate) completed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) backend_revision: String,
    pub(crate) remote_name: String,
    pub(crate) execute_id: String,
    pub(crate) job_id: u64,
    pub(crate) payload: Value,
}

const CONFIRMED_STOP_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

#[derive(Debug, Default)]
struct QuickRunLaunchInner {
    in_flight: HashMap<String, usize>,
    deleting: HashMap<String, usize>,
    unconfirmed: HashMap<String, HashSet<String>>,
    confirmed_stops: HashMap<(String, String), Instant>,
}

/// Coordinates in-flight Quick Run launches with deletion on a single backend so a launch
/// that has not registered a job in `JobCache` yet cannot outlive Undo / deletion.
#[derive(Debug, Default)]
pub(crate) struct QuickRunLaunchRegistry {
    inner: SyncMutex<QuickRunLaunchInner>,
    notify: Notify,
}

impl QuickRunLaunchRegistry {
    pub(crate) fn begin_launch(self: &Arc<Self>, id: &str) -> Result<QuickRunLaunchGuard, String> {
        let mut inner = self.inner.lock();
        if inner.deleting.contains_key(id) {
            return Err(
                crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => id),
            );
        }
        *inner.in_flight.entry(id.to_owned()).or_insert(0) += 1;
        Ok(QuickRunLaunchGuard {
            registry: Arc::clone(self),
            id: id.to_owned(),
        })
    }

    pub(crate) fn begin_delete(self: &Arc<Self>, id: &str) -> QuickRunDeleteGuard {
        let mut inner = self.inner.lock();
        *inner.deleting.entry(id.to_owned()).or_insert(0) += 1;
        QuickRunDeleteGuard {
            registry: Arc::clone(self),
            id: id.to_owned(),
        }
    }

    pub(crate) fn is_deleting(&self, id: &str) -> bool {
        self.inner.lock().deleting.contains_key(id)
    }

    pub(crate) fn record_unconfirmed(&self, id: &str, execute_id: &str) {
        self.inner
            .lock()
            .unconfirmed
            .entry(id.to_owned())
            .or_default()
            .insert(execute_id.to_owned());
    }

    pub(crate) fn is_unconfirmed(&self, id: &str, execute_id: &str) -> bool {
        self.inner
            .lock()
            .unconfirmed
            .get(id)
            .is_some_and(|entries| entries.contains(execute_id))
    }

    pub(crate) fn record_confirmed_stop(&self, id: &str, execute_id: &str) {
        let mut inner = self.inner.lock();
        let now = Instant::now();
        inner.confirmed_stops.retain(|_, confirmed_at| {
            now.saturating_duration_since(*confirmed_at) < CONFIRMED_STOP_TTL
        });
        if let Some(entries) = inner.unconfirmed.get_mut(id) {
            entries.remove(execute_id);
            if entries.is_empty() {
                inner.unconfirmed.remove(id);
            }
        }
        inner
            .confirmed_stops
            .insert((id.to_owned(), execute_id.to_owned()), now);
    }

    pub(crate) fn is_stop_confirmed(&self, id: &str, execute_id: &str) -> bool {
        self.is_stop_confirmed_at(id, execute_id, Instant::now())
    }

    fn is_stop_confirmed_at(&self, id: &str, execute_id: &str, now: Instant) -> bool {
        let mut inner = self.inner.lock();
        inner.confirmed_stops.retain(|_, confirmed_at| {
            now.saturating_duration_since(*confirmed_at) < CONFIRMED_STOP_TTL
        });
        inner
            .confirmed_stops
            .contains_key(&(id.to_owned(), execute_id.to_owned()))
    }

    pub(crate) fn unconfirmed_for(&self, id: &str) -> HashSet<String> {
        self.inner
            .lock()
            .unconfirmed
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn clear_all_unconfirmed(&self, id: &str) {
        self.inner.lock().unconfirmed.remove(id);
    }

    pub(crate) async fn wait_for_in_flight(&self, id: &str) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.lock().in_flight.get(id).copied().unwrap_or(0) == 0 {
                return;
            }
            notified.await;
        }
    }
}

pub(crate) struct QuickRunLaunchGuard {
    registry: Arc<QuickRunLaunchRegistry>,
    id: String,
}

impl Drop for QuickRunLaunchGuard {
    fn drop(&mut self) {
        let mut inner = self.registry.inner.lock();
        if let Some(count) = inner.in_flight.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                inner.in_flight.remove(&self.id);
            }
        }
        drop(inner);
        self.registry.notify.notify_waiters();
    }
}

pub(crate) struct QuickRunDeleteGuard {
    registry: Arc<QuickRunLaunchRegistry>,
    id: String,
}

impl Drop for QuickRunDeleteGuard {
    fn drop(&mut self) {
        let mut inner = self.registry.inner.lock();
        if let Some(count) = inner.deleting.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                inner.deleting.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_quick_run_serde_roundtrip() {
        let qr = QuickRun {
            id: "qr-123".to_string(),
            name: "Test Quick Run".to_string(),
            description: Some("Description".to_string()),
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config: json!({
                "app": {},
                "rclone": { "srcFs": "drive:source", "dstFs": "drive:dest" }
            }),
        };

        let json_str = serde_json::to_string(&qr).unwrap();
        assert!(json_str.contains("\"operationType\":\"sync\""));
        assert!(json_str.contains("\"remoteName\":\"drive:\""));

        let deserialized: QuickRun = serde_json::from_str(&json_str).unwrap();
        assert_eq!(deserialized, qr);
    }

    #[test]
    fn test_quick_run_input_serde() {
        let input_json = json!({
            "name": "New Quick Run",
            "operationType": "copy",
            "remoteName": "gdrive:",
            "config": { "app": {}, "rclone": {} }
        });

        let input: QuickRunInput = serde_json::from_value(input_json).unwrap();
        assert_eq!(input.name, "New Quick Run");
        assert_eq!(input.operation_type, OperationType::Copy);
        assert_eq!(input.remote_name, "gdrive:");
        assert!(input.id.is_none());
    }

    #[test]
    fn test_quick_run_autostart_delay_is_optional() {
        let with_config = |config: Value| QuickRun {
            id: "qr".to_string(),
            name: "Delayed".to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config,
        };

        assert_eq!(with_config(json!({})).autostart_delay_secs(), 0);
        assert_eq!(
            with_config(json!({"app": {"autoStart": true}})).autostart_delay_secs(),
            0
        );
        assert_eq!(
            with_config(json!({"app": {"autoStartDelay": 15}})).autostart_delay_secs(),
            15
        );
        assert_eq!(
            with_config(json!({"app": {"autoStartDelay": "15"}})).autostart_delay_secs(),
            0
        );
    }

    #[test]
    fn test_quick_run_autostart_and_cron_helpers() {
        let qr_disabled = QuickRun {
            id: "qr-1".to_string(),
            name: "Disabled".to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config: json!({
                "app": {
                    "autoStart": false,
                    "cronEnabled": false,
                    "watchEnabled": false
                }
            }),
        };

        assert!(!qr_disabled.is_autostart());
        assert!(!qr_disabled.is_cron_enabled());
        assert!(qr_disabled.cron_expression().is_none());
        assert!(!qr_disabled.is_watch_enabled());
        assert!(qr_disabled.is_show_on_tray()); // Default when omitted is true

        let qr_enabled = QuickRun {
            id: "qr-2".to_string(),
            name: "Enabled".to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config: json!({
                "app": {
                    "autoStart": true,
                    "cronEnabled": true,
                    "cronExpression": "0 2 * * *",
                    "watchEnabled": true,
                    "watchPaths": ["/local/path"],
                    "showOnTray": false
                }
            }),
        };

        assert!(qr_enabled.is_autostart());
        assert!(qr_enabled.is_cron_enabled());
        assert_eq!(qr_enabled.cron_expression(), Some("0 2 * * *".to_string()));
        assert!(qr_enabled.is_watch_enabled());
        assert!(!qr_enabled.is_show_on_tray()); // Explicit false
        assert_eq!(qr_enabled.watch_paths(), vec!["/local/path".to_string()]);
    }

    #[test]
    fn test_quick_run_watch_paths_fallback() {
        let qr_fallback = QuickRun {
            id: "qr-3".to_string(),
            name: "Fallback".to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config: json!({
                "app": {},
                "rclone": {
                    "srcFs": "/fallback/source/path"
                }
            }),
        };

        assert_eq!(
            qr_fallback.watch_paths(),
            vec!["/fallback/source/path".to_string()]
        );
    }

    fn with_config(config: Value) -> QuickRun {
        QuickRun {
            id: "qr".to_string(),
            name: "Run".to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config,
        }
    }

    #[test]
    fn test_quick_run_watch_settings_are_optional() {
        let none = with_config(json!({}));
        assert_eq!(none.watch_delay(), None);
        assert!(!none.watch_changed_only());

        let set = with_config(json!({"app": {"watchDelay": 7, "watchChangedOnly": true}}));
        assert_eq!(set.watch_delay(), Some(7));
        assert!(set.watch_changed_only());

        let wrong_types =
            with_config(json!({"app": {"watchDelay": "7", "watchChangedOnly": "yes"}}));
        assert_eq!(wrong_types.watch_delay(), None);
        assert!(!wrong_types.watch_changed_only());
    }

    #[test]
    fn test_quick_run_watches_the_chosen_paths_first() {
        let qr = with_config(json!({
            "app": {"watchPaths": ["/chosen", "  ", ""]},
            "rclone": {"srcFs": "/ignored"}
        }));
        assert_eq!(qr.watch_paths(), vec!["/chosen".to_string()]);
    }

    #[test]
    fn test_quick_run_watches_the_paths_the_run_reads_from() {
        // The same key wins as when the operation runs: `source` before `srcFs`.
        let both = with_config(json!({"rclone": {"srcFs": "/a", "source": ["/b", "/c"]}}));
        assert_eq!(both.watch_paths(), vec!["/b".to_string(), "/c".to_string()]);

        let bisync = with_config(json!({"rclone": {"path1": "/left", "path2": "/right"}}));
        assert_eq!(bisync.watch_paths(), vec!["/left".to_string()]);

        let blank_watch =
            with_config(json!({"app": {"watchPaths": [" "]}, "rclone": {"fs": "x:"}}));
        assert_eq!(blank_watch.watch_paths(), vec!["x:".to_string()]);

        assert!(with_config(json!({})).watch_paths().is_empty());
        assert!(
            with_config(json!({"rclone": {"srcFs": ""}}))
                .watch_paths()
                .is_empty()
        );
        assert!(
            with_config(json!({"rclone": {"source": "  "}}))
                .watch_paths()
                .is_empty()
        );
    }

    #[test]
    fn test_quick_run_dest_path_skips_blank_values() {
        let dest = |rclone: Value| with_config(json!({ "rclone": rclone })).dest_path();

        assert_eq!(dest(json!({"dstFs": "/out"})).as_deref(), Some("/out"));
        assert_eq!(dest(json!({"mountPoint": "/mnt"})).as_deref(), Some("/mnt"));
        assert_eq!(dest(json!({"dest": "  "})), None);
        assert_eq!(with_config(json!({})).dest_path(), None);
    }

    #[test]
    fn confirmed_stop_clears_unconfirmed_and_expires_after_ttl() {
        let registry = QuickRunLaunchRegistry::default();
        registry.record_unconfirmed("qr-1", "exec-1");
        assert!(registry.is_unconfirmed("qr-1", "exec-1"));

        registry.record_confirmed_stop("qr-1", "exec-1");
        assert!(!registry.is_unconfirmed("qr-1", "exec-1"));
        assert!(registry.is_stop_confirmed("qr-1", "exec-1"));

        let before_expiry = Instant::now() + CONFIRMED_STOP_TTL - std::time::Duration::from_secs(5);
        assert!(registry.is_stop_confirmed_at("qr-1", "exec-1", before_expiry));

        let after_expiry = Instant::now() + CONFIRMED_STOP_TTL + std::time::Duration::from_secs(1);
        assert!(!registry.is_stop_confirmed_at("qr-1", "exec-1", after_expiry));
    }
}
