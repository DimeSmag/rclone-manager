//! Remote settings management using rcman sub-settings
//!
//! This module handles remote-specific configuration operations using
//! rcman's sub-settings system, which stores each remote's config in
//! `config/remotes/{remoteName}.json`.

use crate::context::AppHandle;
use crate::services::settings::with_sub_settings;
use crate::utils::constants::SUB_REMOTES;
use log::{info, warn};
use serde_json::Value;

use crate::rclone::state::automations::AutomationsCache;
use crate::utils::types::events::REMOTE_SETTINGS_CHANGED;
use crate::utils::types::remotes::OperationType;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WizardProfileCreate {
    name: String,
    save_id: String,
    profile_snapshot_id: Option<String>,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
pub enum RemoteSettingsSaveResult {
    Settings(Option<String>),
    WizardProfile {
        profile_name: String,
        automation_error: Option<String>,
        recovered: bool,
    },
}

/// Replace supplied settings sections while preserving omitted sections.
fn merge_settings(existing: &Value, desired: &Value) -> Result<Value, String> {
    let desired = desired.as_object().ok_or_else(|| crate::localized_error!("backendErrors.settings.saveFailed", "error" => "Invalid settings object"))?;
    let mut merged = existing.as_object().cloned().unwrap_or_default();
    merged.extend(desired.clone());
    Ok(Value::Object(merged))
}

/// Saves remote settings. A wizard save reports the profile's current name for its save ID.
pub async fn save_remote_settings(
    app: AppHandle,
    remote_name: String,
    settings: Value,
    backend_name: Option<String>,
    report_automation_error: Option<bool>,
    backend_revision: Option<String>,
    wizard_profile: Option<WizardProfileCreate>,
) -> Result<RemoteSettingsSaveResult, String> {
    let finish_after_disconnect = wizard_profile.is_some();
    let save = persist_remote_settings(
        app,
        remote_name,
        settings,
        backend_name,
        report_automation_error,
        backend_revision,
        wizard_profile,
    );
    if finish_after_disconnect {
        crate::utils::spawn(save).await.map_err(
            |error| crate::localized_error!("backendErrors.settings.taskFailed", "error" => error),
        )?
    } else {
        save.await
    }
}

async fn persist_remote_settings(
    app: AppHandle,
    remote_name: String,
    settings: Value,
    backend_name: Option<String>,
    report_automation_error: Option<bool>,
    backend_revision: Option<String>,
    wizard_profile: Option<WizardProfileCreate>,
) -> Result<RemoteSettingsSaveResult, String> {
    let backend_manager = app.state::<crate::rclone::backend::BackendManager>();
    let _selection = backend_manager.switch_lock.lock().await;
    let backend = backend_manager
        .get_active_for_revision(backend_name.as_deref(), backend_revision.as_deref())
        .await?;
    let stored_name = remote_name.clone();
    let existing = with_sub_settings(
        &app,
        SUB_REMOTES,
        "backendErrors.settings.saveFailed",
        move |remotes| match remotes.get_value(&stored_name) {
            Ok(value) => Ok(value),
            Err(error) if error.is_not_found() => Ok(serde_json::json!({})),
            Err(error) => Err(error),
        },
    )
    .await?;
    let preview = wizard_profile.as_ref().and_then(|profile| {
        profile
            .profile_snapshot_id
            .clone()
            .map(|id| (profile.name.clone(), id))
    });
    let mut settings = if let Some(profile) = &wizard_profile {
        let invalid = || crate::rclone::commands::sync::invalid_option("wizardProfile");
        let mut merged = migrate_to_multi_profile(existing.clone());
        let profiles = merged
            .as_object_mut()
            .ok_or_else(invalid)?
            .entry("bisyncConfigs")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or_else(invalid)?;
        let conflict = || crate::localized_error!("backendErrors.automation.configChanged");
        let mut matching = profiles.iter().filter(|(_, config)| {
            config["app"]["wizardSaveId"].as_str() == Some(profile.save_id.as_str())
        });
        if let Some((name, _)) = matching.next() {
            if matching.next().is_some() {
                return Err(conflict());
            }
            return Ok(RemoteSettingsSaveResult::WizardProfile {
                profile_name: name.clone(),
                automation_error: None,
                recovered: true,
            });
        }
        if profiles.contains_key(&profile.name) {
            return Err(conflict());
        }
        let mut config = settings["bisyncConfigs"]
            .get(&profile.name)
            .cloned()
            .ok_or_else(invalid)?;
        let app_config = config
            .get_mut("app")
            .and_then(Value::as_object_mut)
            .ok_or_else(invalid)?;
        app_config.insert(
            "wizardSaveId".to_string(),
            Value::String(profile.save_id.clone()),
        );
        profiles.insert(profile.name.clone(), config);
        merged
    } else {
        merge_settings(&existing, &settings)?
    };
    settings["name"] = Value::String(remote_name.clone());
    settings = migrate_to_multi_profile(settings);
    let parsed: crate::utils::types::remotes::RemoteSettings = serde_json::from_value(settings)
        .map_err(
            |error| crate::localized_error!("backendErrors.settings.saveFailed", "error" => error),
        )?;
    if let Some((name, id)) = preview {
        // This branch runs only after reading the old settings and finding no saved profile.
        let changed = || crate::localized_error!("backendErrors.operations.bisyncTargetChanged", "wizardProfileMissing" => true);
        let config = parsed
            .get_configs(OperationType::Bisync)
            .and_then(|profiles| profiles.get(&name))
            .ok_or_else(changed)?;
        let params = crate::rclone::commands::common::parse_remote_profile_config(
            config,
            &parsed,
            &remote_name,
            OperationType::Bisync,
        )
        .map_err(|_| changed())?;
        crate::services::flow::quick_run::commands::validate_profile_preview(
            &app,
            &backend,
            &remote_name,
            &id,
            &params,
            false,
        )
        .await
        .map_err(|_| changed())?;
    }
    let resolved_settings = serde_json::to_value(&parsed).map_err(
        |error| crate::localized_error!("backendErrors.settings.saveFailed", "error" => error),
    )?;
    // Reject malformed cron before committing the desired settings to disk.
    for operation in OperationType::ALL {
        if let Some(profiles) = parsed.get_configs(*operation) {
            for profile in profiles.values() {
                crate::utils::cron::validate_enabled_cron(
                    profile.app.cron_enabled == Some(true),
                    profile.app.cron_expression.as_deref(),
                )?;
                for (name, section) in [
                    (profile.app.vfs_profile.as_deref(), "vfsConfigs"),
                    (profile.app.filter_profile.as_deref(), "filterConfigs"),
                    (profile.app.backend_profile.as_deref(), "backendConfigs"),
                ] {
                    crate::utils::json_helpers::resolve_profile_options(
                        &resolved_settings,
                        name,
                        section,
                    )?;
                }
                crate::rclone::commands::common::resolve_runtime_remote_options(
                    &profile.app,
                    &profile.rclone,
                    &resolved_settings,
                )?;
            }
        }
    }
    let stored_name = remote_name.clone();
    with_sub_settings(
        &app,
        SUB_REMOTES,
        "backendErrors.settings.saveFailed",
        move |remotes| remotes.set(&stored_name, &resolved_settings),
    )
    .await?;
    if let Some(runtime) = app.try_state::<crate::services::automation::runtime::RuntimeTasks>() {
        runtime.invalidate_remote(&remote_name);
    }
    let jobs = backend_manager.job_cache_for(&backend.name);
    if let Ok(previous) =
        serde_json::from_value::<crate::utils::types::remotes::RemoteSettings>(existing)
    {
        for operation in OperationType::ALL {
            if let (Some(profiles), Some(job_type)) =
                (previous.get_configs(*operation), operation.as_job_type())
            {
                for name in profiles.keys().filter(|name| {
                    parsed
                        .get_configs(*operation)
                        .is_none_or(|profiles| !profiles.contains_key(*name))
                }) {
                    jobs.delete_jobs_by_profile(&remote_name, name, &job_type, Some(&app))
                        .await;
                }
            }
        }
    }
    let cache = app.state::<AutomationsCache>();
    let updated = cache
        .add_or_update_automation_for_remote(&backend.name, &remote_name, &parsed)
        .await;
    if updated.is_ok() || report_automation_error == Some(true) {
        crate::services::bridge::emit(REMOTE_SETTINGS_CHANGED, remote_name);
    }
    let automations = async {
        updated?;
        crate::services::automation::runtime::refresh(&app).await?;
        crate::services::automation::engine::apply_and_sync_automations(&app).await
    }
    .await;
    let automation_error = if report_automation_error == Some(true) {
        automations.err()
    } else {
        automations?;
        None
    };
    Ok(match wizard_profile {
        Some(profile) => RemoteSettingsSaveResult::WizardProfile {
            profile_name: profile.name,
            automation_error,
            recovered: false,
        },
        None => RemoteSettingsSaveResult::Settings(automation_error),
    })
}

pub async fn delete_remote_settings(app: AppHandle, remote_name: String) -> Result<(), String> {
    let backend_manager = app.state::<crate::rclone::backend::BackendManager>();
    let _selection = backend_manager.switch_lock.lock().await;
    let backend = backend_manager.get_active_name().await;
    delete_remote_settings_on_backend(&app, remote_name, &backend).await
}

/// Caller holds BackendManager::switch_lock to keep the settings profile stable.
pub(crate) async fn delete_remote_settings_on_backend(
    app: &AppHandle,
    remote_name: String,
    backend: &str,
) -> Result<(), String> {
    let deleted_name = remote_name.clone();
    with_sub_settings(
        app,
        SUB_REMOTES,
        "backendErrors.settings.deleteFailed",
        move |remotes| match remotes.get_value(&deleted_name) {
            Ok(_) => remotes.delete(&deleted_name),
            Err(error) if error.is_not_found() => Ok(()),
            Err(error) => Err(error),
        },
    )
    .await?;
    if let Some(runtime) = app.try_state::<crate::services::automation::runtime::RuntimeTasks>() {
        runtime.invalidate_remote(&remote_name);
    }
    app.state::<AutomationsCache>()
        .remove_automations_for_remote(backend, &remote_name)
        .await?;
    crate::services::bridge::emit(REMOTE_SETTINGS_CHANGED, remote_name);
    crate::services::automation::runtime::refresh(app).await?;
    crate::services::automation::engine::apply_and_sync_automations(app).await
}

pub fn migrate_to_multi_profile(mut settings: Value) -> Value {
    if let Some(obj) = settings.as_object_mut() {
        let migration_map = [
            ("mountConfig", "mountConfigs"),
            ("syncConfig", "syncConfigs"),
            ("copyConfig", "copyConfigs"),
            ("moveConfig", "moveConfigs"),
            ("bisyncConfig", "bisyncConfigs"),
            ("serveConfig", "serveConfigs"),
            ("filterConfig", "filterConfigs"),
            ("backendConfig", "backendConfigs"),
            ("vfsConfig", "vfsConfigs"),
        ];

        for (old_key, new_key) in migration_map {
            if let Some(mut old_config) = obj.remove(old_key) {
                if obj.contains_key(new_key) {
                    warn!("Removed legacy {old_key} as {new_key} already exists");
                } else {
                    let profile_name = old_config
                        .get("name")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .unwrap_or("Default")
                        .to_string();

                    if let Some(config_obj) = old_config.as_object_mut() {
                        config_obj.remove("name");
                    }

                    let mut profiles_obj = serde_json::Map::new();
                    profiles_obj.insert(profile_name.clone(), old_config);
                    obj.insert(new_key.to_string(), Value::Object(profiles_obj));

                    info!("Migrated legacy {old_key} to {new_key} (profile: '{profile_name}')");
                }
            }
        }

        migrate_profiles_format(obj);
        rename_saved_dry_runs(obj);
    }
    settings
}

/// Profiles saved a dry run as `dryRun` or `DryRun`; it is `dry_run` now, rclone's own name.
fn rename_saved_dry_runs(obj: &mut serde_json::Map<String, Value>) {
    use crate::rclone::commands::sync::normalize_dry_run;
    for (key, configs) in obj.iter_mut().filter(|(key, _)| key.ends_with("Configs")) {
        let Some(profiles) = configs.as_object_mut() else {
            continue;
        };
        for profile in profiles.values_mut().filter_map(Value::as_object_mut) {
            match profile.get_mut("rclone").and_then(Value::as_object_mut) {
                Some(rclone) => normalize_dry_run(rclone),
                // Backend profiles keep their options at the top.
                None if key == "backendConfigs" => normalize_dry_run(profile),
                None => {}
            }
        }
    }
}

fn promote_options(
    profile: &mut serde_json::Map<String, Value>,
    keys: &[&str],
    keep_existing_config: bool,
) {
    if let Some(mut options) = profile.remove("options")
        && let Some(opts_obj) = options.as_object_mut()
    {
        for &key in keys {
            if let Some(val) = opts_obj.remove(key) {
                profile.insert(key.to_string(), val);
            }
        }
        if !opts_obj.is_empty() {
            if keep_existing_config
                && let Some(config) = profile.get_mut("_config").and_then(Value::as_object_mut)
            {
                config.extend(std::mem::take(opts_obj));
            } else {
                profile.insert("_config".into(), Value::Object(std::mem::take(opts_obj)));
            }
        }
    }
}

fn migrate_profiles_format(obj: &mut serde_json::Map<String, Value>) {
    // 1. Sync, Copy, Move
    for config_key in &["syncConfigs", "copyConfigs", "moveConfigs"] {
        if let Some(configs) = obj.get_mut(*config_key).and_then(|v| v.as_object_mut()) {
            for profile in configs.values_mut() {
                if let Some(p_obj) = profile.as_object_mut() {
                    if p_obj.contains_key("app") || p_obj.contains_key("rclone") {
                        continue;
                    }
                    if let Some(source) = p_obj.remove("source") {
                        let src_val = match source {
                            Value::Array(arr) if arr.len() == 1 => arr[0].clone(),
                            other => other,
                        };
                        p_obj.insert("srcFs".to_string(), src_val);
                    }
                    if let Some(dest) = p_obj.remove("dest") {
                        p_obj.insert("dstFs".to_string(), dest);
                    }
                    promote_options(p_obj, &["createEmptySrcDirs", "deleteEmptySrcDirs"], false);
                }
            }
        }
    }

    // 2. Bisync
    if let Some(configs) = obj.get_mut("bisyncConfigs").and_then(|v| v.as_object_mut()) {
        for profile in configs.values_mut() {
            crate::utils::json_helpers::normalize_bisync_config(profile);
            if let Some(p_obj) = profile.as_object_mut() {
                if p_obj.contains_key("app") || p_obj.contains_key("rclone") {
                    continue;
                }
                if let Some(source) = p_obj.remove("source") {
                    p_obj.insert("path1".to_string(), source);
                }
                if let Some(dest) = p_obj.remove("dest") {
                    p_obj.insert("path2".to_string(), dest);
                }
                promote_options(
                    p_obj,
                    &[
                        "dryRun",
                        "checkAccess",
                        "checkFilename",
                        "maxDelete",
                        "force",
                        "checkSync",
                        "compare",
                        "conflictLoser",
                        "conflictResolve",
                        "conflictSuffix",
                        "createEmptySrcDirs",
                        "removeEmptyDirs",
                        "downloadHash",
                        "filtersFile",
                        "ignoreListingChecksum",
                        "maxLock",
                        "noSlowHash",
                        "slowHashSyncOnly",
                        "recover",
                        "resilient",
                        "workdir",
                        "backupDir1",
                        "backupDir2",
                        "noCleanup",
                    ],
                    true,
                );
            }
        }
    }

    // 3. Mount
    if let Some(configs) = obj.get_mut("mountConfigs").and_then(|v| v.as_object_mut()) {
        for profile in configs.values_mut() {
            if let Some(p_obj) = profile.as_object_mut() {
                if p_obj.contains_key("app") || p_obj.contains_key("rclone") {
                    continue;
                }
                if let Some(source) = p_obj.remove("source") {
                    p_obj.insert("fs".to_string(), source);
                }
                if let Some(dest) = p_obj.remove("dest") {
                    p_obj.insert("mountPoint".to_string(), dest);
                }
                if let Some(t) = p_obj.remove("type") {
                    p_obj.insert("mountType".to_string(), t);
                }
                if let Some(options) = p_obj.remove("options") {
                    p_obj.insert("mountOpt".to_string(), options);
                }
            }
        }
    }

    // 4. Serve
    if let Some(configs) = obj.get_mut("serveConfigs").and_then(|v| v.as_object_mut()) {
        for profile in configs.values_mut() {
            if let Some(p_obj) = profile.as_object_mut() {
                if p_obj.contains_key("app") || p_obj.contains_key("rclone") {
                    continue;
                }
                if let Some(source) = p_obj.remove("source") {
                    p_obj.insert("fs".to_string(), source);
                }
                if let Some(t) = p_obj.remove("serveType") {
                    p_obj.insert("type".to_string(), t);
                }
                if let Some(mut options) = p_obj.remove("options")
                    && let Some(opts_obj) = options.as_object_mut()
                {
                    if let Some(fs_val) = opts_obj.remove("fs")
                        && !p_obj.contains_key("fs")
                    {
                        p_obj.insert("fs".to_string(), fs_val);
                    }
                    if let Some(type_val) = opts_obj.remove("type")
                        && !p_obj.contains_key("type")
                    {
                        p_obj.insert("type".to_string(), type_val);
                    }
                    if !opts_obj.is_empty() {
                        p_obj.insert("_config".to_string(), Value::Object(opts_obj.clone()));
                    }
                }
            }
        }
    }

    // 5. VFS, Filter, Backend, and Runtime Remote (Helper profiles)
    for configs_key in &[
        "vfsConfigs",
        "filterConfigs",
        "backendConfigs",
        "runtimeRemoteConfigs",
    ] {
        if let Some(configs) = obj.get_mut(*configs_key).and_then(|v| v.as_object_mut()) {
            for profile in configs.values_mut() {
                if let Some(p_obj) = profile.as_object_mut()
                    && let Some(options) = p_obj.remove("options")
                    && let Some(opts_obj) = options.as_object()
                {
                    for (k, v) in opts_obj {
                        p_obj.insert(k.clone(), v.clone());
                    }
                }
            }
        }
    }

    // Runtime profiles are scoped maps: { remoteName: { options } }. Preserve
    // existing scoped data; repair the flat form written by older migrations.
    let owner = obj.get("name").and_then(Value::as_str).map(str::to_string);
    if let Some(configs) = obj
        .get_mut("runtimeRemoteConfigs")
        .and_then(Value::as_object_mut)
    {
        for profile in configs.values_mut() {
            if let Some(options) = profile.as_object()
                && options.values().any(|value| !value.is_object())
                && let Some(owner) = &owner
            {
                *profile = serde_json::json!({owner: options});
            }
        }
    }

    // Partition every operation using the canonical registry.
    for operation in OperationType::ALL {
        if let Some(configs) = obj
            .get_mut(operation.config_key())
            .and_then(Value::as_object_mut)
        {
            for profile in configs.values_mut() {
                partition_profile_to_app_and_rclone(profile);
            }
        }
    }
}

fn partition_profile_to_app_and_rclone(profile: &mut Value) {
    let Some(p_obj) = profile.as_object_mut() else {
        return;
    };

    if let Some(rclone_obj) = p_obj.get_mut("rclone").and_then(|v| v.as_object_mut()) {
        rclone_obj.remove("app");
        for &key in crate::utils::types::remotes::APP_PARTITION_KEYS {
            rclone_obj.remove(key);
        }
    }

    if p_obj.contains_key("app") || p_obj.contains_key("rclone") {
        return;
    }

    let mut app_map = serde_json::Map::new();
    let mut rclone_map = serde_json::Map::new();

    for (k, v) in std::mem::take(p_obj) {
        if crate::utils::types::remotes::APP_PARTITION_KEYS.contains(&k.as_str()) {
            app_map.insert(k, v);
        } else {
            rclone_map.insert(k, v);
        }
    }

    p_obj.insert("app".to_string(), Value::Object(app_map));
    p_obj.insert("rclone".to_string(), Value::Object(rclone_map));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::settings::AppSettingsManager;
    use serde_json::json;

    #[tokio::test]
    async fn old_bisync_profiles_are_normalized_on_read_and_saved_without_resync() {
        use crate::services::automation::{engine::AutomationScheduler, watcher::WatcherManager};
        use crate::utils::types::remotes::RemoteSettings;

        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("bisync-profiles", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<crate::services::settings::schema::AppSettings>()
                .with_sub_settings(
                    rcman::SubSettingsConfig::new(SUB_REMOTES)
                        .with_profiles()
                        .with_no_cache()
                        .with_migrator(migrate_to_multi_profile),
                )
                .build()
                .unwrap();
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(crate::rclone::backend::BackendManager::new());
        app.manage(AutomationsCache::new());
        app.manage(AutomationScheduler::new());
        app.manage(WatcherManager::new());
        let settings = app.state::<AppSettingsManager>();
        let remotes = settings.sub_settings(SUB_REMOTES).unwrap();
        let path = remotes.directory().unwrap().join("drive.json");
        for (original, config) in [
            (
                json!({"name": "drive", "bisyncConfig": {
                    "name": "Daily", "source": "/a", "dest": "drive:a",
                    "options": {"resync": true, "resync_mode": " NEWER ", "Transfers": 4},
                    "_config": {"resyncMode": "older", "Transfers": 2, "Checkers": 8}
                }}),
                json!({"Transfers": 4, "Checkers": 8}),
            ),
            (
                json!({"name": "drive", "bisyncConfigs": {"Daily": {
                    "app": {}, "rclone": {"path1": "/a", "path2": "drive:a", "resync": true,
                        "_config": {"resyncMode": " NEWER ", "Checkers": 8}}
                }}}),
                json!({"Checkers": 8}),
            ),
        ] {
            remotes.set("drive", &original).unwrap();
            let mut read =
                serde_json::to_value(RemoteSettings::load(&settings, "drive").unwrap()).unwrap();
            let expected = json!({"path1": "/a", "path2": "drive:a", "resyncMode": "newer", "_config": config});
            assert_eq!(read["bisyncConfigs"]["Daily"]["rclone"], expected);

            read["bisyncConfigs"]["Daily"]["rclone"]["--resync"] = json!(false);
            read["bisyncConfigs"]["Daily"]["app"]["cronEnabled"] = json!(false);
            save_remote_settings(
                app.clone(),
                "drive".into(),
                read,
                None,
                Some(true),
                None,
                None,
            )
            .await
            .unwrap();
            let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(stored["bisyncConfigs"]["Daily"]["rclone"], expected);
            assert_eq!(
                stored["bisyncConfigs"]["Daily"]["app"]["cronEnabled"],
                false
            );
        }
    }

    #[tokio::test]
    async fn save_returns_scheduler_error_after_persisting_the_profile() {
        use crate::services::automation::{engine::AutomationScheduler, watcher::WatcherManager};

        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager = rcman::SettingsManager::builder("cron-save", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<crate::services::settings::schema::AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::new(SUB_REMOTES).with_profiles())
            .build()
            .unwrap();
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(crate::rclone::backend::BackendManager::new());
        app.manage(AutomationsCache::new());
        app.manage(AutomationScheduler::new());
        app.manage(WatcherManager::new());

        let profile = json!({
            "app": {"cronEnabled": true, "cronExpression": "0 * * * *"},
            "rclone": {"path1": "/a", "path2": "drive:a"}
        });
        let result = save_remote_settings(
            app.clone(),
            "drive".into(),
            json!({"bisyncConfigs": {"Daily": profile}}),
            Some("Local".into()),
            Some(true),
            None,
            Some(WizardProfileCreate {
                profile_snapshot_id: None,
                name: "Daily".into(),
                save_id: "wizard-save-attempt".into(),
            }),
        )
        .await
        .unwrap();
        let RemoteSettingsSaveResult::WizardProfile {
            profile_name,
            automation_error: Some(error),
            recovered: false,
        } = result
        else {
            panic!("Expected the saved profile and a scheduler error: {result:?}");
        };
        assert_eq!(profile_name, "Daily");
        assert!(
            error.contains("backendErrors.automation.schedulerNotInitialized"),
            "{error}"
        );

        let manager = app.state::<AppSettingsManager>();
        let stored = manager
            .sub_settings(SUB_REMOTES)
            .unwrap()
            .get_value("drive")
            .unwrap();
        assert_eq!(
            stored["bisyncConfigs"]["Daily"]["rclone"],
            profile["rclone"]
        );
        assert_eq!(stored["bisyncConfigs"]["Daily"]["app"]["cronEnabled"], true);
        assert_eq!(
            stored["bisyncConfigs"]["Daily"]["app"]["wizardSaveId"],
            "wizard-save-attempt"
        );

        let retry = |save_id: &str| {
            save_remote_settings(
                app.clone(),
                "drive".into(),
                json!({"bisyncConfigs": {"Daily": {"app": {}, "rclone": {"path1": "/other", "path2": "drive:a"}}}}),
                Some("Local".into()),
                Some(true),
                None,
                Some(WizardProfileCreate {
                    profile_snapshot_id: None,
                    name: "Daily".into(),
                    save_id: save_id.into(),
                }),
            )
        };
        assert_eq!(
            retry("wizard-save-attempt").await.unwrap(),
            RemoteSettingsSaveResult::WizardProfile {
                profile_name: "Daily".into(),
                automation_error: None,
                recovered: true,
            }
        );
        assert_eq!(
            retry("wizard-save-other").await.unwrap_err(),
            crate::localized_error!("backendErrors.automation.configChanged")
        );
        assert_eq!(
            manager
                .sub_settings(SUB_REMOTES)
                .unwrap()
                .get_value("drive")
                .unwrap(),
            stored
        );

        let rejected = save_remote_settings(
            app.clone(),
            "drive".into(),
            json!({"copyConfigs": {"Daily": {"app": {}, "rclone": {"srcFs": "/a", "dstFs": "drive:a"}}}}),
            Some("Local".into()),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(rejected, error);

        let remotes = manager.sub_settings(SUB_REMOTES).unwrap();
        let mut edited = stored["bisyncConfigs"]["Daily"].clone();
        edited["rclone"]["path1"] = json!("/edited");
        edited["app"]["cronExpression"] = json!("30 * * * *");
        for (name, old_name_reused) in [("Daily", false), ("Renamed", false), ("Renamed", true)] {
            let mut profiles = json!({(name): edited});
            if old_name_reused {
                profiles["Daily"] =
                    json!({"app": {}, "rclone": {"path1": "/unrelated", "path2": "drive:b"}});
            }
            save_remote_settings(
                app.clone(),
                "drive".into(),
                json!({"bisyncConfigs": profiles}),
                Some("Local".into()),
                Some(true),
                None,
                None,
            )
            .await
            .unwrap();
            let before_retry = remotes.get_value("drive").unwrap();
            assert_eq!(before_retry["bisyncConfigs"][name], edited);
            let recovered = retry("wizard-save-attempt").await.unwrap();
            assert_eq!(
                serde_json::to_value(recovered).unwrap(),
                json!({
                    "profileName": name, "automationError": null, "recovered": true
                })
            );
            assert_eq!(remotes.get_value("drive").unwrap(), before_retry);
        }

        let mut ambiguous = remotes.get_value("drive").unwrap();
        ambiguous["bisyncConfigs"]["Duplicate"] = edited;
        remotes.set("drive", &ambiguous).unwrap();
        assert_eq!(
            retry("wizard-save-attempt").await.unwrap_err(),
            crate::localized_error!("backendErrors.automation.configChanged")
        );
        assert_eq!(remotes.get_value("drive").unwrap(), ambiguous);
    }

    #[tokio::test]
    async fn invalid_cron_and_dangling_profiles_do_not_overwrite_saved_settings() {
        use crate::rclone::backend::BackendManager;
        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("settings-contract", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<crate::services::settings::schema::AppSettings>()
                .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                .build()
                .unwrap();
        let original = json!({"name": "drive", "syncConfigs": {"Default": {"app": {}, "rclone": {"srcFs": "/src", "dstFs": "drive:"}}}});
        settings
            .sub_settings("remotes")
            .unwrap()
            .set("drive", &original)
            .unwrap();
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(BackendManager::new());
        for invalid in [
            json!({"cronEnabled": true, "cronExpression": null}),
            json!({"filterProfile": "MissingCustom"}),
        ] {
            let mut update = original.clone();
            update["syncConfigs"]["Default"]["app"] = invalid;
            assert!(
                save_remote_settings(app.clone(), "drive".into(), update, None, None, None, None)
                    .await
                    .is_err()
            );
            let actual = app
                .state::<AppSettingsManager>()
                .sub_settings("remotes")
                .unwrap()
                .get_value("drive")
                .unwrap();
            assert_eq!(actual, original);
        }
    }

    #[test]
    fn saves_replace_supplied_sections_and_preserve_omitted_settings() {
        let stored = json!({
            "name": "drive",
            "serveConfigs": {"Default": {"app": {"autoStart": false, "cronExpression": null}}},
            "filterConfigs": {"Photos": {"include": ["*.jpg"]}}
        });
        let desired = json!({"serveConfigs": {"Default": {
            "app": {}, "rclone": {"fs": "drive:"}
        }}});
        let saved = merge_settings(&stored, &desired).unwrap();
        assert_eq!(saved["serveConfigs"], desired["serveConfigs"]);
        assert_eq!(saved["filterConfigs"], stored["filterConfigs"]);
        assert_eq!(saved["name"], "drive");
        assert_eq!(merge_settings(&saved, &desired).unwrap(), saved);

        let deleted = merge_settings(&saved, &json!({"serveConfigs": {}})).unwrap();
        assert_eq!(deleted["serveConfigs"], json!({}));
        assert_eq!(deleted["filterConfigs"], stored["filterConfigs"]);
        assert!(merge_settings(&saved, &Value::Null).is_err());
        assert!(merge_settings(&saved, &json!([])).is_err());
    }

    #[test]
    fn migration_partitions_every_registered_operation() {
        for operation in OperationType::ALL {
            let key = operation.config_key();
            let settings = json!({key: {"Default": {
                "autoStart": true, "cronEnabled": false, "srcFs": "drive:photos"
            }}});
            let migrated = migrate_to_multi_profile(settings);
            assert_eq!(
                migrated[key]["Default"],
                json!({
                    "app": {"autoStart": true, "cronEnabled": false},
                    "rclone": {"srcFs": "drive:photos"}
                })
            );
            assert_eq!(migrate_to_multi_profile(migrated.clone()), migrated);
        }
    }

    #[test]
    fn runtime_migration_preserves_scoped_form_and_repairs_flat_form_idempotently() {
        for profile in [
            json!({"region":"us", "env_auth":true}),
            json!({"drive":{"region":"us", "env_auth":true}}),
        ] {
            let config = json!({"name":"drive", "runtimeRemoteConfigs":{"Default": profile}});
            let migrated = migrate_to_multi_profile(config);
            assert_eq!(
                migrated["runtimeRemoteConfigs"]["Default"],
                json!({"drive":{"region":"us", "env_auth":true}})
            );
            assert_eq!(migrate_to_multi_profile(migrated.clone()), migrated);
        }
    }

    /// Production format from the released version
    fn production_config() -> Value {
        json!({
            "name": "Google Drive",
            "serveConfigs": {
                "default": {
                    "autoStart": true,
                    "backendProfile": "default",
                    "cronEnabled": false,
                    "cronExpression": null,
                    "filterProfile": "default",
                    "options": {
                        "fs": "Google Drive:",
                        "type": "dlna"
                    },
                    "runtimeRemoteProfile": "default",
                    "source": "Google Drive:",
                    "vfsProfile": "default"
                }
            },
            "syncConfigs": {
                "default": {
                    "autoStart": false,
                    "backendProfile": "default",
                    "cronEnabled": true,
                    "cronExpression": "0 18 * * *",
                    "dest": "/home/test/Documents",
                    "filterProfile": "default",
                    "options": {
                        "CheckSum": true,
                        "Checkers": 11,
                        "Transfers": 8,
                        "createEmptySrcDirs": true
                    },
                    "runtimeRemoteProfile": "default",
                    "source": ["Google Drive:"],
                    "vfsProfile": "default"
                }
            },
            "mountConfigs": {
                "default": {
                    "autoStart": false,
                    "backendProfile": "default",
                    "dest": "/home/test/Documents/34467",
                    "filterProfile": "default",
                    "options": {
                        "AttrTimeout": 100044000000_i64,
                    },
                    "runtimeRemoteProfile": "default",
                    "source": "Google Drive:",
                    "type": "mount2",
                    "vfsProfile": "default"
                }
            },
            "vfsConfigs": {
                "default": {
                    "options": {
                        "CacheMode": "full",
                        "NoChecksum": true,
                    }
                }
            },
            "runtimeRemoteConfigs": {
                "default": {
                    "options": {
                        "Google Drive": {
                            "scope": "drive.readonly"
                        }
                    }
                }
            }
        })
    }

    #[test]
    fn test_migrate_from_production_format() {
        let result = migrate_to_multi_profile(production_config());
        let obj = result.as_object().unwrap();

        // Serve: fs extracted from options, type extracted from options, no duplication in _config
        let serve = &obj["serveConfigs"]["default"];
        let rclone = &serve["rclone"];
        assert_eq!(rclone["fs"], "Google Drive:");
        assert_eq!(rclone["type"], "dlna");
        // _config should NOT exist (fs and type were the only options)
        assert!(
            rclone.get("_config").is_none(),
            "serve _config should be empty/absent, got: {:?}",
            rclone.get("_config")
        );

        let app = &serve["app"];
        assert_eq!(app["autoStart"], true);
        assert_eq!(app["backendProfile"], "default");

        // Sync: source -> srcFs, dest -> dstFs, createEmptySrcDirs flattened
        let sync = &obj["syncConfigs"]["default"];
        let rclone = &sync["rclone"];
        assert_eq!(rclone["srcFs"], "Google Drive:");
        assert_eq!(rclone["dstFs"], "/home/test/Documents");
        assert_eq!(rclone["createEmptySrcDirs"], true);
        // Remaining options go to _config
        assert!(rclone["_config"]["CheckSum"].as_bool().unwrap());

        let app = &sync["app"];
        assert_eq!(app["cronEnabled"], true);
        assert_eq!(app["cronExpression"], "0 18 * * *");

        // Mount: source -> fs, dest -> mountPoint, type -> mountType, options -> mountOpt
        let mount = &obj["mountConfigs"]["default"];
        let rclone = &mount["rclone"];
        assert_eq!(rclone["fs"], "Google Drive:");
        assert_eq!(rclone["mountPoint"], "/home/test/Documents/34467");
        assert_eq!(rclone["mountType"], "mount2");
        assert!(rclone["mountOpt"].is_object());

        // VFS: options flattened
        let vfs = &obj["vfsConfigs"]["default"];
        assert_eq!(vfs["CacheMode"], "full");
        assert!(vfs.get("options").is_none());

        // RuntimeRemote: options flattened and double nesting flattened
        let rt = &obj["runtimeRemoteConfigs"]["default"];
        assert_eq!(rt["Google Drive"]["scope"], "drive.readonly");
        assert!(rt.get("options").is_none());
        assert!(rt.get("Google Drive").is_some());
    }

    #[test]
    fn test_migration_is_idempotent() {
        let first = migrate_to_multi_profile(production_config());
        let second = migrate_to_multi_profile(first.clone());
        assert_eq!(first, second, "Migration should be idempotent");
    }

    #[test]
    fn test_migrate_bisync_copy_move_configs() {
        let input = json!({
            "name": "Extended Remotes",
            "bisyncConfigs": {
                "default": {
                    "autoStart": false,
                    "source": "remote:path1",
                    "dest": "remote:path2",
                    "options": {
                        "dryRun": true,
                        "resync": true,
                        "checkAccess": false,
                        "maxDelete": 50,
                        "customFlag": "hello"
                    }
                }
            },
            "copyConfigs": {
                "default": {
                    "autoStart": true,
                    "source": ["remote:src"],
                    "dest": "remote:dst",
                    "options": {
                        "createEmptySrcDirs": true,
                        "customCopyFlag": 123
                    }
                }
            },
            "moveConfigs": {
                "default": {
                    "autoStart": false,
                    "source": "remote:src",
                    "dest": "remote:dst",
                    "options": {
                        "deleteEmptySrcDirs": true
                    }
                }
            }
        });

        let result = migrate_to_multi_profile(input);
        let obj = result.as_object().unwrap();

        // 1. Bisync
        let bisync = &obj["bisyncConfigs"]["default"];
        let rclone = &bisync["rclone"];
        assert_eq!(rclone["path1"], "remote:path1");
        assert_eq!(rclone["path2"], "remote:path2");
        assert_eq!(rclone["dry_run"], true);
        assert!(rclone.get("dryRun").is_none());
        assert!(rclone.get("resync").is_none());
        assert_eq!(rclone["maxDelete"], 50);
        assert_eq!(rclone["_config"]["customFlag"], "hello");
        // dryRun, resync, checkAccess, maxDelete should NOT be in _config
        assert!(rclone["_config"].get("dryRun").is_none());

        let app = &bisync["app"];
        assert_eq!(app["autoStart"], false);

        // 2. Copy
        let copy = &obj["copyConfigs"]["default"];
        let rclone_copy = &copy["rclone"];
        assert_eq!(rclone_copy["srcFs"], "remote:src");
        assert_eq!(rclone_copy["dstFs"], "remote:dst");
        assert_eq!(rclone_copy["createEmptySrcDirs"], true);
        assert_eq!(rclone_copy["_config"]["customCopyFlag"], 123);

        let app_copy = &copy["app"];
        assert_eq!(app_copy["autoStart"], true);

        // 3. Move
        let move_config = &obj["moveConfigs"]["default"];
        let rclone_move = &move_config["rclone"];
        assert_eq!(rclone_move["srcFs"], "remote:src");
        assert_eq!(rclone_move["dstFs"], "remote:dst");
        assert_eq!(rclone_move["deleteEmptySrcDirs"], true);
    }

    #[test]
    fn test_migrate_edge_cases() {
        let input = json!({
            "name": "Edge Cases",
            "syncConfigs": {
                "empty": {},
                "only_app": {
                    "autoStart": true,
                    "cronEnabled": true
                },
                "unknown_keys": {
                    "someCustomFlag": "val",
                    "options": {
                        "nestedFlag": 456
                    }
                }
            }
        });

        let result = migrate_to_multi_profile(input);
        let obj = result.as_object().unwrap();

        // 1. Empty profile
        let empty = &obj["syncConfigs"]["empty"];
        assert!(empty["app"].as_object().unwrap().is_empty());
        assert!(empty["rclone"].as_object().unwrap().is_empty());

        // 2. Profile with only app keys (autoStart, cronEnabled)
        let only_app = &obj["syncConfigs"]["only_app"];
        let app = &only_app["app"];
        assert_eq!(app["autoStart"], true);
        assert_eq!(app["cronEnabled"], true);
        // rclone should exist but be empty
        let rclone = &only_app["rclone"];
        assert!(rclone.as_object().unwrap().is_empty());

        // 3. Unknown keys
        let unknown = &obj["syncConfigs"]["unknown_keys"];
        let rclone_unknown = &unknown["rclone"];
        assert_eq!(rclone_unknown["someCustomFlag"], "val");
        assert_eq!(rclone_unknown["_config"]["nestedFlag"], 456);
    }

    #[test]
    fn test_migrate_remote_sub_settings_double_nested() {
        let legacy = json!({
            "runtimeRemoteConfigs": {
                "Default": {
                    "One Drive": {
                        "token": "secret_token",
                        "client_credentials": true
                    }
                }
            }
        });

        let migrated = migrate_to_multi_profile(legacy);
        let default_profile = &migrated["runtimeRemoteConfigs"]["Default"];

        assert_eq!(default_profile["One Drive"]["token"], "secret_token");
        assert_eq!(default_profile["One Drive"]["client_credentials"], true);
        assert!(default_profile.get("One Drive").is_some());
    }

    #[test]
    fn test_migrate_remote_sub_settings_already_flat() {
        let flat = json!({
            "runtimeRemoteConfigs": {
                "Default": {
                    "token": "secret_token",
                    "client_credentials": true
                }
            }
        });

        let migrated = migrate_to_multi_profile(flat.clone());
        assert_eq!(migrated, flat);
    }

    #[test]
    fn test_partition_cleans_nested_app_in_rclone() {
        let mut profile = json!({
            "app": {
                "autoStart": true
            },
            "rclone": {
                "app": {
                    "autoStart": false
                },
                "autoStart": false,
                "fs": "OneDrive:Documents",
                "mountPoint": "/home/test/OneDrive"
            }
        });
        partition_profile_to_app_and_rclone(&mut profile);
        let rclone = &profile["rclone"];
        assert!(rclone.get("app").is_none());
        assert!(rclone.get("autoStart").is_none());
        assert_eq!(rclone["fs"], "OneDrive:Documents");
        assert_eq!(rclone["mountPoint"], "/home/test/OneDrive");
    }
}
