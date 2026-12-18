//! Tauri commands for the Flow workspace Quick Run feature.
use crate::context::AppHandle;
use crate::rclone::backend::BackendManager;
use crate::rclone::backend::routing_transport::RoutingTransport;
use log::{info, warn};
use serde::Serialize;
use serde_json::json;
use std::{collections::HashMap, time::Duration};

use crate::{
    rclone::commands::{
        common::parse_common_config,
        job::{
            JobMetadata, stop_job_on_backend, stop_matching_rclone_jobs, stop_rclone_job_group,
            wait_for_job_to_finish,
        },
        job_chain::ChainMode,
        mount::{MountParams, mount_remote},
        serve::{ServeParams, start_serve},
        sync::{invalid_option, lookup_dry_run, submit_transfer_batch, validate_bisync_target},
    },
    services::{
        flow::quick_run::types::{ActiveQuickRunPreview, QuickRun, QuickRunInput, QuickRunPreview},
        settings::AppSettingsManager,
    },
    utils::{
        constants::SUB_QUICK_RUNS,
        types::{
            jobs::{JobStatus, JobType},
            origin::Origin,
            remotes::{BisyncResyncOptions, OperationExecutionResult, OperationType},
            starter::{self, Starter, WorkflowRun},
        },
    },
};

const PREVIEW_ID_PREFIX: &str = "preview-";

/// Get all quick runs.
pub async fn list_quick_runs(app: AppHandle) -> Result<Vec<QuickRun>, String> {
    let manager = app.state::<AppSettingsManager>();
    get_all_quick_runs(&manager)
}

/// The persisted record and any error from bringing its automations up to date.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QuickRunSaveResult {
    #[serde(flatten)]
    pub quick_run: QuickRun,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub automation_error: Option<String>,
}

/// Create a new quick run record on the expected backend, if supplied.
pub async fn create_quick_run(
    app: AppHandle,
    quick_run: QuickRunInput,
    backend_name: Option<String>,
    report_automation_error: Option<bool>,
    preview: Option<QuickRunPreview>,
    backend_revision: Option<String>,
    wizard_save_id: Option<String>,
) -> Result<QuickRunSaveResult, String> {
    info!("Creating quick run: {}", quick_run.name);
    let mut record = new_record(quick_run);
    let wizard_save = wizard_save_id.is_some();
    if let Some(id) = wizard_save_id {
        if preview.is_some()
            || record.operation_type != OperationType::Bisync
            || !id.starts_with("wizard-save-")
            || id.len() > 64
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(invalid_option("wizardSaveId"));
        }
        record.id = id;
    }
    if let Some(preview) = preview {
        let backend_manager = app.state::<BackendManager>();
        let backend = backend_manager
            .get_active_for_revision(Some(&preview.backend_name), backend_revision.as_deref())
            .await?;
        let previews = backend_manager.preview_runs_for(&preview.backend_name);
        let mut previews = previews.lock().await;
        if previews.active.contains_key(&preview.execute_id)
            || previews.recovered.contains_key(&preview.execute_id)
        {
            return Err(invalid_option("preview"));
        }
        record.id.insert_str(0, PREVIEW_ID_PREFIX);
        previews.active.insert(
            preview.execute_id,
            ActiveQuickRunPreview {
                record: record.clone(),
                backend,
                start_submitted: false,
            },
        );
        return Ok(QuickRunSaveResult {
            quick_run: record,
            automation_error: None,
        });
    }

    let save = async move {
        let backend_manager = app.state::<BackendManager>();
        let _selection = backend_manager.switch_lock.lock().await;
        backend_manager
            .get_active_for_revision(backend_name.as_deref(), backend_revision.as_deref())
            .await?;
        let manager = app.state::<AppSettingsManager>();
        if wizard_save && let Some(saved) = get_quick_run(&manager, &record.id)? {
            if saved.operation_type != record.operation_type
                || saved.remote_name != record.remote_name
            {
                return Err(crate::localized_error!(
                    "backendErrors.automation.configChanged"
                ));
            }
            return Ok(QuickRunSaveResult {
                quick_run: saved,
                automation_error: None,
            });
        }
        save_quick_run(&manager, &record)?;
        let automation = quick_run_changed(&app, &record.id).await;
        let automation_error = if report_automation_error == Some(true) {
            automation.err()
        } else {
            automation?;
            None
        };
        Ok(QuickRunSaveResult {
            quick_run: record,
            automation_error,
        })
    };
    if wizard_save {
        crate::utils::spawn(save).await.map_err(
            |error| crate::localized_error!("backendErrors.settings.taskFailed", "error" => error),
        )?
    } else {
        save.await
    }
}

/// A new record always gets a fresh id: an id sent with a create must not overwrite an
/// existing quick run (that is what `update_quick_run` is for).
fn new_record(input: QuickRunInput) -> QuickRun {
    QuickRun {
        id: uuid::Uuid::new_v4().to_string(),
        name: input.name,
        description: input.description,
        operation_type: input.operation_type,
        remote_name: input.remote_name,
        config: input.config,
    }
    .with_current_options()
}

/// Drops the cached snapshot of a quick run and re-reads the automations after it changed.
async fn quick_run_changed(app: &AppHandle, id: &str) -> Result<(), String> {
    if let Some(runtime) = app.try_state::<crate::services::automation::runtime::RuntimeTasks>() {
        runtime.invalidate_quick_run(id);
    }
    crate::services::automation::commands::sync_flow_automations(app).await
}

/// Update an existing quick run record.
pub async fn update_quick_run(
    app: AppHandle,
    quick_run: QuickRunInput,
) -> Result<QuickRun, String> {
    let backend_manager = app.state::<BackendManager>();
    let _selection = backend_manager.switch_lock.lock().await;
    let manager = app.state::<AppSettingsManager>();
    let id = quick_run
        .id
        .as_deref()
        .ok_or_else(|| "Missing quick run ID for update".to_string())?;

    info!("Updating quick run: {id}");

    let mut existing = get_quick_run(&manager, id)?.ok_or_else(
        || crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => id),
    )?;

    existing.name = quick_run.name;
    existing.description = quick_run.description;
    existing.operation_type = quick_run.operation_type;
    existing.remote_name = quick_run.remote_name;
    existing.config = quick_run.config;
    let existing = existing.with_current_options();

    save_quick_run(&manager, &existing)?;
    quick_run_changed(&app, &existing.id).await?;
    Ok(existing)
}

/// Delete a quick run record by ID.
pub async fn delete_quick_run(
    app: AppHandle,
    quick_run_id: String,
    backend_name: Option<String>,
    preview: Option<QuickRunPreview>,
    backend_revision: Option<String>,
) -> Result<Option<String>, String> {
    info!("Deleting quick run: {quick_run_id}");
    let backend_manager = app.state::<BackendManager>();
    let manager = app.state::<AppSettingsManager>();
    if let Some(preview) = preview {
        let previews = backend_manager.preview_runs_for(&preview.backend_name);
        let mut previews = previews.lock().await;
        if previews.active.contains_key(&preview.execute_id) {
            require_preview(&previews.active, &quick_run_id, &preview.execute_id)?;
            previews.active.remove(&preview.execute_id);
        }
        return Ok(None);
    }
    let _selection = backend_manager.switch_lock.lock().await;
    backend_manager
        .get_active_for_revision(backend_name.as_deref(), backend_revision.as_deref())
        .await?;
    delete_quick_run_by_id(&manager, &quick_run_id)?;
    let automation = quick_run_changed(&app, &quick_run_id).await;
    if backend_name.is_some() {
        Ok(automation.err())
    } else {
        automation.map(|()| None)
    }
}

/// Start execution of a quick run.
pub async fn start_quick_run(
    app: AppHandle,
    quick_run_id: String,
    resync: Option<BisyncResyncOptions>,
    preview: Option<QuickRunPreview>,
    execute_id: Option<String>,
) -> Result<OperationExecutionResult, String> {
    if let Some(preview) = preview {
        if execute_id.is_some()
            || resync
                .as_ref()
                .is_some_and(|request| request.backend_name != preview.backend_name)
        {
            return Err(invalid_option("resync"));
        }
        // Keep an in-flight start ordered with recovery even if the invoke caller disconnects.
        return crate::utils::spawn(async move {
            let manager = app.state::<BackendManager>();
            let previews = manager.preview_runs_for(&preview.backend_name);
            let mut previews = previews.lock().await;
            let active = previews
                .active
                .get_mut(&preview.execute_id)
                .filter(|run| run.record.id == quick_run_id)
                .ok_or_else(|| {
                    crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => quick_run_id)
                })?;
            if active.start_submitted {
                return Err(crate::localized_error!("backendErrors.job.startUnconfirmed"));
            }
            manager
                .get_active_for_revision(
                    Some(&preview.backend_name),
                    Some(&active.backend.connection_revision),
                )
                .await?;
            active.start_submitted = true;
            let result = start_quick_run_snapshot(
                app,
                active.backend.clone(),
                active.record.clone(),
                None,
                Some(preview.execute_id),
                resync,
                true,
            )
            .await;
            if let Err(error) = &result {
                active.start_submitted = error == &crate::localized_error!("backendErrors.job.startUnconfirmed");
            }
            result
        })
        .await
        .map_err(|_| crate::localized_error!("backendErrors.job.startUnconfirmed"))?;
    }
    let manager = app.state::<BackendManager>();
    if let Some(resync) = resync {
        let (backend, qr) = {
            let _selection = manager.switch_lock.lock().await;
            let backend = manager
                .get_active_checked(Some(&resync.backend_name))
                .await?;
            let qr = crate::services::automation::runtime::quick_run(&app, &quick_run_id)?;
            (backend, qr)
        };
        return start_quick_run_snapshot(app, backend, qr, None, execute_id, Some(resync), false)
            .await;
    }
    if execute_id.is_some() {
        return Err(invalid_option("executeId"));
    }
    let backend = manager.get_active().await;
    start_quick_run_on_backend(app, backend, quick_run_id, None).await
}

pub(crate) async fn start_quick_run_on_backend(
    app: AppHandle,
    backend: crate::rclone::backend::types::Backend,
    quick_run_id: String,
    execute_id: Option<String>,
) -> Result<OperationExecutionResult, String> {
    let qr = crate::services::automation::runtime::quick_run(&app, &quick_run_id)?;
    start_quick_run_snapshot(app, backend, qr, None, execute_id, None, false).await
}

pub(crate) async fn start_quick_run_snapshot(
    app: AppHandle,
    backend: crate::rclone::backend::types::Backend,
    qr: QuickRun,
    workflow_run: Option<WorkflowRun>,
    execute_id: Option<String>,
    resync: Option<BisyncResyncOptions>,
    preview: bool,
) -> Result<OperationExecutionResult, String> {
    if resync.is_some() && (qr.operation_type != OperationType::Bisync || workflow_run.is_some()) {
        return Err(invalid_option("resync"));
    }
    if preview
        && matches!(
            qr.operation_type,
            OperationType::Mount | OperationType::Serve
        )
    {
        return Err(invalid_option("preview"));
    }
    info!("Starting quick run: {}", qr.id);
    let starter = Starter::quick_run(qr.id.clone(), qr.name.clone(), workflow_run);
    let origin = Origin::of_work(None, Some(&starter));
    let execute_id = execute_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let start_time = chrono::Utc::now();
    // The parsers read the owning remote's name from here; a quick run has no other settings.
    let owner_settings = json!({"name": qr.remote_name.trim_end_matches(':')});
    // What every kind of run reports; each branch adds the handle of what it started.
    let started = OperationExecutionResult {
        execute_id: execute_id.clone(),
        origin,
        operation_type: qr.operation_type,
        remote_name: qr.remote_name.clone(),
        starter: Some(starter.clone()),
        success: true,
        status: JobStatus::Running,
        error: None,
        start_time,
        job_id: None,
        serve_id: None,
        serve_addr: None,
        mount_point: None,
    };

    if qr.operation_type == OperationType::Mount {
        let mut mount_params =
            MountParams::from_config(qr.remote_name.clone(), &qr.config, &owner_settings)?;
        mount_params.backend = Some(backend.clone());
        mount_params.starter = Some(starter.clone());
        mount_params.execute_id = Some(execute_id.clone());

        let mount_point = mount_remote(app.clone(), mount_params).await?;

        return Ok(OperationExecutionResult {
            mount_point: Some(mount_point),
            ..started
        });
    }

    if qr.operation_type == OperationType::Serve {
        let mut serve_params =
            ServeParams::from_config(qr.remote_name.clone(), &qr.config, &owner_settings)?;
        serve_params.backend = Some(backend.clone());
        serve_params.starter = Some(starter.clone());
        serve_params.execute_id = Some(execute_id.clone());

        let serve_res = start_serve(app.clone(), serve_params).await?;

        return Ok(OperationExecutionResult {
            serve_id: Some(serve_res.id),
            serve_addr: Some(serve_res.addr),
            ..started
        });
    }

    let common = parse_common_config(&qr.config, &owner_settings)?;

    let dry_run = lookup_dry_run(
        &common.rclone_config,
        common.backend_options.as_ref(),
        qr.operation_type,
    );
    if preview && !dry_run {
        return Err(invalid_option("dryRun"));
    }
    if let Some(request) = &resync {
        validate_bisync_target(request, &backend, &common, dry_run)?;
    }

    let target_pairs: Vec<(String, String)> = common
        .source
        .iter()
        .map(|s| (s.clone(), common.dest.clone()))
        .collect();

    // A workflow follows the last job; the UI and automations must not wait for the chain.
    let chain = if starter.workflow_run().is_some() {
        ChainMode::Foreground
    } else {
        ChainMode::Background
    };
    let mut metadata = JobMetadata::new(
        qr.remote_name.clone(),
        qr.operation_type.as_job_type().unwrap_or(JobType::Sync),
        common.source.clone(),
        common.dest.clone(),
    )
    .with_starter(Some(starter.clone()))
    .with_dry_run(dry_run)
    .with_execute_id(Some(execute_id.clone()));
    metadata.resync = resync;

    let job_id = submit_transfer_batch(
        app.clone(),
        backend,
        qr.operation_type,
        target_pairs,
        &common,
        chain,
        metadata,
    )
    .await?;

    Ok(OperationExecutionResult {
        job_id: Some(job_id),
        ..started
    })
}

/// Stop execution of a running quick run.
pub async fn stop_quick_run(
    app: AppHandle,
    quick_run_id: String,
    job_id: Option<u64>,
    backend_name: Option<String>,
    execute_id: Option<String>,
    wait_for_completion: Option<bool>,
) -> Result<(), String> {
    let manager = app.state::<BackendManager>();
    let lost = || crate::localized_error!("backendErrors.job.lost");
    if (execute_id.is_some() || wait_for_completion == Some(true))
        && (backend_name.is_none() || job_id.is_none())
    {
        return Err(lost());
    }
    if let Some(jobid) = job_id {
        let backend = if let Some(name) = backend_name {
            manager.get(&name).await.ok_or_else(lost)?
        } else {
            let mut owner = None;
            for info in manager.list_all().await {
                let matches_job = manager
                    .job_cache_for(&info.name)
                    .get_job(jobid)
                    .await
                    .is_some_and(|job| {
                        job.status == JobStatus::Running
                            && starter::quick_run_id(job.starter.as_ref())
                                == Some(quick_run_id.as_str())
                    });
                if !matches_job {
                    continue;
                }
                let Some(backend) = manager.get(&info.name).await else {
                    continue;
                };
                if owner.replace(backend).is_some() {
                    return Err(lost());
                }
            }
            let Some(backend) = owner else {
                return Ok(());
            };
            backend
        };
        let completion = if wait_for_completion == Some(true) {
            let execution = execute_id.as_deref().ok_or_else(lost)?;
            if quick_run_id.starts_with(PREVIEW_ID_PREFIX) {
                let previews = manager.preview_runs_for(&backend.name);
                let previews = previews.lock().await;
                let active = require_preview(&previews.active, &quick_run_id, execution)
                    .map_err(|_| lost())?;
                if active.backend.connection_revision != backend.connection_revision {
                    drop(previews);
                    return recover_quick_run_preview(
                        app,
                        quick_run_id,
                        QuickRunPreview {
                            backend_name: backend.name,
                            execute_id: execution.to_owned(),
                        },
                    )
                    .await
                    .map(|_| ());
                }
            }
            Some(execution)
        } else {
            None
        };
        let jobs = manager.job_cache_for(&backend.name);
        let job = jobs
            .get_job(jobid)
            .await
            .filter(|job| {
                starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str())
                    && execute_id
                        .as_deref()
                        .is_none_or(|id| job.execute_id.as_deref() == Some(id))
            })
            .ok_or_else(lost)?;
        if let Some(execution) = completion {
            let transport = RoutingTransport::for_backend(app, backend);
            // The daemon can reuse a job ID after a restart. The execution group is unique.
            stop_rclone_job_group(transport.as_ref(), &job.group)
                .await
                .map_err(|_| lost())?;
            if job.status == JobStatus::Running {
                let _ = jobs.stop_job(jobid, Some(execution)).await;
            }
            return wait_for_job_to_finish(
                transport.as_ref(),
                jobid,
                &job.group,
                Duration::from_secs(30),
            )
            .await;
        }
        if job.status == JobStatus::Running {
            stop_job_on_backend(app.clone(), backend.clone(), jobid).await?;
        }
        if job.dry_run {
            let transport = RoutingTransport::for_backend(app, backend);
            wait_for_job_to_finish(
                transport.as_ref(),
                jobid,
                &job.group,
                Duration::from_secs(30),
            )
            .await?;
        }
        return Ok(());
    }
    let mut stopped_any = false;
    // The preset can be edited or deleted after starting. Its live resources,
    // rather than today's definition or UI selection, identify what to stop.
    let names = match backend_name {
        Some(name) => vec![name],
        None => manager
            .list_all()
            .await
            .into_iter()
            .map(|info| info.name)
            .collect(),
    };
    for name in names {
        let Some(backend) = manager.get(&name).await else {
            continue;
        };
        let cache = manager.remote_cache_for(&backend.name);
        for mount in cache.get_mounted_remotes().await {
            if starter::quick_run_id(mount.starter.as_ref()) == Some(quick_run_id.as_str()) {
                crate::rclone::commands::mount::unmount_remote_on_backend(
                    app.clone(),
                    backend.clone(),
                    mount.mount_point,
                    mount.fs,
                )
                .await?;
                stopped_any = true;
            }
        }
        for serve in cache.get_serves().await {
            if starter::quick_run_id(serve.starter.as_ref()) == Some(quick_run_id.as_str()) {
                let remote = serve
                    .params
                    .get("fs")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                crate::rclone::commands::serve::stop_serve_on_backend(
                    app.clone(),
                    backend.clone(),
                    serve.id,
                    remote,
                )
                .await?;
                stopped_any = true;
            }
        }
        for job in manager.job_cache_for(&backend.name).get_active_jobs().await {
            if starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str()) {
                stop_job_on_backend(app.clone(), backend.clone(), job.jobid).await?;
                stopped_any = true;
            }
        }
    }
    if !stopped_any {
        warn!("No running resources found for quick run '{quick_run_id}'");
    }
    Ok(())
}

/// Resolves a lost preview start response against the owning rclone. Under the start lock,
/// replaces the temporary run with a confirmation so a retry can identify a completed recovery.
pub async fn recover_quick_run_preview(
    app: AppHandle,
    quick_run_id: String,
    preview: QuickRunPreview,
) -> Result<Option<String>, String> {
    let manager = app.state::<BackendManager>();
    let previews = manager.preview_runs_for(&preview.backend_name);
    let mut previews = previews.lock().await;
    let lost = || crate::localized_error!("backendErrors.job.lost");
    if let Some(recovered) = previews.recovered.get(&preview.execute_id) {
        return if recovered == &quick_run_id {
            Ok(None)
        } else {
            Err(lost())
        };
    }
    let backend = if previews.active.contains_key(&preview.execute_id) {
        let active = require_preview(&previews.active, &quick_run_id, &preview.execute_id)?;
        active.start_submitted.then(|| active.backend.clone())
    } else {
        if !quick_run_id.starts_with(PREVIEW_ID_PREFIX)
            || previews
                .active
                .values()
                .any(|run| run.record.id == quick_run_id)
            || previews.recovered.values().any(|id| id == &quick_run_id)
        {
            return Err(lost());
        }
        Some(manager.get(&preview.backend_name).await.ok_or_else(lost)?)
    };
    if let Some(backend) = backend {
        let transport = RoutingTransport::for_backend(app, backend);
        let matched = stop_matching_rclone_jobs(transport.as_ref(), |job| {
            job.execute_id.as_deref() == Some(preview.execute_id.as_str())
                && starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str())
        })
        .await?;
        if !matched {
            return Err(lost());
        }
    }
    previews.active.remove(&preview.execute_id);
    previews.recovered.insert(preview.execute_id, quick_run_id);
    Ok(None)
}

fn require_preview<'a>(
    previews: &'a HashMap<String, ActiveQuickRunPreview>,
    id: &str,
    execute_id: &str,
) -> Result<&'a ActiveQuickRunPreview, String> {
    previews
        .get(execute_id)
        .filter(|run| run.record.id == id)
        .ok_or_else(
            || crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => id),
        )
}

// ── Persistence Helpers ──────────────────────────────────────────────────

pub fn get_all_quick_runs(manager: &AppSettingsManager) -> Result<Vec<QuickRun>, String> {
    let sub = manager
        .sub_settings(SUB_QUICK_RUNS)
        .map_err(|e| e.to_string())?;

    let values = sub.get_all_values().map_err(|error| error.to_string())?;
    let mut list: Vec<QuickRun> = crate::utils::json_helpers::decode_valid(values, "quick run");
    list = list
        .into_iter()
        .map(QuickRun::with_current_options)
        .collect();

    list.sort_by_cached_key(|a| a.name.to_lowercase());
    Ok(list)
}

pub(crate) fn get_quick_run(
    manager: &AppSettingsManager,
    id: &str,
) -> Result<Option<QuickRun>, String> {
    let sub = manager
        .sub_settings(SUB_QUICK_RUNS)
        .map_err(|e| e.to_string())?;

    match sub.get::<QuickRun>(id) {
        Ok(qr) => Ok(Some(qr.with_current_options())),
        Err(rcman::Error::SubSettingsEntryNotFound(_)) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn save_quick_run(manager: &AppSettingsManager, qr: &QuickRun) -> Result<(), String> {
    crate::utils::cron::validate_enabled_cron(
        qr.is_cron_enabled(),
        qr.cron_expression().as_deref(),
    )?;
    let sub = manager
        .sub_settings(SUB_QUICK_RUNS)
        .map_err(|e| e.to_string())?;

    sub.set(&qr.id, qr)
        .map_err(|e| format!("Failed to save quick run: {e}"))
}

fn delete_quick_run_by_id(manager: &AppSettingsManager, id: &str) -> Result<(), String> {
    let sub = manager
        .sub_settings(SUB_QUICK_RUNS)
        .map_err(|e| e.to_string())?;

    sub.delete(id)
        .map_err(|e| format!("Failed to delete quick run: {e}"))
}

/// Delete all quick runs associated with a remote.
pub fn delete_quick_runs_for_remote(
    manager: &AppSettingsManager,
    remote_name: &str,
) -> Result<Vec<String>, String> {
    let sub = manager
        .sub_settings(SUB_QUICK_RUNS)
        .map_err(|e| e.to_string())?;

    let values = sub.get_all_values().map_err(|error| error.to_string())?;
    let mut deleted_ids = Vec::new();
    let clean_remote_name = remote_name.trim_end_matches(':');

    for (id, val) in values {
        let Ok(qr) = serde_json::from_value::<QuickRun>(val) else {
            continue;
        };
        if qr.remote_name.trim_end_matches(':') != clean_remote_name {
            continue;
        }
        // The caller must still refresh what did get deleted, so a failure is logged, not returned.
        match sub.delete(&id) {
            Ok(()) => deleted_ids.push(id),
            Err(error) => {
                warn!("Could not delete quick run '{id}' of remote '{remote_name}': {error}")
            }
        }
    }

    Ok(deleted_ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rclone::backend::{BackendManager, CopySources, types::Backend};
    use crate::services::settings::schema::AppSettings;
    use crate::utils::types::remotes::OperationType;
    use crate::utils::types::state::RcloneState;
    use serde_json::json;
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn stopping_a_missing_preset_does_not_cancel_an_unrelated_job_with_the_same_id() {
        let app = AppHandle::default();
        app.manage(BackendManager::new());
        let manager = app.state::<BackendManager>();
        let jobs = manager.job_cache().await;
        let metadata = JobMetadata::new("drive", JobType::Copy, vec!["src".into()], "dst")
            .with_starter(Some(Starter::quick_run("another-preset", "Another", None)));
        jobs.create_job(7, metadata, "Local".into(), None).await;

        // There is no settings manager: a deleted preset's definition must not
        // be needed to locate (or rule out) its existing runtime resources.
        let error = stop_quick_run(
            app.clone(),
            "deleted-preset".into(),
            Some(7),
            Some("Local".into()),
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error, crate::localized_error!("backendErrors.job.lost"));
        assert_eq!(jobs.get_job(7).await.unwrap().status, JobStatus::Running);
    }

    #[tokio::test]
    async fn exact_stop_only_stops_the_matching_backend_and_execution() {
        for local_status in [JobStatus::Completed, JobStatus::Running] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend =
                Backend::new_remote("NAS", "127.0.0.1", listener.local_addr().unwrap().port());
            let (_directory, settings) = test_manager();
            let manager = BackendManager::new();
            manager
                .add(&settings, backend, CopySources::default())
                .await
                .unwrap();
            let local = manager.job_cache_for("Local");
            let nas = manager.job_cache_for("NAS");
            for (cache, owner, execution) in [
                (&local, "Local", "local-execution"),
                (&nas, "NAS", "nas-execution"),
            ] {
                let metadata =
                    JobMetadata::new("drive", JobType::Bisync, vec!["/a".into()], "drive:")
                        .with_starter(Some(Starter::quick_run("same-preset", "Daily", None)))
                        .with_execute_id(Some(execution.into()));
                cache.create_job(7, metadata, owner.into(), None).await;
            }
            if local_status == JobStatus::Completed {
                local.complete_job(7, true, None).await.unwrap();
            }
            let app = AppHandle::default();
            app.manage(manager);
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));
            let stop = |execute_id: &str| {
                stop_quick_run(
                    app.clone(),
                    "same-preset".into(),
                    Some(7),
                    Some("NAS".into()),
                    Some(execute_id.into()),
                    None,
                )
            };
            assert_eq!(
                stop("local-execution").await.unwrap_err(),
                crate::localized_error!("backendErrors.job.lost")
            );
            assert_eq!(nas.get_job(7).await.unwrap().status, JobStatus::Running);

            let server = crate::utils::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                }
                assert_eq!(
                    String::from_utf8_lossy(&request).split_whitespace().nth(1),
                    Some("/job/stop")
                );
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
            });
            stop("nas-execution").await.unwrap();
            server.await.unwrap();
            assert_eq!(local.get_job(7).await.unwrap().status, local_status);
            assert_eq!(nas.get_job(7).await.unwrap().status, JobStatus::Stopped);
        }
    }

    async fn adopted_preview() -> (TempDir, AppHandle, Backend, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend =
            Backend::new_remote("NAS", "127.0.0.1", listener.local_addr().unwrap().port());
        let (directory, settings) = test_manager();
        let manager = BackendManager::new();
        manager
            .add(&settings, backend.clone(), CopySources::default())
            .await
            .unwrap();
        let jobs = manager.job_cache_for(&backend.name);
        let metadata = JobMetadata::new("drive", JobType::Bisync, vec!["/a".into()], "drive:a")
            .with_dry_run(true)
            .with_starter(Some(Starter::quick_run("preview", "Preview", None)))
            .with_execute_id(Some("exec-preview".into()));
        let metadata = JobMetadata::from_group(&metadata.group_name()).unwrap();
        assert!(!metadata.dry_run);
        assert!(metadata.adopted);
        jobs.create_job(7, metadata, backend.name.clone(), None)
            .await;
        let app = AppHandle::default();
        app.manage(manager);
        app.manage(RcloneState::new(
            reqwest::Client::new(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        (directory, app, backend, listener)
    }

    async fn reply_to_rc(
        listener: &TcpListener,
        path: &str,
        params: serde_json::Value,
        status: &str,
        reply: serde_json::Value,
    ) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let (body_start, content_length) = loop {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..index]);
                assert_eq!(headers.split_whitespace().nth(1), Some(path));
                let length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                break (index + 4, length);
            }
        };
        while request.len() < body_start + content_length {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
        }
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &request[body_start..body_start + content_length]
            )
            .unwrap(),
            params,
        );
        let reply = reply.to_string();
        stream.write_all(format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        ).as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn legacy_stop_uses_the_only_backend_with_a_matching_running_job() {
        let (_directory, app, backend, listener) = adopted_preview().await;
        let manager = app.state::<BackendManager>();
        let local = manager.job_cache_for("Local");
        let remote = manager.job_cache_for(&backend.name);
        let metadata = JobMetadata::new("drive", JobType::Copy, vec![], "")
            .with_starter(Some(Starter::quick_run("preview", "Preview", None)));
        local.create_job(7, metadata, "Local".into(), None).await;

        let stop = || {
            crate::app::dispatch::bridge_dispatch(
                &app,
                "stop_quick_run",
                json!({"quickRunId": "preview", "jobId": 7}),
            )
        };
        assert_eq!(
            stop().await.unwrap_err(),
            json!(crate::localized_error!("backendErrors.job.lost"))
        );
        assert_eq!(local.get_job(7).await.unwrap().status, JobStatus::Running);
        assert_eq!(remote.get_job(7).await.unwrap().status, JobStatus::Running);
        local.complete_job(7, true, None).await.unwrap();

        tokio::time::timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(
                stop(),
                reply_to_rc(
                    &listener,
                    "/job/stop",
                    json!({"jobid": 7}),
                    "200 OK",
                    json!({})
                ),
            );
            result.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(local.get_job(7).await.unwrap().status, JobStatus::Completed);
        assert_eq!(remote.get_job(7).await.unwrap().status, JobStatus::Stopped);
    }

    #[tokio::test]
    async fn preview_stop_ignores_a_reused_job_id_from_a_different_group() {
        let (_directory, app, backend, listener) = adopted_preview().await;
        let jobs = app.state::<BackendManager>().job_cache_for(&backend.name);
        let original = jobs.get_job(7).await.unwrap();
        assert_eq!(original.status, JobStatus::Running);

        let group = original.group.clone();
        let server = crate::utils::spawn(async move {
            reply_to_rc(
                &listener,
                "/job/stopgroup",
                json!({"group": group}),
                "200 OK",
                json!({}),
            )
            .await;
            reply_to_rc(
                &listener,
                "/job/status",
                json!({"jobid": 7}),
                "200 OK",
                json!({
                    "id": 7,
                    "executeId": "restarted-engine",
                    "group": "other-execution-group",
                    "finished": false,
                }),
            )
            .await;
            listener
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            stop_quick_run(
                app,
                "preview".into(),
                Some(7),
                Some(backend.name),
                original.execute_id,
                Some(true),
            )
            .await
            .unwrap();
            drop(server.await.unwrap());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn exact_preview_stop_polls_rclone_even_after_the_cache_marks_an_adopted_job_stopped() {
        let (_directory, app, backend, listener) = adopted_preview().await;
        let jobs = app.state::<BackendManager>().job_cache_for(&backend.name);
        let group = jobs.get_job(7).await.unwrap().group;

        let preview_group = group.clone();
        let server = crate::utils::spawn(async move {
            let stop = (
                "/job/stopgroup",
                json!({"group": preview_group}),
                "200 OK",
                json!({}),
            );
            for (path, params, status, reply) in [
                stop.clone(),
                (
                    "/job/status",
                    json!({"jobid": 7}),
                    "200 OK",
                    json!({"group": preview_group, "finished": false}),
                ),
                (
                    "/job/status",
                    json!({"jobid": 7}),
                    "200 OK",
                    json!({"group": preview_group, "finished": true}),
                ),
                stop.clone(),
                (
                    "/job/status",
                    json!({"jobid": 7}),
                    "500 Internal Server Error",
                    json!({"error": "job not found"}),
                ),
                stop,
                (
                    "/job/status",
                    json!({"jobid": 7}),
                    "500 Internal Server Error",
                    json!({"error": "backend unavailable"}),
                ),
                (
                    "/job/status",
                    json!({"jobid": 7}),
                    "200 OK",
                    json!({"group": preview_group, "finished": false}),
                ),
            ] {
                reply_to_rc(&listener, path, params, status, reply).await;
            }
            listener
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            let stop = || {
                stop_quick_run(
                    app.clone(),
                    "preview".into(),
                    Some(7),
                    Some("NAS".into()),
                    Some("exec-preview".into()),
                    Some(true),
                )
            };
            stop().await.unwrap();
            assert_eq!(jobs.get_job(7).await.unwrap().status, JobStatus::Stopped);
            stop().await.unwrap();
            let lost = crate::localized_error!("backendErrors.job.lost");
            assert_eq!(stop().await.unwrap_err(), lost);
            let transport = RoutingTransport::for_backend(app, backend);
            assert_eq!(
                wait_for_job_to_finish(transport.as_ref(), 7, &group, Duration::from_secs(1))
                    .await
                    .unwrap_err(),
                lost
            );
            drop(server.await.unwrap());
        })
        .await
        .unwrap();
    }

    fn test_manager() -> (TempDir, AppSettingsManager) {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let config = rcman::SettingsConfig::builder("test-app", "1.0.0")
            .with_config_dir(temp_dir.path())
            .with_schema::<AppSettings>()
            .build();
        let manager = rcman::SettingsManager::new(config).expect("Failed to create manager");

        manager
            .register_sub_settings(rcman::SubSettingsConfig::singlefile(SUB_QUICK_RUNS))
            .expect("Failed to register quick_runs sub-settings");

        (temp_dir, manager)
    }

    #[test]
    fn create_never_reuses_an_id_sent_by_the_client() {
        let input = QuickRunInput {
            id: Some("existing".into()),
            name: "Copy".into(),
            description: Some("d".into()),
            operation_type: OperationType::Copy,
            remote_name: "drive:".into(),
            config: json!({"app": {}, "rclone": {}}),
        };

        let first = new_record(input.clone());
        let second = new_record(input);

        assert_ne!(first.id, "existing");
        assert_ne!(first.id, second.id);
        assert_eq!(first.name, "Copy");
        assert_eq!(first.description.as_deref(), Some("d"));
        assert_eq!(first.operation_type, OperationType::Copy);
        assert_eq!(first.remote_name, "drive:");
    }

    #[tokio::test]
    async fn bisync_quick_run_create_and_update_persist_normalized_options() {
        let (_temp_dir, manager) = test_manager();
        let app = AppHandle::default();
        app.manage(manager);
        app.manage(BackendManager::new());
        app.manage(crate::services::automation::runtime::RuntimeTasks::default());
        app.manage(crate::rclone::state::automations::AutomationsCache::new());
        let manager = app.state::<AppSettingsManager>();
        let sub = manager.sub_settings(SUB_QUICK_RUNS).unwrap();
        let input = QuickRunInput {
            id: None,
            name: "Daily".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({"rclone": {
                "path1": "/folder", "path2": "drive:folder",
                "_config": {"--Resync-Mode": " NEWER ", "Transfers": 3},
                "options": {"resync": false},
                "backend": {"resync": true, "fast_list": true}
            }}),
        };
        let rejected = create_quick_run(
            app.clone(),
            input.clone(),
            Some("NAS".into()),
            Some(true),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(
            rejected,
            crate::localized_error!("backendErrors.request.failed", "error" => "Backend selection changed")
        );
        assert!(get_all_quick_runs(&manager).unwrap().is_empty());

        // Workflow settings are missing, so the automation reload fails after the write.
        let copy = QuickRunInput {
            operation_type: OperationType::Copy,
            name: "Copy".into(),
            config: json!({"rclone": {"srcFs": "/folder", "dstFs": "drive:folder"}}),
            ..input.clone()
        };
        let copy_error = create_quick_run(
            app.clone(),
            copy,
            Some("Local".into()),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
        let copies = get_all_quick_runs(&manager).unwrap();
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].operation_type, OperationType::Copy);
        delete_quick_run_by_id(&manager, &copies[0].id).unwrap();

        let created = create_quick_run(
            app.clone(),
            input.clone(),
            Some("Local".into()),
            Some(true),
            None,
            None,
            Some("wizard-save-attempt".into()),
        )
        .await
        .unwrap();
        let response = serde_json::to_value(&created).unwrap();
        assert_eq!(response["automationError"], copy_error);
        assert_eq!(response["id"], created.quick_run.id);
        let record = created.quick_run;
        let recovered = create_quick_run(
            app.clone(),
            QuickRunInput {
                name: "Daily 2".into(),
                ..input.clone()
            },
            Some("Local".into()),
            Some(true),
            None,
            None,
            Some(record.id.clone()),
        )
        .await
        .unwrap();
        assert_eq!(recovered.quick_run, record);
        assert_eq!(sub.get::<QuickRun>(&record.id).unwrap(), record);
        let legacy = QuickRun {
            config: input.config.clone(),
            ..record.clone()
        };
        sub.set(&record.id, &legacy).unwrap();
        let read = get_quick_run(&manager, &record.id).unwrap().unwrap();
        assert_eq!(read, record);
        assert_eq!(get_all_quick_runs(&manager).unwrap(), vec![record.clone()]);
        assert_eq!(sub.get::<QuickRun>(&record.id).unwrap(), legacy);

        let rejected = update_quick_run(
            app.clone(),
            QuickRunInput {
                id: Some(record.id.clone()),
                name: "Updated".into(),
                ..input
            },
        )
        .await
        .unwrap_err();
        assert_eq!(response["automationError"], rejected);
        let updated: QuickRun = sub.get(&record.id).unwrap();
        assert_eq!(updated.id, record.id);
        assert_eq!(updated.name, "Updated");
        assert_eq!(updated.config, read.config);
        assert_eq!(
            read.config,
            json!({"rclone": {
                "path1": "/folder", "path2": "drive:folder",
                "resyncMode": "newer", "_config": {"Transfers": 3},
                "backend": {"fast_list": true}
            }})
        );
    }

    #[test]
    fn deleting_a_remote_removes_only_its_quick_runs_with_or_without_the_colon() {
        let (_temp_dir, manager) = test_manager();
        let make = |id: &str, remote: &str| QuickRun {
            id: id.to_string(),
            name: id.to_string(),
            description: None,
            operation_type: OperationType::Sync,
            remote_name: remote.to_string(),
            config: json!({"app": {}, "rclone": {}}),
        };
        for qr in [
            make("with-colon", "drive:"),
            make("without-colon", "drive"),
            make("other", "other:"),
        ] {
            save_quick_run(&manager, &qr).unwrap();
        }

        let mut deleted = delete_quick_runs_for_remote(&manager, "drive").unwrap();
        deleted.sort();

        assert_eq!(deleted, vec!["with-colon", "without-colon"]);
        let left: Vec<_> = get_all_quick_runs(&manager)
            .unwrap()
            .into_iter()
            .map(|qr| qr.id)
            .collect();
        assert_eq!(left, vec!["other"]);
    }

    #[test]
    fn test_quick_run_crud_helpers() {
        let (_temp_dir, manager) = test_manager();

        let qr = QuickRun {
            id: "qr-test-1".to_string(),
            name: "Test Run".to_string(),
            description: Some("Test description".to_string()),
            operation_type: OperationType::Sync,
            remote_name: "drive:".to_string(),
            config: json!({"app": {}, "rclone": {}}),
        };

        // Initially empty
        let runs = get_all_quick_runs(&manager).unwrap();
        assert!(runs.is_empty());

        // Save
        save_quick_run(&manager, &qr).unwrap();

        // Get by ID
        let fetched = get_quick_run(&manager, "qr-test-1").unwrap();
        assert_eq!(fetched, Some(qr.clone()));

        // List
        let list = get_all_quick_runs(&manager).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, "qr-test-1");

        // Delete
        delete_quick_run_by_id(&manager, "qr-test-1").unwrap();
        let after_delete = get_quick_run(&manager, "qr-test-1").unwrap();
        assert!(after_delete.is_none());
    }

    #[test]
    fn test_quick_run_config_isolation() {
        let owner_settings = json!({});
        let qr_config = json!({
            "app": {
                "autoStart": false,
                "cronEnabled": false,
                "watchEnabled": false
            },
            "rclone": {
                "srcFs": "remote:bucket/source",
                "dstFs": "/local/target",
                "dryRun": true
            }
        });

        let common =
            parse_common_config(&qr_config, &owner_settings).expect("Failed to parse config");
        assert_eq!(common.source, vec!["remote:bucket/source"]);
        assert_eq!(common.dest, "/local/target");
        assert!(common.vfs_options.is_none());
        assert!(common.filter_options.is_none());
        assert!(common.backend_options.is_none());
    }

    #[test]
    fn test_quick_run_with_cli_flags() {
        let owner_settings = json!({});
        let qr_config = json!({
            "app": {},
            "rclone": {
                "srcFs": "remote:bucket/source",
                "dstFs": "/local/target",
                "--value-of-rclone": "mapped_val",
                "--bwlimit": "10M",
                "--dry-run": true
            }
        });

        let common =
            parse_common_config(&qr_config, &owner_settings).expect("Failed to parse config");
        assert_eq!(common.source, vec!["remote:bucket/source"]);
        assert_eq!(common.dest, "/local/target");
        assert_eq!(
            common.rclone_config.get("value_of_rclone").unwrap(),
            "mapped_val"
        );
        assert_eq!(common.rclone_config.get("bwlimit").unwrap(), "10M");
        assert_eq!(common.rclone_config.get("dry_run").unwrap(), true);

        let body = crate::rclone::commands::sync::GenericTransferParams {
            resync: None,
            source: common.source[0].clone(),
            dest: common.dest.clone(),
            rclone_config: common.rclone_config.clone(),
            filter_options: common.filter_options.clone(),
            backend_options: common.backend_options.clone(),
            runtime_remote_options: common.runtime_remote_options.clone(),
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: None,
        }
        .to_rclone_body(false)
        .unwrap();

        let obj = body.as_object().unwrap();
        assert_eq!(obj.get("value_of_rclone").unwrap(), "mapped_val");
        assert_eq!(obj.get("bwlimit").unwrap(), "10M");
        assert_eq!(obj.get("dry_run").unwrap(), true);
    }

    #[test]
    fn an_unreadable_quick_run_does_not_hide_the_others() {
        let (_temp_dir, manager) = test_manager();
        let valid: QuickRun = serde_json::from_value(serde_json::json!({
            "id": "valid", "name": "Valid", "operationType": "copy",
            "remoteName": "drive", "config": {"source": "/a", "dest": "/b"}
        }))
        .unwrap();
        manager
            .sub_settings(SUB_QUICK_RUNS)
            .unwrap()
            .set(&valid.id, &valid)
            .unwrap();
        manager
            .sub_settings(SUB_QUICK_RUNS)
            .unwrap()
            .set("damaged", &serde_json::json!({"operationType": 7}))
            .unwrap();

        let all = get_all_quick_runs(&manager).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].id, "valid");
    }
}
