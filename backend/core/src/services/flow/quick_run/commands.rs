//! Tauri commands for the Flow workspace Quick Run feature.
use crate::context::AppHandle;
use crate::rclone::backend::{
    BackendError, BackendManager, routing_transport::RoutingTransport, types::Backend,
};
use log::{info, warn};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use crate::{
    rclone::commands::{
        common::{CommonConfigParams, parse_common_config, parse_remote_profile_config},
        job::{
            JobMetadata, rclone_job_status, stop_cached_rclone_job, stop_job_on_backend,
            stop_matching_rclone_executions, stop_matching_rclone_jobs, stop_rclone_job_group,
            wait_for_job_to_finish,
        },
        job_chain::ChainMode,
        mount::{MountParams, mount_remote},
        serve::{ServeParams, start_serve},
        sync::{
            bisync_preview_payload, invalid_option, lookup_dry_run, submit_transfer_batch,
            validate_bisync_target, validate_client_execution_id,
        },
    },
    services::{
        flow::quick_run::types::{
            ActiveQuickRunPreview, BisyncProfilePreview, QuickRun, QuickRunInput, QuickRunPreview,
            RecoveredQuickRunPreview,
        },
        settings::AppSettingsManager,
    },
    utils::{
        constants::SUB_QUICK_RUNS,
        types::{
            jobs::{JobCache, JobStatus, JobType},
            origin::Origin,
            remotes::{BisyncResyncOptions, OperationExecutionResult, OperationType},
            starter::{self, Starter, WorkflowRun},
        },
    },
};

const PREVIEW_ID_PREFIX: &str = "preview-";
const UNSTARTED_PREVIEW_TTL: Duration = Duration::from_secs(600);
const FINISHED_PREVIEW_TTL: Duration = Duration::from_secs(600);
const RECOVERED_PREVIEW_TTL: Duration = Duration::from_secs(3600);
const PROFILE_PREVIEW_TTL: chrono::Duration = chrono::Duration::hours(1);
const PREVIEW_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

async fn confirm_preview_job_finished(
    app: &AppHandle,
    backend: crate::rclone::backend::types::Backend,
    job_id: u64,
    quick_run_id: &str,
    execute_id: &str,
) -> bool {
    if app
        .try_state::<crate::utils::types::state::RcloneState>()
        .is_none()
    {
        return false;
    }
    let transport = RoutingTransport::for_backend(app.clone(), backend);
    match transport
        .rpc_with_timeout(
            crate::rclone::endpoints::job::STATUS,
            Some(&json!({ "jobid": job_id })),
            PREVIEW_PROBE_TIMEOUT,
        )
        .await
    {
        Ok(status) => {
            let Some(group) = status.get("group").and_then(serde_json::Value::as_str) else {
                return false;
            };
            let matches_preview = JobMetadata::from_group(group).is_some_and(|job| {
                job.execute_id.as_deref() == Some(execute_id)
                    && starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id)
            });
            if matches_preview {
                status.get("finished").and_then(serde_json::Value::as_bool) == Some(true)
            } else {
                status.get("id").and_then(serde_json::Value::as_u64) == Some(job_id)
                    && status
                        .get("finished")
                        .is_some_and(serde_json::Value::is_boolean)
            }
        }
        Err(BackendError::Rpc {
            status: 500,
            message,
            ..
        }) if message.contains("job not found") => true,
        Err(_) => false,
    }
}

async fn prune_previews(
    app: &AppHandle,
    previews: &mut crate::services::flow::quick_run::types::QuickRunPreviews,
    job_cache: &crate::utils::types::jobs::JobCache,
) {
    prune_previews_at(app, previews, job_cache, Instant::now(), chrono::Utc::now()).await;
}

async fn prune_previews_at(
    app: &AppHandle,
    previews: &mut crate::services::flow::quick_run::types::QuickRunPreviews,
    job_cache: &crate::utils::types::jobs::JobCache,
    now: Instant,
    utc_now: chrono::DateTime<chrono::Utc>,
) {
    previews.recovered.retain(|_, entry| {
        now.saturating_duration_since(entry.recovered_at) < RECOVERED_PREVIEW_TTL
    });
    let mut expired_snapshots = Vec::new();
    for (id, snapshot) in &mut previews.profile_snapshots {
        if !refresh_profile_preview(snapshot, job_cache, utc_now).await {
            expired_snapshots.push(id.clone());
        }
    }
    for id in expired_snapshots {
        previews.profile_snapshots.remove(&id);
    }
    let finished_ttl =
        chrono::Duration::from_std(FINISHED_PREVIEW_TTL).unwrap_or(chrono::Duration::MAX);
    let mut expired_unstarted = Vec::new();
    let mut expired_finished = Vec::new();
    for (execute_id, run) in &previews.active {
        if !run.start_submitted {
            if now.saturating_duration_since(run.created_at) >= UNSTARTED_PREVIEW_TTL {
                expired_unstarted.push(execute_id.clone());
            }
            continue;
        }
        let Some(job_id) = run.job_id else {
            // An unconfirmed start may still be running on rclone; never drop it by age.
            continue;
        };
        match job_cache.get_job(job_id).await {
            Some(job) if job.execute_id.as_deref() == Some(execute_id.as_str()) => {
                if job.status == JobStatus::Running {
                    continue;
                }
                if !job
                    .end_time
                    .is_some_and(|end| utc_now.signed_duration_since(end) >= finished_ttl)
                {
                    continue;
                }
                if job.status == JobStatus::Completed
                    || confirm_preview_job_finished(
                        app,
                        run.backend.clone(),
                        job_id,
                        &run.record.id,
                        execute_id,
                    )
                    .await
                {
                    expired_finished.push((execute_id.clone(), run.record.id.clone()));
                }
            }
            _ => {
                // Absence from JobCache does not prove the job finished on rclone; confirm
                // against the owning backend snapshot before dropping it.
                if now.saturating_duration_since(run.created_at) >= FINISHED_PREVIEW_TTL
                    && confirm_preview_job_finished(
                        app,
                        run.backend.clone(),
                        job_id,
                        &run.record.id,
                        execute_id,
                    )
                    .await
                {
                    expired_finished.push((execute_id.clone(), run.record.id.clone()));
                }
            }
        }
    }
    for execute_id in expired_unstarted {
        previews.active.remove(&execute_id);
    }
    for (execute_id, quick_run_id) in expired_finished {
        previews.active.remove(&execute_id);
        // Preserve a bounded confirmation so late wizard recovery succeeds even after rclone
        // drops the finished job from its own history.
        previews.recovered.insert(
            execute_id,
            RecoveredQuickRunPreview {
                quick_run_id,
                recovered_at: now,
            },
        );
    }
}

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
        validate_client_execution_id(&preview.execute_id, PREVIEW_ID_PREFIX)?;
        if preview.profile && record.operation_type != OperationType::Bisync {
            return Err(invalid_option("preview"));
        }
        let backend_manager = app.state::<BackendManager>();
        let backend = backend_manager
            .get_active_for_revision(Some(&preview.backend_name), backend_revision.as_deref())
            .await?;
        let previews = backend_manager.preview_runs_for(&preview.backend_name);
        let jobs = backend_manager.job_cache_for(&preview.backend_name);
        let mut previews = previews.lock().await;
        prune_previews(&app, &mut previews, &jobs).await;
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
                profile: preview.profile,
                start_submitted: false,
                job_id: None,
                created_at: Instant::now(),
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
        let jobs = backend_manager.job_cache_for(&preview.backend_name);
        let mut previews = previews.lock().await;
        prune_previews(&app, &mut previews, &jobs).await;
        if let Some(active) = previews.active.get(&preview.execute_id) {
            if quick_run_id.is_empty() {
                if active.start_submitted {
                    return Err(crate::localized_error!(
                        "backendErrors.job.startUnconfirmed"
                    ));
                }
            } else {
                require_preview(&previews.active, &quick_run_id, &preview.execute_id)?;
            }
            previews.active.remove(&preview.execute_id);
        }
        return Ok(None);
    }
    let backend = backend_manager
        .get_active_for_revision(backend_name.as_deref(), backend_revision.as_deref())
        .await?;
    let launches = backend_manager.quick_run_launches_for(&backend.name);
    let _deleting = launches.begin_delete(&quick_run_id);
    launches.wait_for_in_flight(&quick_run_id).await;
    if backend_name.is_some() {
        stop_quick_run_on_backend(&app, &backend, &quick_run_id).await?;
    }
    let _selection = backend_manager.switch_lock.lock().await;
    let current = backend_manager.get_active().await;
    if current.name != backend.name || current.connection_revision != backend.connection_revision {
        return Err(if backend_revision.is_some() {
            crate::localized_error!("backendErrors.operations.bisyncTargetChanged")
        } else {
            crate::localized_error!(
                "backendErrors.request.failed",
                "error" => "Backend selection changed"
            )
        });
    }
    delete_quick_run_by_id(&manager, &quick_run_id)?;
    if backend_name.is_none() {
        launches.clear_all_unconfirmed(&quick_run_id);
    }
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
            let jobs = manager.job_cache_for(&preview.backend_name);
            {
                let mut previews = previews.lock().await;
                prune_previews(&app, &mut previews, &jobs).await;
            }
            let selection = manager.switch_lock.lock().await;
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
            let profile = if active.profile {
                if resync.is_none() {
                    return Err(invalid_option("resync"));
                }
                let remote_name = active.record.remote_name.trim_end_matches(':');
                let name = remote_name.to_owned();
                let settings = crate::services::settings::with_sub_settings(
                    &app,
                    crate::utils::constants::SUB_REMOTES,
                    "backendErrors.settings.loadFailed",
                    move |store| match store.get_value(&name) {
                        Ok(value) => Ok(value),
                        Err(error) if error.is_not_found() => Ok(json!({})),
                        Err(error) => Err(error),
                    },
                )
                .await?;
                let settings = serde_json::from_value(settings)
                    .map_err(|_| invalid_option("preview"))?;
                let config = crate::utils::types::remotes::ProfileConfig::parse_from_value(
                    &active.record.config,
                )
                .map_err(|_| invalid_option("preview"))?;
                Some(parse_remote_profile_config(
                    &config, &settings, remote_name, OperationType::Bisync,
                )?)
            } else {
                None
            };
            let payload = profile.as_ref().map(bisync_preview_payload).transpose()?;
            drop(selection);
            active.start_submitted = true;
            let mut result = start_quick_run_snapshot(
                app,
                active.backend.clone(),
                active.record.clone(),
                None,
                Some(preview.execute_id.clone()),
                resync,
                Some(profile.as_ref().map_or(PreviewConfig::QuickRun, PreviewConfig::Profile)),
            )
            .await;
            match &mut result {
                Ok(started) => {
                    active.job_id = started.job_id;
                    if let (Some(payload), Some(job_id)) = (payload, started.job_id) {
                        let snapshot = BisyncProfilePreview {
                            completed_at: None,
                            backend_revision: active.backend.connection_revision.clone(),
                            remote_name: active.record.remote_name.trim_end_matches(':').to_owned(),
                            execute_id: preview.execute_id,
                            job_id,
                            payload,
                        };
                        let id = uuid::Uuid::new_v4().to_string();
                        previews.profile_snapshots.insert(id.clone(), snapshot);
                        started.profile_snapshot_id = Some(id);
                    }
                }
                Err(error) => {
                    active.start_submitted =
                        error == &crate::localized_error!("backendErrors.job.startUnconfirmed");
                }
            }
            result
        })
        .await
        .map_err(|_| crate::localized_error!("backendErrors.job.startUnconfirmed"))?;
    }
    let manager = app.state::<BackendManager>();
    if let Some(resync) = resync {
        if let Some(id) = &execute_id {
            validate_client_execution_id(id, "wizard-resync-")?;
        }
        let (backend, _launch, qr) = {
            let _selection = manager.switch_lock.lock().await;
            let backend = manager
                .get_active_checked(Some(&resync.backend_name))
                .await?;
            let launch = manager
                .quick_run_launches_for(&backend.name)
                .begin_launch(&quick_run_id)?;
            let qr = crate::services::automation::runtime::quick_run(&app, &quick_run_id)?;
            (backend, launch, qr)
        };
        return start_quick_run_snapshot(app, backend, qr, None, execute_id, Some(resync), None)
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
    let _launch = app
        .state::<BackendManager>()
        .quick_run_launches_for(&backend.name)
        .begin_launch(&quick_run_id)?;
    let qr = crate::services::automation::runtime::quick_run(&app, &quick_run_id)?;
    start_quick_run_snapshot(app, backend, qr, None, execute_id, None, None).await
}

pub(crate) enum PreviewConfig<'a> {
    QuickRun,
    Profile(&'a CommonConfigParams),
}

async fn refresh_profile_preview(
    snapshot: &mut BisyncProfilePreview,
    jobs: &JobCache,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    if snapshot.completed_at.is_none() {
        match jobs
            .get_execution_state(snapshot.job_id, Some(&snapshot.execute_id))
            .await
        {
            Some((JobStatus::Running, _)) => return true,
            Some((JobStatus::Completed, completed_at)) => snapshot.completed_at = completed_at,
            _ => return false,
        }
    }
    snapshot
        .completed_at
        .is_some_and(|end| now.signed_duration_since(end) < PROFILE_PREVIEW_TTL)
}

/// Check the exact settings used by a successful profile preview. A launch consumes the snapshot.
pub(crate) async fn validate_profile_preview(
    app: &AppHandle,
    backend: &Backend,
    remote_name: &str,
    id: &str,
    params: &CommonConfigParams,
    consume: bool,
) -> Result<(), String> {
    let manager = app.state::<BackendManager>();
    let previews = manager.preview_runs_for(&backend.name);
    let mut previews = previews.lock().await;
    let changed = || crate::localized_error!("backendErrors.operations.bisyncTargetChanged");
    let jobs = manager.job_cache_for(&backend.name);
    let snapshot = previews.profile_snapshots.get_mut(id).ok_or_else(changed)?;
    if snapshot.backend_revision != backend.connection_revision
        || snapshot.remote_name != remote_name
        || !refresh_profile_preview(snapshot, &jobs, chrono::Utc::now()).await
        || snapshot.completed_at.is_none()
        || snapshot.payload != bisync_preview_payload(params).map_err(|_| changed())?
    {
        return Err(changed());
    }
    if consume {
        previews.profile_snapshots.remove(id);
    }
    Ok(())
}

pub(crate) async fn start_quick_run_snapshot(
    app: AppHandle,
    backend: crate::rclone::backend::types::Backend,
    qr: QuickRun,
    workflow_run: Option<WorkflowRun>,
    execute_id: Option<String>,
    resync: Option<BisyncResyncOptions>,
    preview: Option<PreviewConfig<'_>>,
) -> Result<OperationExecutionResult, String> {
    if resync.is_some() && (qr.operation_type != OperationType::Bisync || workflow_run.is_some()) {
        return Err(invalid_option("resync"));
    }
    if preview.is_some()
        && matches!(
            qr.operation_type,
            OperationType::Mount | OperationType::Serve
        )
    {
        return Err(invalid_option("preview"));
    }
    let _launch = (preview.is_none() && workflow_run.is_none())
        .then(|| {
            app.state::<BackendManager>()
                .quick_run_launches_for(&backend.name)
                .begin_launch(&qr.id)
        })
        .transpose()?;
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
        profile_snapshot_id: None,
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

    let standalone;
    let common = match &preview {
        Some(PreviewConfig::Profile(params)) => *params,
        _ => {
            standalone = parse_common_config(&qr.config, &owner_settings)?;
            &standalone
        }
    };

    let dry_run = lookup_dry_run(
        &common.rclone_config,
        common.backend_options.as_ref(),
        qr.operation_type,
    );
    if preview.is_some() && !dry_run {
        return Err(invalid_option("dryRun"));
    }
    if let Some(request) = &resync {
        validate_bisync_target(request, &backend, common, dry_run)?;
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
    metadata.preview = preview.is_some();

    let job_id = submit_transfer_batch(
        app.clone(),
        backend,
        qr.operation_type,
        target_pairs,
        common,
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
    backend_revision: Option<String>,
) -> Result<(), String> {
    let manager = app.state::<BackendManager>();
    let lost = || crate::localized_error!("backendErrors.job.lost");
    if (execute_id.is_some() || wait_for_completion == Some(true))
        && (backend_name.is_none() || job_id.is_none())
    {
        return Err(lost());
    }
    if let Some(jobid) = job_id {
        let backend = if let Some(revision) = backend_revision.as_deref() {
            manager
                .get_active_for_revision(backend_name.as_deref(), Some(revision))
                .await?
        } else if let Some(name) = backend_name {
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
                            profile: false,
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
        let Some(job) = jobs.get_job(jobid).await.filter(|job| {
            starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str())
                && execute_id
                    .as_deref()
                    .is_none_or(|id| job.execute_id.as_deref() == Some(id))
        }) else {
            if let Some(execution) = completion
                && quick_run_id.starts_with(PREVIEW_ID_PREFIX)
            {
                return recover_quick_run_preview(
                    app,
                    quick_run_id,
                    QuickRunPreview {
                        backend_name: backend.name,
                        execute_id: execution.to_owned(),
                        profile: false,
                    },
                )
                .await
                .map(|_| ());
            }
            return Err(lost());
        };
        if completion.is_some() {
            let transport = RoutingTransport::for_backend(app, backend);
            return stop_cached_rclone_job(transport.as_ref(), &jobs, &job, true).await;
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
    let backends = if let Some(revision) = backend_revision.as_deref() {
        vec![
            manager
                .get_active_for_revision(backend_name.as_deref(), Some(revision))
                .await?,
        ]
    } else {
        let names = match backend_name {
            Some(name) => vec![name],
            None => manager
                .list_all()
                .await
                .into_iter()
                .map(|info| info.name)
                .collect(),
        };
        let mut backends = Vec::with_capacity(names.len());
        for name in names {
            if let Some(backend) = manager.get(&name).await {
                backends.push(backend);
            }
        }
        backends
    };
    for backend in backends {
        if stop_quick_run_on_backend(&app, &backend, &quick_run_id).await? {
            stopped_any = true;
        }
    }
    if !stopped_any {
        warn!("No running resources found for quick run '{quick_run_id}'");
    }
    Ok(())
}

async fn stop_quick_run_on_backend(
    app: &AppHandle,
    backend: &crate::rclone::backend::types::Backend,
    quick_run_id: &str,
) -> Result<bool, String> {
    let manager = app.state::<BackendManager>();
    let mut stopped_any = false;
    let cache = manager.remote_cache_for(&backend.name);
    for mount in cache.get_mounted_remotes().await {
        if starter::quick_run_id(mount.starter.as_ref()) == Some(quick_run_id) {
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
        if starter::quick_run_id(serve.starter.as_ref()) == Some(quick_run_id) {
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
    let jobs = manager.job_cache_for(&backend.name);
    let transport = RoutingTransport::for_backend(app.clone(), backend.clone());
    for job in jobs.get_active_jobs().await {
        if starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id) {
            stop_cached_rclone_job(transport.as_ref(), &jobs, &job, false).await?;
            stopped_any = true;
        }
    }
    let launches = manager.quick_run_launches_for(&backend.name);
    let unconfirmed = launches.unconfirmed_for(quick_run_id);
    if !unconfirmed.is_empty() {
        let outcome = stop_matching_rclone_executions(transport.as_ref(), |job| {
            starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id)
                && job
                    .execute_id
                    .as_deref()
                    .is_some_and(|id| unconfirmed.contains(id))
        })
        .await?;
        let mut resolved = outcome.resolved;
        for job in manager.job_cache_for(&backend.name).get_jobs().await {
            if starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id)
                && job.status == JobStatus::Completed
                && let Some(exec) = job.execute_id
                && unconfirmed.contains(&exec)
            {
                resolved.insert(exec);
            }
        }
        if !resolved.is_empty() {
            for exec in &resolved {
                launches.record_confirmed_stop(quick_run_id, exec);
            }
            stopped_any = true;
        }
        if let Some(error) = outcome.error {
            return Err(error);
        }
        if unconfirmed.iter().any(|exec| !resolved.contains(exec)) {
            return Err(crate::localized_error!("backendErrors.job.lost"));
        }
    }
    Ok(stopped_any)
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
    let jobs = manager.job_cache_for(&preview.backend_name);
    let mut previews = previews.lock().await;
    prune_previews(&app, &mut previews, &jobs).await;
    let lost = || crate::localized_error!("backendErrors.job.lost");
    if let Some(recovered) = previews.recovered.get(&preview.execute_id) {
        return if recovered.quick_run_id == quick_run_id {
            Ok(None)
        } else {
            Err(lost())
        };
    }
    let (backend, job_id) = if previews.active.contains_key(&preview.execute_id) {
        let active = require_preview(&previews.active, &quick_run_id, &preview.execute_id)?;
        (
            active.start_submitted.then(|| active.backend.clone()),
            active.job_id,
        )
    } else {
        if !quick_run_id.starts_with(PREVIEW_ID_PREFIX)
            || previews
                .active
                .values()
                .any(|run| run.record.id == quick_run_id)
            || previews
                .recovered
                .values()
                .any(|entry| entry.quick_run_id == quick_run_id)
        {
            return Err(lost());
        }
        (
            Some(manager.get(&preview.backend_name).await.ok_or_else(lost)?),
            None,
        )
    };
    if let Some(backend) = backend {
        let transport = RoutingTransport::for_backend(app, backend);
        let matches = |job: &JobMetadata| {
            job.execute_id.as_deref() == Some(preview.execute_id.as_str())
                && starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str())
        };
        if let Some(job_id) = job_id {
            if let Some(status) = rclone_job_status(transport.as_ref(), job_id).await? {
                let group = status["group"].as_str().ok_or_else(lost)?;
                let finished = status["finished"].as_bool().ok_or_else(lost)?;
                if status["id"] != job_id {
                    return Err(lost());
                }
                if !finished && JobMetadata::from_group(group).is_some_and(|job| matches(&job)) {
                    stop_rclone_job_group(transport.as_ref(), group)
                        .await
                        .map_err(|_| lost())?;
                    wait_for_job_to_finish(
                        transport.as_ref(),
                        job_id,
                        group,
                        Duration::from_secs(30),
                    )
                    .await?;
                    let _ = jobs.stop_job(job_id, Some(&preview.execute_id)).await;
                }
            }
        } else {
            let completed = jobs.get_jobs().await.iter().any(|job| {
                job.status == JobStatus::Completed
                    && job.execute_id.as_deref() == Some(preview.execute_id.as_str())
                    && starter::quick_run_id(job.starter.as_ref()) == Some(quick_run_id.as_str())
            });
            if !completed && !stop_matching_rclone_jobs(transport.as_ref(), matches).await? {
                return Err(lost());
            }
        }
    }
    previews.active.remove(&preview.execute_id);
    previews.recovered.insert(
        preview.execute_id,
        RecoveredQuickRunPreview {
            quick_run_id,
            recovered_at: Instant::now(),
        },
    );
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
                    .unwrap_or(0);
                break (index + 4, length);
            }
        };
        while request.len() < body_start + content_length {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
        }
        let body = if content_length == 0 {
            json!({})
        } else {
            serde_json::from_slice::<serde_json::Value>(
                &request[body_start..body_start + content_length],
            )
            .unwrap()
        };
        assert_eq!(body, params);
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
                None,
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
                    None,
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

    #[tokio::test]
    async fn undo_stops_only_the_quick_run_groups_after_rclone_reuses_a_job_id() {
        use crate::rclone::commands::job::stop_resync_execution;
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_a = Backend::new_remote(
            "Primary",
            "127.0.0.1",
            listener_a.local_addr().unwrap().port(),
        );
        let backend_b = Backend::new_remote(
            "Other",
            "127.0.0.1",
            listener_b.local_addr().unwrap().port(),
        );
        let directory = TempDir::new().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("stop-revision-test", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<AppSettings>()
                .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                )
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                )
                .build()
                .unwrap();
        let manager = BackendManager::new();
        manager
            .add(&settings, backend_a, CopySources::default())
            .await
            .unwrap();
        manager
            .add(&settings, backend_b, CopySources::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "Primary").await.unwrap();

        let primary_jobs = manager.job_cache_for("Primary");
        let other_jobs = manager.job_cache_for("Other");
        let starter = Starter::quick_run("qr-bisync", "TwoWay", None);
        let first_meta = JobMetadata::new("drive", JobType::Bisync, vec!["/a".into()], "drive:a")
            .with_starter(Some(starter.clone()))
            .with_execute_id(Some("wizard-resync-1".into()));
        let first_group = first_meta.group_name();
        primary_jobs
            .create_job(1, first_meta, "Primary".into(), None)
            .await;

        let followup_meta =
            JobMetadata::new("drive", JobType::Bisync, vec!["/a".into()], "drive:a")
                .with_starter(Some(Starter::quick_run("qr-bisync", "TwoWay", None)))
                .with_execute_id(Some("exec-2".into()));
        let followup_group = followup_meta.group_name();
        let delete_meta = followup_meta.clone().with_execute_id(Some("exec-3".into()));
        let delete_group = delete_meta.group_name();
        primary_jobs
            .create_job(2, followup_meta.clone(), "Primary".into(), None)
            .await;
        other_jobs
            .create_job(9, followup_meta, "Other".into(), None)
            .await;

        let primary_rev = manager.get("Primary").await.unwrap().connection_revision;
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(AutomationsCache::new());
        app.manage(RuntimeTasks::default());
        app.manage(AutomationScheduler::new());
        app.manage(WatcherManager::new());
        app.manage(RcloneState::new(
            reqwest::Client::new(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        let mismatch = stop_quick_run(
            app.clone(),
            "qr-bisync".into(),
            None,
            Some("Primary".into()),
            None,
            None,
            Some("stale-revision".into()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            mismatch,
            crate::localized_error!("backendErrors.operations.bisyncTargetChanged")
        );
        assert_eq!(
            primary_jobs.get_job(2).await.unwrap().status,
            JobStatus::Running
        );
        assert_eq!(
            other_jobs.get_job(9).await.unwrap().status,
            JobStatus::Running
        );

        app.state::<BackendManager>()
            .switch_to(app.state::<AppSettingsManager>().inner(), "Other")
            .await
            .unwrap();
        let wrong_active = stop_quick_run(
            app.clone(),
            "qr-bisync".into(),
            None,
            Some("Primary".into()),
            None,
            None,
            Some(primary_rev.clone()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            wrong_active,
            crate::localized_error!("backendErrors.operations.bisyncTargetChanged")
        );
        assert_eq!(
            other_jobs.get_job(9).await.unwrap().status,
            JobStatus::Running
        );

        app.state::<BackendManager>()
            .switch_to(app.state::<AppSettingsManager>().inner(), "Primary")
            .await
            .unwrap();
        let preset = serde_json::from_value::<QuickRun>(json!({
            "id": "qr-bisync", "name": "TwoWay", "operationType": "bisync", "remoteName": "drive",
            "config": {"rclone": {"path1": "/a", "path2": "drive:a"}}
        }))
        .unwrap();
        save_quick_run(app.state::<AppSettingsManager>().inner(), &preset).unwrap();
        let cache = primary_jobs.clone();
        let server = crate::utils::spawn(async move {
            reply_to_rc(
                &listener_a,
                "/job/stopgroup",
                json!({"group": first_group}),
                "200 OK",
                json!({}),
            )
            .await;
            cache
                .create_job(
                    1,
                    JobMetadata::new("another-remote", JobType::Copy, vec![], "")
                        .with_execute_id(Some("unrelated-run".into())),
                    "Primary".into(),
                    None,
                )
                .await;
            reply_to_rc(&listener_a, "/job/status", json!({"jobid": 1}), "200 OK", json!({
                "id": 1, "group": "unrelated-run", "finished": false, "executeId": "restarted-rclone",
            })).await;
            reply_to_rc(
                &listener_a,
                "/job/stopgroup",
                json!({"group": followup_group}),
                "200 OK",
                json!({}),
            )
            .await;
            reply_to_rc(
                &listener_a,
                "/job/stopgroup",
                json!({"group": delete_group}),
                "200 OK",
                json!({}),
            )
            .await;
            listener_a
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            stop_resync_execution(
                app.clone(),
                "Primary".into(),
                primary_rev.clone(),
                "wizard-resync-1".into(),
                "drive".into(),
                starter,
                true,
            )
            .await
            .unwrap();
            stop_quick_run(
                app.clone(),
                "qr-bisync".into(),
                None,
                Some("Primary".into()),
                None,
                None,
                Some(primary_rev.clone()),
            )
            .await
            .unwrap();
            primary_jobs
                .create_job(3, delete_meta, "Primary".into(), None)
                .await;
            delete_quick_run(
                app.clone(),
                "qr-bisync".into(),
                Some("Primary".into()),
                None,
                Some(primary_rev),
            )
            .await
            .unwrap();
            assert!(
                get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-bisync")
                    .unwrap()
                    .is_none()
            );
        })
        .await
        .unwrap();
        let reused_job = primary_jobs.get_job(1).await.unwrap();
        assert_eq!(reused_job.execute_id.as_deref(), Some("unrelated-run"));
        assert_eq!(reused_job.status, JobStatus::Running);
        let listener_a = server.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), listener_a.accept())
                .await
                .is_err()
        );
        assert_eq!(
            primary_jobs.get_job(2).await.unwrap().status,
            JobStatus::Stopped
        );
        assert_eq!(
            other_jobs.get_job(9).await.unwrap().status,
            JobStatus::Running
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(25), listener_b.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn unconfirmed_preview_creation_can_be_cleaned_up_by_execute_id_and_pruned_on_ttl() {
        let (_directory, settings) = test_manager();
        let manager = BackendManager::new();
        let backend_rev = manager.get_active().await.connection_revision;
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);

        let input = QuickRunInput {
            id: None,
            name: "Preview".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({
                "rclone": {"path1": "/local", "path2": "drive:folder", "dry_run": true}
            }),
        };
        let preview = QuickRunPreview {
            backend_name: "Local".into(),
            execute_id: "preview-lost-save".into(),
            profile: false,
        };
        let created = create_quick_run(
            app.clone(),
            input.clone(),
            Some("Local".into()),
            Some(true),
            Some(preview.clone()),
            Some(backend_rev.clone()),
            None,
        )
        .await
        .unwrap();
        assert!(created.quick_run.id.starts_with(PREVIEW_ID_PREFIX));

        let previews = app.state::<BackendManager>().preview_runs_for("Local");
        assert!(
            previews
                .lock()
                .await
                .active
                .contains_key(&preview.execute_id)
        );

        // Client lost the create response and does not know `created.quick_run.id`.
        delete_quick_run(
            app.clone(),
            String::new(),
            Some("Local".into()),
            Some(preview.clone()),
            None,
        )
        .await
        .unwrap();
        assert!(
            !previews
                .lock()
                .await
                .active
                .contains_key(&preview.execute_id)
        );

        // Repeated cleanup is idempotent.
        delete_quick_run(
            app.clone(),
            String::new(),
            Some("Local".into()),
            Some(preview.clone()),
            None,
        )
        .await
        .unwrap();

        // Once start has been submitted, empty-ID deletion must not bypass recovery.
        let started_preview = QuickRunPreview {
            backend_name: "Local".into(),
            execute_id: "preview-started".into(),
            profile: false,
        };
        create_quick_run(
            app.clone(),
            input.clone(),
            Some("Local".into()),
            Some(true),
            Some(started_preview.clone()),
            Some(backend_rev.clone()),
            None,
        )
        .await
        .unwrap();
        previews
            .lock()
            .await
            .active
            .get_mut(&started_preview.execute_id)
            .unwrap()
            .start_submitted = true;
        let err = delete_quick_run(
            app.clone(),
            String::new(),
            Some("Local".into()),
            Some(started_preview.clone()),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            crate::localized_error!("backendErrors.job.startUnconfirmed")
        );
        assert!(
            previews
                .lock()
                .await
                .active
                .contains_key(&started_preview.execute_id)
        );

        // Stale unstarted previews expire; unconfirmed and running jobs remain; finished previews
        // and old recovery confirmations expire after their TTL.
        let stale_preview = QuickRunPreview {
            backend_name: "Local".into(),
            execute_id: "preview-stale".into(),
            profile: false,
        };
        let running_preview = QuickRunPreview {
            backend_name: "Local".into(),
            execute_id: "preview-running".into(),
            profile: false,
        };
        let finished_preview = QuickRunPreview {
            backend_name: "Local".into(),
            execute_id: "preview-finished".into(),
            profile: false,
        };
        for preview in [&stale_preview, &running_preview, &finished_preview] {
            create_quick_run(
                app.clone(),
                input.clone(),
                Some("Local".into()),
                Some(true),
                Some(preview.clone()),
                Some(backend_rev.clone()),
                None,
            )
            .await
            .unwrap();
        }
        let jobs = app.state::<BackendManager>().job_cache_for("Local");
        let running_meta = JobMetadata::new(
            "drive",
            JobType::Bisync,
            vec!["/local".into()],
            "drive:folder",
        )
        .with_starter(Some(Starter::quick_run("preview-r", "Preview", None)))
        .with_execute_id(Some(running_preview.execute_id.clone()));
        jobs.create_job(10, running_meta, "Local".into(), None)
            .await;
        let finished_meta = JobMetadata::new(
            "drive",
            JobType::Bisync,
            vec!["/local".into()],
            "drive:folder",
        )
        .with_starter(Some(Starter::quick_run("preview-f", "Preview", None)))
        .with_execute_id(Some(finished_preview.execute_id.clone()));
        jobs.create_job(11, finished_meta, "Local".into(), None)
            .await;
        jobs.complete_job(11, true, None).await.unwrap();
        {
            let mut guard = previews.lock().await;
            let running = guard.active.get_mut(&running_preview.execute_id).unwrap();
            running.start_submitted = true;
            running.job_id = Some(10);
            let finished = guard.active.get_mut(&finished_preview.execute_id).unwrap();
            finished.start_submitted = true;
            finished.job_id = Some(11);
            guard.recovered.insert(
                "preview-recovered".into(),
                RecoveredQuickRunPreview {
                    quick_run_id: "preview-old".into(),
                    recovered_at: Instant::now(),
                },
            );

            let after_unstarted = Instant::now() + UNSTARTED_PREVIEW_TTL + Duration::from_secs(1);
            let after_finished = chrono::Utc::now()
                + chrono::Duration::from_std(FINISHED_PREVIEW_TTL + Duration::from_secs(1))
                    .unwrap();
            prune_previews_at(&app, &mut guard, &jobs, after_unstarted, after_finished).await;
            assert!(!guard.active.contains_key(&stale_preview.execute_id));
            assert!(!guard.active.contains_key(&finished_preview.execute_id));
            assert!(!guard.recovered.contains_key(&stale_preview.execute_id));
            assert!(guard.recovered.contains_key(&finished_preview.execute_id));
            assert!(guard.active.contains_key(&started_preview.execute_id));
            assert!(guard.active.contains_key(&running_preview.execute_id));
            assert!(guard.recovered.contains_key("preview-recovered"));

            let after_recovered = Instant::now() + RECOVERED_PREVIEW_TTL + Duration::from_secs(1);
            prune_previews_at(&app, &mut guard, &jobs, after_recovered, after_finished).await;
            assert!(!guard.recovered.contains_key("preview-recovered"));
            assert!(guard.recovered.contains_key(&finished_preview.execute_id));
            assert!(guard.active.contains_key(&started_preview.execute_id));
            assert!(guard.active.contains_key(&running_preview.execute_id));

            let after_finished_recovered =
                after_unstarted + RECOVERED_PREVIEW_TTL + Duration::from_secs(1);
            prune_previews_at(
                &app,
                &mut guard,
                &jobs,
                after_finished_recovered,
                after_finished,
            )
            .await;
            assert!(!guard.recovered.contains_key(&finished_preview.execute_id));
        }
    }

    #[tokio::test]
    async fn delete_quick_run_coordinates_with_in_flight_launches_before_job_registration() {
        use crate::rclone::backend::runtime::RuntimeInfo;
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };
        use tokio::sync::oneshot;

        async fn read_request_path(stream: &mut tokio::net::TcpStream) -> String {
            let mut request = Vec::new();
            let (body_start, content_length, path) = loop {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..index]);
                    let path = headers.split_whitespace().nth(1).unwrap().to_owned();
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (index + 4, length, path);
                }
            };
            while request.len() < body_start + content_length {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            }
            path
        }

        async fn write_ok(mut stream: tokio::net::TcpStream, body: serde_json::Value) {
            let reply = body.to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                        reply.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }

        for pause_at in ["stat", "batch"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Fixture",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let directory = TempDir::new().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("undo-race", "1.0.0")
                    .with_config_dir(directory.path())
                    .with_schema::<AppSettings>()
                    .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("backend").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                    )
                    .build()
                    .unwrap();
            let manager = BackendManager::new();
            manager
                .add(&settings, backend.clone(), CopySources::default())
                .await
                .unwrap();
            manager.switch_to(&settings, "Fixture").await.unwrap();
            manager
                .set_runtime_info(
                    "Fixture",
                    RuntimeInfo {
                        os: Some("linux".into()),
                        ..Default::default()
                    },
                )
                .await;
            let rev = manager.get_active().await.connection_revision;
            let qr = QuickRun {
                id: "qr-race".into(),
                name: "TwoWay".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({
                    "app": {},
                    "rclone": { "path1": "drive:folder", "path2": "/target" }
                }),
            };
            settings
                .sub_settings(SUB_QUICK_RUNS)
                .unwrap()
                .set(&qr.id, &qr)
                .unwrap();
            let app = AppHandle::default();
            app.manage(settings);
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RuntimeTasks::default());
            app.manage(AutomationScheduler::new());
            app.manage(WatcherManager::new());
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));

            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = crate::utils::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                assert_eq!(read_request_path(&mut stream).await, "/operations/stat");
                if pause_at == "stat" {
                    entered_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    write_ok(stream, json!({"item": {"IsDir": true}})).await;
                    assert!(
                        tokio::time::timeout(Duration::from_millis(50), listener.accept())
                            .await
                            .is_err(),
                        "launch must abort before submitting job/batch when deleting"
                    );
                    return;
                }
                write_ok(stream, json!({"item": {"IsDir": true}})).await;

                let (mut stream, _) = listener.accept().await.unwrap();
                assert_eq!(read_request_path(&mut stream).await, "/job/batch");
                entered_tx.send(()).unwrap();
                release_rx.await.unwrap();
                write_ok(stream, json!({"jobid": 42})).await;

                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    match read_request_path(&mut stream).await.as_str() {
                        "/job/stopgroup" => {
                            write_ok(stream, json!({})).await;
                            break;
                        }
                        "/job/batch" => {
                            write_ok(
                                stream,
                                json!({"results": [{"finished": false}, {}, {"transferred": []}]}),
                            )
                            .await;
                        }
                        other => panic!("Unexpected RPC during Undo race: {other}"),
                    }
                }
            });

            let launch = crate::utils::spawn(start_quick_run_on_backend(
                app.clone(),
                backend,
                "qr-race".into(),
                None,
            ));
            entered_rx.await.unwrap();

            let deletion = crate::utils::spawn(delete_quick_run(
                app.clone(),
                "qr-race".into(),
                Some("Fixture".into()),
                None,
                Some(rev),
            ));
            let launches = app
                .state::<BackendManager>()
                .quick_run_launches_for("Fixture");
            tokio::time::timeout(Duration::from_secs(2), async {
                while !launches.is_deleting("qr-race") {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();

            release_tx.send(()).unwrap();
            let (launch_res, delete_res) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(launch, deletion)
            })
            .await
            .unwrap();
            delete_res.unwrap().unwrap();
            if pause_at == "stat" {
                assert!(launch_res.unwrap().is_err());
                assert!(
                    app.state::<BackendManager>()
                        .job_cache_for("Fixture")
                        .get_active_jobs()
                        .await
                        .is_empty()
                );
            } else {
                assert_eq!(launch_res.unwrap().unwrap().job_id, Some(42));
                assert!(
                    app.state::<BackendManager>()
                        .job_cache_for("Fixture")
                        .get_active_jobs()
                        .await
                        .is_empty()
                );
                assert_eq!(
                    app.state::<BackendManager>()
                        .job_cache_for("Fixture")
                        .get_job(42)
                        .await
                        .unwrap()
                        .status,
                    JobStatus::Stopped
                );
            }
            assert!(
                get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-race")
                    .unwrap()
                    .is_none()
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn profile_preview_expires_one_hour_after_successful_completion() {
        let app = AppHandle::default();
        app.manage(BackendManager::new());
        let manager = app.state::<BackendManager>();
        let backend = manager.get_active().await;
        let jobs = manager.job_cache_for(&backend.name);
        let previews = manager.preview_runs_for(&backend.name);
        let params = parse_common_config(
            &json!({"rclone": {"path1": "/local", "path2": "drive:folder"}}),
            &json!({"name": "drive"}),
        )
        .unwrap();
        let metadata = JobMetadata::new("drive", JobType::Bisync, vec![], "")
            .with_execute_id(Some("preview-long".into()));
        let now = chrono::Utc::now();
        jobs.add_job(JobCache::running_job(
            7,
            metadata,
            backend.name.clone(),
            None,
            now - chrono::Duration::hours(2),
        ))
        .await;
        {
            let mut previews = previews.lock().await;
            previews.profile_snapshots.insert(
                "snapshot".into(),
                BisyncProfilePreview {
                    completed_at: None,
                    backend_revision: backend.connection_revision.clone(),
                    remote_name: "drive".into(),
                    execute_id: "preview-long".into(),
                    job_id: 7,
                    payload: bisync_preview_payload(&params).unwrap(),
                },
            );
            prune_previews_at(&app, &mut previews, &jobs, Instant::now(), now).await;
            assert!(previews.profile_snapshots.contains_key("snapshot"));
        }
        assert!(
            validate_profile_preview(&app, &backend, "drive", "snapshot", &params, false)
                .await
                .is_err()
        );
        jobs.complete_job(7, true, None).await.unwrap();
        validate_profile_preview(&app, &backend, "drive", "snapshot", &params, false)
            .await
            .unwrap();
        let mut previews = previews.lock().await;
        let completed_at = jobs.get_job(7).await.unwrap().end_time.unwrap();
        assert_eq!(
            previews.profile_snapshots["snapshot"].completed_at,
            Some(completed_at)
        );
        let expires = completed_at + PROFILE_PREVIEW_TTL;
        prune_previews_at(
            &app,
            &mut previews,
            &jobs,
            Instant::now(),
            expires - chrono::Duration::milliseconds(1),
        )
        .await;
        assert!(previews.profile_snapshots.contains_key("snapshot"));
        prune_previews_at(&app, &mut previews, &jobs, Instant::now(), expires).await;
        assert!(!previews.profile_snapshots.contains_key("snapshot"));
    }

    #[tokio::test]
    async fn preview_recovery_uses_only_the_completed_execution_that_matches_the_temporary_run() {
        for cached_execution in ["preview-submitted", "another-execution"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend =
                Backend::new_remote("NAS", "127.0.0.1", listener.local_addr().unwrap().port());
            let (_directory, settings) = test_manager();
            let app = AppHandle::default();
            let manager = BackendManager::new();
            manager
                .add(&settings, backend.clone(), CopySources::default())
                .await
                .unwrap();
            let jobs = manager.job_cache_for("NAS");
            let previews = manager.preview_runs_for("NAS");
            app.manage(manager);
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));
            let preview = QuickRunPreview {
                backend_name: "NAS".into(),
                execute_id: "preview-submitted".into(),
                profile: false,
            };
            let record = QuickRun {
                id: "preview-draft".into(),
                name: "Preview".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({}),
            };
            previews.lock().await.active.insert(
                preview.execute_id.clone(),
                ActiveQuickRunPreview {
                    record: record.clone(),
                    backend,
                    profile: false,
                    start_submitted: true,
                    job_id: None,
                    created_at: Instant::now(),
                },
            );
            let metadata = JobMetadata::new("drive", JobType::Bisync, vec![], "")
                .with_starter(Some(Starter::quick_run(record.id.clone(), "Preview", None)))
                .with_execute_id(Some(cached_execution.into()));
            jobs.create_job(
                7,
                JobMetadata::from_group(&metadata.group_name()).unwrap(),
                "NAS".into(),
                None,
            )
            .await;
            jobs.complete_job(7, true, None).await.unwrap();
            if cached_execution == preview.execute_id {
                recover_quick_run_preview(app, record.id, preview.clone())
                    .await
                    .unwrap();
                assert!(
                    previews
                        .lock()
                        .await
                        .recovered
                        .contains_key(&preview.execute_id)
                );
                assert!(
                    tokio::time::timeout(Duration::from_millis(25), listener.accept())
                        .await
                        .is_err()
                );
            } else {
                let server = crate::utils::spawn(async move {
                    let finished: Vec<_> = (10..=17).collect();
                    reply_to_rc(
                        &listener,
                        "/job/list",
                        json!({}),
                        "200 OK",
                        json!({
                            "executeId": "new-engine", "runningIds": [], "finishedIds": finished,
                        }),
                    )
                    .await;
                    for id in (10..=17).rev() {
                        reply_to_rc(&listener, "/job/status", json!({"jobid": id}), "200 OK", json!({
                            "id": id, "executeId": "new-engine", "group": "unrelated", "finished": true,
                        })).await;
                    }
                });
                let recovery = recover_quick_run_preview(app, record.id, preview.clone());
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(2), recovery)
                        .await
                        .unwrap()
                        .unwrap_err(),
                    crate::localized_error!("backendErrors.job.lost")
                );
                assert!(
                    previews
                        .lock()
                        .await
                        .active
                        .contains_key(&preview.execute_id)
                );
                server.await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn delete_quick_run_rejects_backend_switch_during_wait_without_explicit_backend() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };

        let directory = TempDir::new().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("delete-switch-test", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<AppSettings>()
                .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                )
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                )
                .build()
                .unwrap();
        let manager = BackendManager::new();
        let primary = Backend::new_remote("Primary", "127.0.0.1", 55721);
        let secondary = Backend::new_remote("Secondary", "127.0.0.1", 55722);
        manager
            .add(&settings, primary, CopySources::default())
            .await
            .unwrap();
        manager
            .add(&settings, secondary, CopySources::default())
            .await
            .unwrap();
        let qr = QuickRun {
            id: "qr-shared".into(),
            name: "Shared".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({
                "app": {},
                "rclone": { "path1": "drive:folder", "path2": "/target" }
            }),
        };
        for name in ["Primary", "Secondary"] {
            manager.switch_to(&settings, name).await.unwrap();
            settings
                .sub_settings(SUB_QUICK_RUNS)
                .unwrap()
                .set(&qr.id, &qr)
                .unwrap();
        }
        manager.switch_to(&settings, "Primary").await.unwrap();

        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(AutomationsCache::new());
        app.manage(RuntimeTasks::default());
        app.manage(AutomationScheduler::new());
        app.manage(WatcherManager::new());

        let launches = app
            .state::<BackendManager>()
            .quick_run_launches_for("Primary");
        let in_flight = launches.begin_launch("qr-shared").unwrap();

        // Ordinary Flow delete passes neither backend_name nor backend_revision.
        let deletion = crate::utils::spawn(delete_quick_run(
            app.clone(),
            "qr-shared".into(),
            None,
            None,
            None,
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            while !launches.is_deleting("qr-shared") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        app.state::<BackendManager>()
            .switch_to(app.state::<AppSettingsManager>().inner(), "Secondary")
            .await
            .unwrap();
        drop(in_flight);

        let err = tokio::time::timeout(Duration::from_secs(2), deletion)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(err.contains("Backend selection changed"), "{err}");

        // Both backends keep their Quick Run with the shared ID.
        assert!(
            get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-shared")
                .unwrap()
                .is_some()
        );
        app.state::<BackendManager>()
            .switch_to(app.state::<AppSettingsManager>().inner(), "Primary")
            .await
            .unwrap();
        assert!(
            get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-shared")
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn delete_quick_run_resolves_unconfirmed_in_flight_launch_against_rclone() {
        use crate::rclone::backend::runtime::RuntimeInfo;
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };
        use tokio::sync::oneshot;

        async fn read_request(stream: &mut tokio::net::TcpStream) -> (String, serde_json::Value) {
            let mut request = Vec::new();
            let (body_start, content_length, path) = loop {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..index]);
                    let path = headers.split_whitespace().nth(1).unwrap().to_owned();
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (index + 4, length, path);
                }
            };
            while request.len() < body_start + content_length {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            }
            let body = if content_length == 0 {
                json!({})
            } else {
                serde_json::from_slice(&request[body_start..body_start + content_length]).unwrap()
            };
            (path, body)
        }

        async fn write_ok(mut stream: tokio::net::TcpStream, body: serde_json::Value) {
            let reply = body.to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                        reply.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }

        for scenario in [
            "unreachable",
            "empty-list",
            "finished-history",
            "unrelated-job",
            "partial-match",
            "all-confirmed",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Fixture",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let directory = TempDir::new().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("unconfirmed-launch-undo", "1.0.0")
                    .with_config_dir(directory.path())
                    .with_schema::<AppSettings>()
                    .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("backend").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                    )
                    .build()
                    .unwrap();
            let manager = BackendManager::new();
            manager
                .add(&settings, backend.clone(), CopySources::default())
                .await
                .unwrap();
            manager.switch_to(&settings, "Fixture").await.unwrap();
            manager
                .set_runtime_info(
                    "Fixture",
                    RuntimeInfo {
                        os: Some("linux".into()),
                        ..Default::default()
                    },
                )
                .await;
            let rev = manager.get_active().await.connection_revision;
            let qr = QuickRun {
                id: "qr-lost".into(),
                name: "TwoWay".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({
                    "app": {},
                    "rclone": { "path1": "drive:folder", "path2": "/target" }
                }),
            };
            settings
                .sub_settings(SUB_QUICK_RUNS)
                .unwrap()
                .set(&qr.id, &qr)
                .unwrap();
            let app = AppHandle::default();
            app.manage(settings);
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RuntimeTasks::default());
            app.manage(AutomationScheduler::new());
            app.manage(WatcherManager::new());
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));

            if scenario == "partial-match" {
                app.state::<BackendManager>()
                    .quick_run_launches_for("Fixture")
                    .record_unconfirmed("qr-lost", "exec-still-unknown");
            }

            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let server = crate::utils::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, _) = read_request(&mut stream).await;
                assert_eq!(path, "/operations/stat");
                write_ok(stream, json!({"item": {"IsDir": true}})).await;

                // Accept job/batch, wait for deletion to begin, then drop the TCP connection
                // without replying so rclone has started job 42 while JobCache never saw it.
                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, body) = read_request(&mut stream).await;
                assert_eq!(path, "/job/batch");
                let group = body["_group"].as_str().unwrap().to_owned();
                entered_tx.send(()).unwrap();
                release_rx.await.unwrap();
                drop(stream);

                match scenario {
                    "unreachable" => {
                        drop(listener);
                        return;
                    }
                    "empty-list" => {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let (path, _) = read_request(&mut stream).await;
                        assert_eq!(path, "/job/list");
                        write_ok(
                            stream,
                            json!({"executeId": "eng-1", "runningIds": [], "finishedIds": []}),
                        )
                        .await;
                        return;
                    }
                    "finished-history" => {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let (path, _) = read_request(&mut stream).await;
                        assert_eq!(path, "/job/list");
                        write_ok(stream, json!({
                            "executeId": "eng-1", "runningIds": [], "finishedIds": (1..=64).collect::<Vec<_>>(),
                        })).await;
                        for id in (57..=64).rev() {
                            reply_to_rc(&listener, "/job/status", json!({"jobid": id}), "200 OK", json!({
                                "id": id, "executeId": "eng-1", "group": "unrelated", "finished": true,
                            })).await;
                        }
                        assert!(
                            tokio::time::timeout(Duration::from_millis(25), listener.accept())
                                .await
                                .is_err()
                        );
                        return;
                    }
                    "unrelated-job" => {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let (path, _) = read_request(&mut stream).await;
                        assert_eq!(path, "/job/list");
                        write_ok(
                            stream,
                            json!({"executeId": "eng-1", "runningIds": [99], "finishedIds": []}),
                        )
                        .await;

                        let (mut stream, _) = listener.accept().await.unwrap();
                        let (path, _) = read_request(&mut stream).await;
                        assert_eq!(path, "/job/batch");
                        let unrelated_group = group.replace("exec-lost", "exec-unrelated");
                        write_ok(
                            stream,
                            json!({
                                "results": [{
                                    "id": 99,
                                    "executeId": "eng-1",
                                    "group": unrelated_group,
                                    "finished": false
                                }]
                            }),
                        )
                        .await;
                        return;
                    }
                    "partial-match" | "all-confirmed" => {}
                    _ => unreachable!(),
                }

                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, _) = read_request(&mut stream).await;
                assert_eq!(path, "/job/list");
                write_ok(
                    stream,
                    json!({"executeId": "eng-1", "runningIds": [42], "finishedIds": []}),
                )
                .await;

                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, _) = read_request(&mut stream).await;
                assert_eq!(path, "/job/batch");
                write_ok(
                    stream,
                    json!({
                        "results": [{
                            "id": 42,
                            "executeId": "eng-1",
                            "group": group,
                            "finished": false
                        }]
                    }),
                )
                .await;

                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, body) = read_request(&mut stream).await;
                assert_eq!(path, "/job/stopgroup");
                assert_eq!(body["group"], group);
                write_ok(stream, json!({})).await;

                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, body) = read_request(&mut stream).await;
                assert_eq!(path, "/job/status");
                assert_eq!(body["jobid"], 42);
                write_ok(
                    stream,
                    json!({
                        "id": 42,
                        "executeId": "eng-1",
                        "group": group,
                        "finished": true
                    }),
                )
                .await;
            });

            let launch = crate::utils::spawn(start_quick_run_on_backend(
                app.clone(),
                backend,
                "qr-lost".into(),
                Some("exec-lost".into()),
            ));
            entered_rx.await.unwrap();

            let deletion = crate::utils::spawn(delete_quick_run(
                app.clone(),
                "qr-lost".into(),
                Some("Fixture".into()),
                None,
                Some(rev),
            ));
            let launches = app
                .state::<BackendManager>()
                .quick_run_launches_for("Fixture");
            tokio::time::timeout(Duration::from_secs(2), async {
                while !launches.is_deleting("qr-lost") {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();

            release_tx.send(()).unwrap();
            let (launch_res, delete_res) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(launch, deletion)
            })
            .await
            .unwrap();
            assert!(launch_res.unwrap().is_err());

            if scenario == "all-confirmed" {
                delete_res.unwrap().unwrap();
                assert!(
                    get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-lost")
                        .unwrap()
                        .is_none()
                );
                assert!(launches.unconfirmed_for("qr-lost").is_empty());
            } else {
                assert_eq!(
                    delete_res.unwrap().unwrap_err(),
                    crate::localized_error!("backendErrors.job.lost"),
                    "{scenario}"
                );
                assert!(
                    get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-lost")
                        .unwrap()
                        .is_some(),
                    "{scenario}"
                );
                let remaining = launches.unconfirmed_for("qr-lost");
                if scenario == "partial-match" {
                    assert!(!remaining.contains("exec-lost"));
                    assert!(remaining.contains("exec-still-unknown"));
                } else {
                    assert!(remaining.contains("exec-lost"), "{scenario}");
                }
            }
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn prune_previews_preserves_cache_deleted_or_unconfirmed_live_job_for_targeted_stop() {
        let original_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replacement_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let original_backend = Backend::new_remote(
            "Fixture",
            "127.0.0.1",
            original_listener.local_addr().unwrap().port(),
        );
        let directory = TempDir::new().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("preview-evicted-test", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<AppSettings>()
                .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                )
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                )
                .build()
                .unwrap();
        let manager = BackendManager::new();
        manager
            .add(&settings, original_backend.clone(), CopySources::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "Fixture").await.unwrap();
        let backend_rev = manager.get_active().await.connection_revision;

        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(RcloneState::new(
            reqwest::Client::new(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        let input = QuickRunInput {
            id: None,
            name: "Preview".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({
                "rclone": {"path1": "/local", "path2": "drive:folder", "dry_run": true}
            }),
        };
        let evicted_preview = QuickRunPreview {
            backend_name: "Fixture".into(),
            execute_id: "preview-evicted".into(),
            profile: false,
        };
        let failed_preview = QuickRunPreview {
            backend_name: "Fixture".into(),
            execute_id: "preview-failed-live".into(),
            profile: false,
        };
        let created_evicted = create_quick_run(
            app.clone(),
            input.clone(),
            Some("Fixture".into()),
            Some(true),
            Some(evicted_preview.clone()),
            Some(backend_rev.clone()),
            None,
        )
        .await
        .unwrap();
        let created_failed = create_quick_run(
            app.clone(),
            input,
            Some("Fixture".into()),
            Some(true),
            Some(failed_preview.clone()),
            Some(backend_rev),
            None,
        )
        .await
        .unwrap();

        let jobs = app.state::<BackendManager>().job_cache_for("Fixture");
        let mut evicted_meta = JobMetadata::new(
            "drive",
            JobType::Bisync,
            vec!["/local".into()],
            "drive:folder",
        )
        .with_starter(Some(Starter::quick_run(
            created_evicted.quick_run.id.clone(),
            "Preview",
            None,
        )))
        .with_execute_id(Some(evicted_preview.execute_id.clone()));
        evicted_meta.prepare_execution();
        let evicted_group = evicted_meta.group_name();
        jobs.create_job(10, evicted_meta, "Fixture".into(), None)
            .await;

        let mut failed_meta = JobMetadata::new(
            "drive",
            JobType::Bisync,
            vec!["/local".into()],
            "drive:folder",
        )
        .with_starter(Some(Starter::quick_run(
            created_failed.quick_run.id.clone(),
            "Preview",
            None,
        )))
        .with_execute_id(Some(failed_preview.execute_id.clone()));
        failed_meta.prepare_execution();
        let failed_group = failed_meta.group_name();
        jobs.create_job(12, failed_meta, "Fixture".into(), None)
            .await;
        // Simulate a monitoring failure while rclone is still running the job.
        jobs.complete_job(12, false, Some("monitoringFailed".into()))
            .await
            .unwrap();
        // Simulate deleting a still-running job from JobCache.
        jobs.delete_job(10, None).await.unwrap();

        let previews = app.state::<BackendManager>().preview_runs_for("Fixture");
        {
            let mut guard = previews.lock().await;
            let evicted = guard.active.get_mut(&evicted_preview.execute_id).unwrap();
            evicted.start_submitted = true;
            evicted.job_id = Some(10);
            let failed = guard.active.get_mut(&failed_preview.execute_id).unwrap();
            failed.start_submitted = true;
            failed.job_id = Some(12);
        }

        // Point the backend configuration at a different server so stopping must use the
        // original connection snapshot preserved inside `previews.active`.
        app.state::<BackendManager>()
            .update(
                "Fixture",
                Backend {
                    port: replacement_listener.local_addr().unwrap().port(),
                    ..original_backend
                },
            )
            .await
            .unwrap();

        let evicted_group_server = evicted_group.clone();
        let failed_group_server = failed_group.clone();
        let server = crate::utils::spawn(async move {
            // 1. Two status probes from `prune_previews_at` (HashMap order is arbitrary).
            for _ in 0..2 {
                let (mut stream, _) = original_listener.accept().await.unwrap();
                let mut request = Vec::new();
                let (body_start, content_length) = loop {
                    assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                    if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..index]);
                        assert_eq!(headers.split_whitespace().nth(1), Some("/job/status"));
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        break (index + 4, length);
                    }
                };
                while request.len() < body_start + content_length {
                    assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                }
                let body: serde_json::Value =
                    serde_json::from_slice(&request[body_start..body_start + content_length])
                        .unwrap();
                let reply = match body["jobid"].as_u64() {
                    Some(10) => json!({
                        "id": 10,
                        "group": evicted_group_server,
                        "finished": false
                    }),
                    Some(12) => json!({
                        "id": 12,
                        "group": failed_group_server,
                        "finished": false
                    }),
                    other => panic!("Unexpected jobid probe: {other:?}"),
                }
                .to_string();
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                            reply.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }

            // 2. Targeted stop of the cache-deleted preview via its preserved backend snapshot.
            reply_to_rc(
                &original_listener,
                "/job/status",
                json!({"jobid": 10}),
                "200 OK",
                json!({
                    "id": 10,
                    "group": evicted_group_server,
                    "finished": false
                }),
            )
            .await;
            reply_to_rc(
                &original_listener,
                "/job/stopgroup",
                json!({"group": evicted_group_server}),
                "200 OK",
                json!({}),
            )
            .await;
            reply_to_rc(
                &original_listener,
                "/job/status",
                json!({"jobid": 10}),
                "200 OK",
                json!({
                    "id": 10,
                    "executeId": "eng-1",
                    "group": evicted_group_server,
                    "finished": true
                }),
            )
            .await;

            // 3. Once rclone confirms job 12 finished, the next prune removes it.
            reply_to_rc(
                &original_listener,
                "/job/status",
                json!({"jobid": 12}),
                "200 OK",
                json!({
                    "id": 12,
                    "group": failed_group_server,
                    "finished": true
                }),
            )
            .await;
        });

        let after_finished = Instant::now() + FINISHED_PREVIEW_TTL + Duration::from_secs(1);
        let after_finished_utc = chrono::Utc::now()
            + chrono::Duration::from_std(FINISHED_PREVIEW_TTL + Duration::from_secs(1)).unwrap();
        {
            let mut guard = previews.lock().await;
            prune_previews_at(&app, &mut guard, &jobs, after_finished, after_finished_utc).await;
            assert!(guard.active.contains_key(&evicted_preview.execute_id));
            assert!(guard.active.contains_key(&failed_preview.execute_id));
        }

        tokio::time::timeout(
            Duration::from_secs(5),
            stop_quick_run(
                app.clone(),
                created_evicted.quick_run.id,
                Some(10),
                Some("Fixture".into()),
                Some(evicted_preview.execute_id.clone()),
                Some(true),
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !previews
                .lock()
                .await
                .active
                .contains_key(&evicted_preview.execute_id)
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(25), replacement_listener.accept())
                .await
                .is_err()
        );

        {
            let mut guard = previews.lock().await;
            prune_previews_at(&app, &mut guard, &jobs, after_finished, after_finished_utc).await;
            assert!(!guard.active.contains_key(&failed_preview.execute_id));
            assert!(guard.recovered.contains_key(&failed_preview.execute_id));
        }
        server.await.unwrap();

        // Late recovery for the TTL-pruned finished preview succeeds idempotently even with empty
        // rclone history, while wrong IDs and foreign executeIds remain rejected.
        for _ in 0..2 {
            assert_eq!(
                recover_quick_run_preview(
                    app.clone(),
                    created_failed.quick_run.id.clone(),
                    failed_preview.clone(),
                )
                .await
                .unwrap(),
                None
            );
        }
        let lost = crate::localized_error!("backendErrors.job.lost");
        assert_eq!(
            recover_quick_run_preview(
                app.clone(),
                "preview-wrong-id".into(),
                failed_preview.clone(),
            )
            .await
            .unwrap_err(),
            lost
        );
        assert_eq!(
            recover_quick_run_preview(
                app.clone(),
                created_failed.quick_run.id.clone(),
                QuickRunPreview {
                    backend_name: "Fixture".into(),
                    execute_id: "preview-foreign-exec".into(),
                    profile: false,
                },
            )
            .await
            .unwrap_err(),
            lost
        );
        let replacement_server = crate::utils::spawn(async move {
            reply_to_rc(
                &replacement_listener,
                "/job/list",
                json!({}),
                "200 OK",
                json!({"executeId": "eng-2", "runningIds": [], "finishedIds": []}),
            )
            .await;
        });
        assert_eq!(
            recover_quick_run_preview(
                app,
                "preview-unknown-id".into(),
                QuickRunPreview {
                    backend_name: "Fixture".into(),
                    execute_id: "preview-unknown-exec".into(),
                    profile: false,
                },
            )
            .await
            .unwrap_err(),
            lost
        );
        replacement_server.await.unwrap();
    }

    #[tokio::test]
    async fn stop_resync_execution_clears_unconfirmed_quick_run_for_subsequent_and_retried_undo() {
        use crate::rclone::backend::runtime::RuntimeInfo;
        use crate::rclone::commands::job::stop_resync_execution;
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };
        use crate::utils::types::remotes::BisyncResyncMode;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = Backend::new_remote(
            "Fixture",
            "127.0.0.1",
            listener.local_addr().unwrap().port(),
        );
        let directory = TempDir::new().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("undo-resync-handoff", "1.0.0")
                .with_config_dir(directory.path())
                .with_schema::<AppSettings>()
                .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                )
                .with_sub_settings(
                    rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                )
                .build()
                .unwrap();
        let manager = BackendManager::new();
        manager
            .add(&settings, backend, CopySources::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "Fixture").await.unwrap();
        manager
            .set_runtime_info(
                "Fixture",
                RuntimeInfo {
                    os: Some("linux".into()),
                    ..Default::default()
                },
            )
            .await;
        let rev = manager.get_active().await.connection_revision;
        let qr = QuickRun {
            id: "qr-resync-undo".into(),
            name: "TwoWay".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({
                "app": {},
                "rclone": { "path1": "drive:folder", "path2": "/target" }
            }),
        };
        settings
            .sub_settings(SUB_QUICK_RUNS)
            .unwrap()
            .set(&qr.id, &qr)
            .unwrap();

        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(AutomationsCache::new());
        app.manage(RuntimeTasks::default());
        app.manage(AutomationScheduler::new());
        app.manage(WatcherManager::new());
        app.manage(RcloneState::new(
            reqwest::Client::new(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        let server = crate::utils::spawn(async move {
            // 1. Initial Resync loses its response after rclone accepts job/batch.
            reply_to_rc(
                &listener,
                "/operations/stat",
                json!({"fs": "drive:", "remote": "folder"}),
                "200 OK",
                json!({"item": {"IsDir": true}}),
            )
            .await;

            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let (body_start, content_length) = loop {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
                if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..index]);
                    assert_eq!(headers.split_whitespace().nth(1), Some("/job/batch"));
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (index + 4, length);
                }
            };
            while request.len() < body_start + content_length {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            }
            let body: serde_json::Value =
                serde_json::from_slice(&request[body_start..body_start + content_length]).unwrap();
            let group = body["_group"].as_str().unwrap().to_owned();
            drop(stream);

            // 2. Empty history with start_confirmed=true must still NOT clear unconfirmed.
            reply_to_rc(
                &listener,
                "/job/list",
                json!({}),
                "200 OK",
                json!({"executeId": "eng-1", "runningIds": [], "finishedIds": []}),
            )
            .await;

            // 3. Real Undo step 1 discovers job 42 and confirms it stopped.
            reply_to_rc(
                &listener,
                "/job/list",
                json!({}),
                "200 OK",
                json!({"executeId": "eng-1", "runningIds": [42], "finishedIds": []}),
            )
            .await;
            reply_to_rc(
                &listener,
                "/job/batch",
                json!({"inputs": [{"_path": "job/status", "jobid": 42}]}),
                "200 OK",
                json!({
                    "results": [{
                        "id": 42,
                        "executeId": "eng-1",
                        "group": group,
                        "finished": false
                    }]
                }),
            )
            .await;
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
                json!({"jobid": 42}),
                "200 OK",
                json!({
                    "id": 42,
                    "executeId": "eng-1",
                    "group": group,
                    "finished": true
                }),
            )
            .await;

            // Subsequent retried stop_resync_execution, stop_quick_run, and delete_quick_run
            // must succeed without requiring job 42 to still be in rclone's history.
            assert!(
                tokio::time::timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        });

        let err = start_quick_run(
            app.clone(),
            "qr-resync-undo".into(),
            Some(BisyncResyncOptions {
                backend_name: "Fixture".into(),
                backend_revision: rev.clone(),
                path1: "drive:folder".into(),
                path2: "/target".into(),
                dry_run: false,
                mode: Some(BisyncResyncMode::Path1),
            }),
            None,
            Some("wizard-resync-lost".into()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            crate::localized_error!("backendErrors.job.startUnconfirmed")
        );

        let launches = app
            .state::<BackendManager>()
            .quick_run_launches_for("Fixture");
        assert!(launches.is_unconfirmed("qr-resync-undo", "wizard-resync-lost"));

        let starter = Starter::quick_run("qr-resync-undo", "TwoWay", None);
        // `start_confirmed: true` must not bypass a recorded unconfirmed start.
        assert_eq!(
            stop_resync_execution(
                app.clone(),
                "Fixture".into(),
                rev.clone(),
                "wizard-resync-lost".into(),
                "drive".into(),
                starter.clone(),
                true,
            )
            .await
            .unwrap_err(),
            crate::localized_error!("backendErrors.job.lost")
        );
        assert!(launches.is_unconfirmed("qr-resync-undo", "wizard-resync-lost"));

        stop_resync_execution(
            app.clone(),
            "Fixture".into(),
            rev.clone(),
            "wizard-resync-lost".into(),
            "drive".into(),
            starter.clone(),
            false,
        )
        .await
        .unwrap();
        assert!(!launches.is_unconfirmed("qr-resync-undo", "wizard-resync-lost"));
        assert!(launches.is_stop_confirmed("qr-resync-undo", "wizard-resync-lost"));

        stop_resync_execution(
            app.clone(),
            "Fixture".into(),
            rev.clone(),
            "wizard-resync-lost".into(),
            "drive".into(),
            starter,
            false,
        )
        .await
        .unwrap();

        stop_quick_run(
            app.clone(),
            "qr-resync-undo".into(),
            None,
            Some("Fixture".into()),
            None,
            None,
            Some(rev.clone()),
        )
        .await
        .unwrap();
        delete_quick_run(
            app.clone(),
            "qr-resync-undo".into(),
            Some("Fixture".into()),
            None,
            Some(rev),
        )
        .await
        .unwrap();
        assert!(
            get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-resync-undo")
                .unwrap()
                .is_none()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn partial_stop_error_preserves_confirmed_execution_for_retry_after_history_eviction() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };

        for fail_first in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Fixture",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let directory = TempDir::new().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("partial-stop-error", "1.0.0")
                    .with_config_dir(directory.path())
                    .with_schema::<AppSettings>()
                    .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("backend").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                    )
                    .build()
                    .unwrap();
            let manager = BackendManager::new();
            manager
                .add(&settings, backend, CopySources::default())
                .await
                .unwrap();
            manager.switch_to(&settings, "Fixture").await.unwrap();
            let rev = manager.get_active().await.connection_revision;
            let qr = QuickRun {
                id: "qr-partial-stop".into(),
                name: "TwoWay".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({
                    "app": {},
                    "rclone": { "path1": "drive:folder", "path2": "/target" }
                }),
            };
            settings
                .sub_settings(SUB_QUICK_RUNS)
                .unwrap()
                .set(&qr.id, &qr)
                .unwrap();

            let app = AppHandle::default();
            app.manage(settings);
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RuntimeTasks::default());
            app.manage(AutomationScheduler::new());
            app.manage(WatcherManager::new());
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));

            let launches = app
                .state::<BackendManager>()
                .quick_run_launches_for("Fixture");
            launches.record_unconfirmed("qr-partial-stop", "exec-a");
            launches.record_unconfirmed("qr-partial-stop", "exec-b");

            let mut meta_a = JobMetadata::new("drive", JobType::Bisync, vec![], "")
                .with_starter(Some(Starter::quick_run("qr-partial-stop", "TwoWay", None)))
                .with_execute_id(Some("exec-a".into()));
            meta_a.prepare_execution();
            let group_a = meta_a.group_name();

            let mut meta_b = JobMetadata::new("drive", JobType::Bisync, vec![], "")
                .with_starter(Some(Starter::quick_run("qr-partial-stop", "TwoWay", None)))
                .with_execute_id(Some("exec-b".into()));
            meta_b.prepare_execution();
            let group_b = meta_b.group_name();

            let (failed_id, failed_exec, failed_group, confirmed_exec) = if fail_first {
                (41, "exec-a", group_a.clone(), "exec-b")
            } else {
                (42, "exec-b", group_b.clone(), "exec-a")
            };

            let server = crate::utils::spawn(async move {
                reply_to_rc(
                    &listener,
                    "/job/list",
                    json!({}),
                    "200 OK",
                    json!({"executeId": "eng-1", "runningIds": [41, 42], "finishedIds": []}),
                )
                .await;
                reply_to_rc(
                    &listener,
                    "/job/batch",
                    json!({
                        "inputs": [
                            {"_path": "job/status", "jobid": 41},
                            {"_path": "job/status", "jobid": 42}
                        ]
                    }),
                    "200 OK",
                    json!({
                        "results": [
                            {
                                "id": 41,
                                "executeId": "eng-1",
                                "group": group_a,
                                "finished": false
                            },
                            {
                                "id": 42,
                                "executeId": "eng-1",
                                "group": group_b,
                                "finished": false
                            }
                        ]
                    }),
                )
                .await;
                if fail_first {
                    reply_to_rc(
                        &listener,
                        "/job/stopgroup",
                        json!({"group": group_a}),
                        "500 Internal Server Error",
                        json!({"error": "temporary stop failure"}),
                    )
                    .await;
                    reply_to_rc(
                        &listener,
                        "/job/stopgroup",
                        json!({"group": group_b}),
                        "200 OK",
                        json!({}),
                    )
                    .await;
                    reply_to_rc(
                        &listener,
                        "/job/status",
                        json!({"jobid": 42}),
                        "200 OK",
                        json!({
                            "id": 42,
                            "executeId": "eng-1",
                            "group": group_b,
                            "finished": true
                        }),
                    )
                    .await;
                } else {
                    reply_to_rc(
                        &listener,
                        "/job/stopgroup",
                        json!({"group": group_a}),
                        "200 OK",
                        json!({}),
                    )
                    .await;
                    reply_to_rc(
                        &listener,
                        "/job/status",
                        json!({"jobid": 41}),
                        "200 OK",
                        json!({
                            "id": 41,
                            "executeId": "eng-1",
                            "group": group_a,
                            "finished": true
                        }),
                    )
                    .await;
                    reply_to_rc(
                        &listener,
                        "/job/stopgroup",
                        json!({"group": group_b}),
                        "500 Internal Server Error",
                        json!({"error": "temporary stop failure"}),
                    )
                    .await;
                }

                // On retry, the already-confirmed job is absent from rclone's job history.
                reply_to_rc(
                    &listener,
                    "/job/list",
                    json!({}),
                    "200 OK",
                    json!({"executeId": "eng-1", "runningIds": [failed_id], "finishedIds": []}),
                )
                .await;
                reply_to_rc(
                    &listener,
                    "/job/batch",
                    json!({"inputs": [{"_path": "job/status", "jobid": failed_id}]}),
                    "200 OK",
                    json!({
                        "results": [{
                            "id": failed_id,
                            "executeId": "eng-1",
                            "group": failed_group,
                            "finished": false
                        }]
                    }),
                )
                .await;
                reply_to_rc(
                    &listener,
                    "/job/stopgroup",
                    json!({"group": failed_group}),
                    "200 OK",
                    json!({}),
                )
                .await;
                reply_to_rc(
                    &listener,
                    "/job/status",
                    json!({"jobid": failed_id}),
                    "200 OK",
                    json!({
                        "id": failed_id,
                        "executeId": "eng-1",
                        "group": failed_group,
                        "finished": true
                    }),
                )
                .await;
            });

            let err = delete_quick_run(
                app.clone(),
                "qr-partial-stop".into(),
                Some("Fixture".into()),
                None,
                Some(rev.clone()),
            )
            .await
            .unwrap_err();
            assert_eq!(err, crate::localized_error!("backendErrors.job.lost"));
            assert!(
                get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-partial-stop")
                    .unwrap()
                    .is_some()
            );
            let remaining = launches.unconfirmed_for("qr-partial-stop");
            assert!(
                !remaining.contains(confirmed_exec),
                "fail_first={fail_first}"
            );
            assert!(remaining.contains(failed_exec), "fail_first={fail_first}");

            delete_quick_run(
                app.clone(),
                "qr-partial-stop".into(),
                Some("Fixture".into()),
                None,
                Some(rev),
            )
            .await
            .unwrap();
            assert!(launches.unconfirmed_for("qr-partial-stop").is_empty());
            assert!(
                get_quick_run(app.state::<AppSettingsManager>().inner(), "qr-partial-stop")
                    .unwrap()
                    .is_none()
            );
            server.await.unwrap();
        }
    }
}
