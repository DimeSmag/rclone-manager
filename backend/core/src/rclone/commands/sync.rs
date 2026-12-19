use std::collections::HashMap;

use crate::context::AppHandle;
use futures::future::join_all;
use serde_json::{Map, Value, json};

use crate::rclone::backend::{routing_transport::RoutingTransport, types::Backend};
use crate::rclone::endpoints::operations;
use crate::utils::json_helpers::{build_full_path, take_bisync_mode};
use crate::utils::types::jobs::JobType;
use crate::utils::types::origin::Origin;
use crate::utils::types::remotes::OperationType;
use crate::utils::types::remotes::{BisyncResyncOptions, ProfileParams};
use crate::utils::types::starter::Starter;

use super::common::{
    CommonConfigParams, ResolvedProfile, backend_os, connect_path, is_directory, parse_fs,
    remote_connections, split_file_path,
};
use super::index::{move_index_options, narrow_to_changes};
use super::job::{JobMetadata, SubmitJobOptions};
use super::job_chain::{ChainJob, ChainMode, run_chain};

/// The names a dry run was saved under before `dry_run`, rclone's own name for it.
const LEGACY_DRY_RUN: [&str; 2] = ["dryRun", "DryRun"];

/// Renames a dry run saved under an older name in `options` to `dry_run`; a `dry_run` already
/// there wins.
pub(crate) fn normalize_dry_run(options: &mut Map<String, Value>) {
    for legacy in LEGACY_DRY_RUN {
        if let Some(value) = options.remove(legacy) {
            options.entry("dry_run").or_insert(value);
        }
    }
}

/// The dry run a set of options (read with `get`) asks for, under any name it was saved under.
fn dry_run_in<'a>(get: impl Fn(&str) -> Option<&'a Value>) -> Option<bool> {
    ["dry_run", "dryRun", "DryRun"]
        .into_iter()
        .find_map(&get)
        .or_else(|| get("_config").and_then(|config| config.get("DryRun")))
        .and_then(Value::as_bool)
}

/// Whether a profile runs as a dry run. Bisync keeps it with its own options; the others with
/// the backend options (rclone's global flags), then their own.
#[must_use]
pub fn lookup_dry_run(
    rclone_config: &Value,
    backend_options: Option<&HashMap<String, Value>>,
    transfer_type: OperationType,
) -> bool {
    let own = dry_run_in(|key| rclone_config.get(key));
    if transfer_type == OperationType::Bisync {
        return own.unwrap_or(false);
    }
    backend_options
        .and_then(|options| dry_run_in(|key| options.get(key)))
        .or(own)
        .unwrap_or(false)
}

/// The path inside a remote. A named remote has no leading slash; a local path keeps its own.
fn relative_to_remote(fs: &str, remote: String) -> String {
    if fs.ends_with(':') {
        remote.trim_start_matches('/').to_string()
    } else {
        remote
    }
}

/// What a Delete removes, saved as `deleteMode` in the operation's options. Without it a
/// Delete removes the files and keeps the folders, as it always did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeleteMode {
    /// `operations/delete`: the files, obeying the filters.
    Files,
    /// `operations/delete`, then `operations/rmdirs`: the files, then every folder left empty.
    FilesAndEmptyFolders,
    /// `operations/purge`: the folder with everything in it, whatever the filters say.
    Purge,
    /// `operations/rmdirs`: the empty folders only.
    EmptyFolders,
}

impl DeleteMode {
    fn from_config(config: &Value) -> Result<Self, String> {
        match config.get("deleteMode").and_then(Value::as_str) {
            None | Some("" | "files") => Ok(Self::Files),
            Some("filesAndEmptyFolders") => Ok(Self::FilesAndEmptyFolders),
            Some("purge") => Ok(Self::Purge),
            Some("emptyFolders") => Ok(Self::EmptyFolders),
            Some(_) => Err(invalid_option("deleteMode")),
        }
    }

    /// `rmdirs` counts a folder that holds only files the filters exclude as empty and then
    /// fails to remove it, and `purge` ignores them: neither is given the filters.
    fn takes_filters(self) -> bool {
        matches!(self, Self::Files | Self::FilesAndEmptyFolders)
    }
}

/// Unified parameter structure for all transfer operations
#[derive(Debug, Clone)]
pub struct GenericTransferParams {
    pub source: String,
    pub dest: String,
    pub rclone_config: Value,
    pub filter_options: Option<HashMap<String, Value>>,
    pub backend_options: Option<HashMap<String, Value>>,
    pub runtime_remote_options: Option<HashMap<String, Value>>,
    pub transfer_type: OperationType,
    pub is_dir: bool,
    pub dry_run: Option<bool>,
    pub resync: Option<BisyncResyncOptions>,
}

fn resolve_bisync_resync_mode(
    config: &mut Value,
    resync: Option<&BisyncResyncOptions>,
) -> Result<Option<Value>, String> {
    crate::utils::json_helpers::normalize_bisync_config(config);
    let Some(options) = config.as_object_mut() else {
        return Ok(None);
    };
    let saved_mode = options.remove("resyncMode");
    let Some(resync) = resync else {
        return Ok(None);
    };
    if let Some(mode) = resync.mode {
        return Ok(Some(json!(mode)));
    }
    match saved_mode {
        None => Ok(None),
        Some(Value::String(mode)) if matches!(mode.as_str(), "" | "none") => Ok(None),
        Some(mode) => Ok(Some(json!(
            serde_json::from_value::<crate::utils::types::remotes::BisyncResyncMode>(mode)
                .map_err(|_| invalid_option("resyncMode"))?
        ))),
    }
}

impl GenericTransferParams {
    /// Resolves the effective dry_run flag. An explicit override on the params
    /// takes precedence; otherwise auto-detects from configs.
    #[must_use]
    pub fn resolve_dry_run(&self) -> bool {
        if let Some(explicit) = self.dry_run {
            return explicit;
        }
        lookup_dry_run(
            &self.rclone_config,
            self.backend_options.as_ref(),
            self.transfer_type,
        )
    }

    pub fn to_rclone_body(&self, windows: bool) -> Result<Value, String> {
        let mut config = self.rclone_config.clone();
        let resync_mode = if self.transfer_type == OperationType::Bisync {
            resolve_bisync_resync_mode(&mut config, self.resync.as_ref())?
        } else if self.resync.is_some() {
            return Err(invalid_option("resync"));
        } else {
            None
        };
        let mut builder =
            crate::rclone::commands::common::RclonePayloadBuilder::from_rclone_config(&config);

        let is_dry_run = self.resolve_dry_run();
        let mut backend_opts = self.backend_options.clone();
        let body = builder.as_map_mut();
        for key in ["dry_run", "dryRun", "DryRun"] {
            body.remove(key);
            if let Some(config) = body.get_mut("_config").and_then(Value::as_object_mut) {
                config.remove(key);
            }
            if let Some(options) = backend_opts.as_mut() {
                options.remove(key);
            }
        }
        if is_dry_run || self.dry_run.is_some() {
            builder.insert("dry_run", json!(is_dry_run));
        }

        let delete_mode = if self.transfer_type == OperationType::Delete {
            builder.as_map_mut().remove("deleteMode");
            DeleteMode::from_config(&self.rclone_config)?
        } else {
            DeleteMode::Files
        };

        match self.transfer_type {
            OperationType::Delete if self.is_dir => {
                builder.insert("fs", self.source.clone());
                match delete_mode {
                    // Delete takes the complete filesystem root, not a separate remote path.
                    // Unlike purge it obeys filters and leaves directories in place.
                    DeleteMode::Files | DeleteMode::FilesAndEmptyFolders => {
                        builder.insert("_path", operations::DELETE);
                    }
                    DeleteMode::Purge => {
                        builder.insert("remote", "");
                        builder.insert("_path", operations::PURGE);
                    }
                    DeleteMode::EmptyFolders => {
                        builder.insert("remote", "");
                        builder.insert("leaveRoot", true);
                        builder.insert("_path", operations::RMDIRS);
                    }
                }
            }
            OperationType::Delete if delete_mode == DeleteMode::EmptyFolders => {
                return Err(crate::localized_error!(
                    "backendErrors.operations.directoriesOnly",
                    "operation" => "Delete",
                    "source" => &self.source
                ));
            }
            OperationType::Delete => {
                let Some((fs, remote)) = split_file_path(&self.source, windows) else {
                    return Err(crate::localized_error!(
                        "backendErrors.operations.sourcePathInvalid",
                        "path" => &self.source
                    ));
                };
                builder.insert("fs", fs.clone());
                builder.insert("remote", relative_to_remote(&fs, remote));
                builder.insert("_path", operations::DELETEFILE);
            }
            OperationType::Copyurl => {
                let auto_filename = self
                    .rclone_config
                    .get("autoFilename")
                    .or_else(|| self.rclone_config.get("auto_filename"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let parsed = if auto_filename {
                    parse_fs(&self.dest, windows)
                } else {
                    split_file_path(&self.dest, windows)
                };
                let Some((fs, remote)) = parsed else {
                    return Err(crate::localized_error!(
                        "backendErrors.operations.destinationPathInvalid",
                        "path" => &self.dest
                    ));
                };
                builder.insert("url", self.source.clone());
                builder.insert("fs", fs.clone());
                builder.insert("remote", relative_to_remote(&fs, remote));
                builder.insert("autoFilename", auto_filename);
                builder.insert("_path", operations::COPYURL);
            }
            OperationType::Archivecreate => {
                builder.insert("action", "create");
                builder.insert("src", self.source.clone());
                builder.insert("dst", self.dest.clone());
                if let Some(full_path) = self.rclone_config.get("fullPath") {
                    builder.insert("full_path", full_path.clone());
                    builder.as_map_mut().remove("fullPath");
                }
                builder.insert("_path", operations::ARCHIVE);
            }
            OperationType::Index => {
                builder.insert("fs", self.source.clone());
                builder.insert("_path", operations::INDEX);
                move_index_options(builder.as_map_mut(), &self.source);
            }
            OperationType::Cryptcheck => {
                // The form names these options as operations/check does; cryptcheck takes
                // the CLI's names, which the patched endpoint and `--one-way` etc. share.
                for (form, cli) in [
                    ("oneWay", "one_way"),
                    ("missingOnSrc", "missing_on_src"),
                    ("missingOnDst", "missing_on_dst"),
                ] {
                    if let Some(value) = builder.as_map_mut().remove(form) {
                        builder.insert(cli, value);
                    }
                }
                builder.insert("src", self.source.clone());
                builder.insert("dst", self.dest.clone());
                builder.insert("_path", operations::CRYPTCHECK);
            }
            OperationType::Copy | OperationType::Move if !self.is_dir => {
                self.build_file_transfer_body(builder.as_map_mut(), windows)?;
            }
            _ => self.build_directory_transfer_body(builder.as_map_mut())?,
        }

        if delete_mode.takes_filters() || !self.is_dir {
            builder.with_filter_options(self.filter_options.as_ref());
        } else {
            builder.as_map_mut().remove("_filter");
        }
        builder.with_backend_options(backend_opts.as_ref());
        if self.transfer_type == OperationType::Bisync {
            take_bisync_mode(builder.as_map_mut());
            if self.resync.is_some() {
                builder.insert("resync", true);
                if let Some(mode) = resync_mode {
                    builder.insert("resyncMode", mode);
                }
            }
            // The native bisync endpoint reads dryRun (or _config.DryRun).
            if is_dry_run {
                builder.insert("dryRun", true);
            }
        }
        builder.with_runtime_remote_options(self.runtime_remote_options.as_ref())?;
        Ok(builder.build())
    }

    fn build_file_transfer_body(
        &self,
        body: &mut Map<String, Value>,
        windows: bool,
    ) -> Result<(), String> {
        let endpoint = if self.transfer_type == OperationType::Copy {
            operations::COPYFILE
        } else {
            operations::MOVEFILE
        };
        let src_parsed = split_file_path(&self.source, windows);
        let dst_parsed = parse_fs(&self.dest, windows);

        if let (Some((src_fs, mut src_remote)), Some((dst_fs, mut dst_root))) =
            (src_parsed, dst_parsed)
        {
            if src_fs.ends_with(':') {
                src_remote = src_remote.trim_start_matches('/').to_string();
            }
            if dst_fs.ends_with(':') {
                dst_root = dst_root.trim_start_matches('/').to_string();
            }
            // Both sides are named from the file's folder, so the transfer rclone lists points
            // at the file on each side (it takes the source's name and the destination's root).
            let (src_dir, filename) = src_remote.rsplit_once('/').unwrap_or(("", &src_remote));

            body.insert(
                "srcFs".to_string(),
                Value::String(build_full_path(&src_fs, src_dir)),
            );
            body.insert("srcRemote".to_string(), Value::String(filename.to_string()));
            body.insert(
                "dstFs".to_string(),
                Value::String(build_full_path(&dst_fs, dst_root.trim_end_matches('/'))),
            );
            body.insert("dstRemote".to_string(), Value::String(filename.to_string()));
            body.insert("_path".to_string(), Value::String(endpoint.to_string()));
            Ok(())
        } else {
            Err(crate::localized_error!(
                "backendErrors.operations.filePathsInvalid",
                "source" => &self.source,
                "destination" => &self.dest
            ))
        }
    }

    fn build_directory_transfer_body(&self, body: &mut Map<String, Value>) -> Result<(), String> {
        let endpoint = self.transfer_type.endpoint().ok_or_else(|| {
            crate::localized_error!(
                "backendErrors.operations.unsupportedOperation",
                "operation" => format!("{:?}", self.transfer_type)
            )
        })?;
        if self.transfer_type == OperationType::Bisync {
            body.insert("path1".to_string(), Value::String(self.source.clone()));
            body.insert("path2".to_string(), Value::String(self.dest.clone()));
        } else {
            body.insert("srcFs".to_string(), Value::String(self.source.clone()));
            body.insert("dstFs".to_string(), Value::String(self.dest.clone()));
        }

        body.insert("_path".to_string(), Value::String(endpoint.to_string()));
        Ok(())
    }
}

const ARCHIVE_EXTENSIONS: &[&str] = &[
    ".zip", ".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz", ".tar.xz", ".txz", ".tar.zst",
    ".tar.br", ".tar.sz", ".tar.mz", ".tar.lz", ".tar.lz4",
];

fn has_archive_extension(path: &str) -> bool {
    let lower = path.to_lowercase();
    ARCHIVE_EXTENSIONS
        .iter()
        .any(|extension| lower.ends_with(extension))
}

fn build_archive_final_dest(source: &str, dest: &str, format: &str) -> String {
    if has_archive_extension(dest) {
        return dest.to_string();
    }
    let name = source
        .trim_end_matches(['/', '\\', ':'])
        .split(['/', '\\', ':'])
        .rfind(|part| !part.is_empty())
        .unwrap_or("archive");
    let separator = if dest.ends_with(['/', '\\', ':']) {
        ""
    } else {
        "/"
    };
    format!("{dest}{separator}{name}.{format}")
}

pub(crate) fn invalid_option(key: &str) -> String {
    crate::localized_error!("backendErrors.rclone.invalidFlags", "error" => key)
}

fn scalar_option(key: &str, value: &Value) -> Result<String, String> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
        _ => Err(invalid_option(key)),
    }
}

/// Translate legacy RC field names using the target daemon's schema. Names such
/// as BWLimit and IncludeRule cannot be reliably converted by changing case.
pub(crate) fn command_flags(body: &Value, schema: &Value) -> Result<Vec<String>, String> {
    let mut flags = std::collections::BTreeMap::new();
    let mut collect = |key: &str, value: &Value, block: Option<&str>| -> Result<(), String> {
        let name = if let Some(block) = block {
            schema
                .get(block)
                .and_then(Value::as_array)
                .and_then(|options| {
                    options.iter().find(|option| {
                        option["FieldName"]
                            .as_str()
                            .and_then(|field| field.rsplit('.').next())
                            == Some(key)
                            || option["Name"].as_str() == Some(key)
                    })
                })
                .and_then(|option| option["Name"].as_str())
                .ok_or_else(|| invalid_option(key))?
                .replace('_', "-")
        } else {
            key.replace('_', "-")
        };
        if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') || name.is_empty() {
            return Err(invalid_option(key));
        }
        let values = if let Some(values) = value.as_array() {
            // Omitting an empty list can re-enable filters inherited by the
            // subprocess. The CLI has no equivalent for clearing that list.
            if values.is_empty() {
                return Err(invalid_option(key));
            }
            values
                .iter()
                .map(|value| scalar_option(key, value))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![scalar_option(key, value)?]
        };
        flags.insert(name, values);
        Ok(())
    };
    let body = body.as_object().ok_or_else(|| invalid_option("payload"))?;
    for (key, value) in body {
        if matches!(
            key.as_str(),
            "src" | "dst" | "action" | "_path" | "_config" | "_filter"
        ) {
            continue;
        }
        collect(key, value, None)?;
    }
    // Nested blocks have the same precedence as in rclone's RC context parser.
    for (key, block) in [("_config", "main"), ("_filter", "filter")] {
        if let Some(options) = body.get(key) {
            for (key, value) in options.as_object().ok_or_else(|| invalid_option(key))? {
                collect(key, value, Some(block))?;
            }
        }
    }
    Ok(flags
        .into_iter()
        .flat_map(|(name, values)| {
            values
                .into_iter()
                .map(move |value| format!("--{name}={value}"))
        })
        .collect())
}

pub(crate) async fn build_special_transfer_payload(
    app: &AppHandle,
    backend: &Backend,
    params: &GenericTransferParams,
) -> Result<(&'static str, Value), String> {
    let (endpoint, command) = match params.transfer_type {
        OperationType::Archivecreate => (operations::ARCHIVE, "archive"),
        OperationType::Cryptcheck => (operations::CRYPTCHECK, "cryptcheck"),
        _ => return Err(invalid_option("operation")),
    };
    let os = backend_os(app, backend).await?;
    let mut body = params.to_rclone_body(os == "windows")?;
    if backend.is_librclone_local() {
        let object = body.as_object_mut().ok_or_else(|| invalid_option("body"))?;
        object.remove("_path");
        return Ok((endpoint, body));
    }
    let transport = RoutingTransport::for_backend(app.clone(), backend.clone());
    let schema = transport.rpc(crate::rclone::endpoints::options::INFO, Some(&json!({"blocks": "main,filter"})))
        .await.map_err(|error| crate::localized_error!("backendErrors.rclone.invalidFlags", "error" => error.to_string()))?;
    let mut args = Vec::new();
    if params.transfer_type == OperationType::Archivecreate {
        args.push("create".to_string());
    }
    for key in ["src", "dst"] {
        let value = body
            .get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_option(key))?;
        args.push(value.to_string());
    }
    args.extend(command_flags(&body, &schema)?);
    Ok((
        crate::rclone::endpoints::core::COMMAND,
        backend.build_core_command_payload(command, args, Some(os)),
    ))
}

/// One read-only `union` remote over several sync sources (`:union,upstreams='…':`), so the sync
/// sees them as one tree and deletes in the destination only what none of them holds. A path that
/// is in more than one source is taken from the first listed one (search policy `ff`).
fn union_of(
    sources: &[String],
    runtime_remote_options: Option<&HashMap<String, Value>>,
) -> Result<String, String> {
    let connections = remote_connections(runtime_remote_options)?;
    let upstreams = sources
        .iter()
        .map(|source| {
            let source = connect_path(source, &connections);
            // A space separated CSV list (rclone's SpaceSepList); a quoted field doubles `"`.
            format!("\"{}:ro\"", source.replace('"', "\"\""))
        })
        .collect::<Vec<_>>()
        .join(" ");
    Ok(format!(
        ":union,upstreams='{}':",
        upstreams.replace('\'', "''")
    ))
}

/// Whether one path is inside the other on the same remote. rclone refuses such a sync itself
/// (`OverlappingFilterCheck`), but not when the source is a union, which is a remote of its own.
fn overlaps(a: &str, b: &str, windows: bool) -> bool {
    let split = |path: &str| {
        let (fs, root) = parse_fs(path, windows)?;
        // A local path comes back whole as the filesystem; it is compared as a path, without
        // case on Windows. A remote's name and paths keep their case: the remote decides.
        let (fs, root, fold) = if fs.ends_with(':') {
            (fs, root, false)
        } else {
            (String::new(), fs, windows)
        };
        let segments: Vec<String> = root
            .split('/')
            .filter(|segment| !segment.is_empty())
            .map(|segment| {
                if fold {
                    segment.to_lowercase()
                } else {
                    segment.to_string()
                }
            })
            .collect();
        Some((fs, segments))
    };
    let (Some((a_fs, a)), Some((b_fs, b))) = (split(a), split(b)) else {
        return false;
    };
    let shorter = a.len().min(b.len());
    a_fs == b_fs && a[..shorter] == b[..shorter]
}

/// Core runner to execute batch transfers with directory checking, dry-run resolution,
/// payload generation, and batch job submission across Remote Profiles, Quick Runs, and Workflows.
pub async fn submit_transfer_batch(
    app: AppHandle,
    backend: Backend,
    transfer_type: OperationType,
    mut target_pairs: Vec<(String, String)>,
    common: &crate::rclone::commands::common::CommonConfigParams,
    chain: ChainMode,
    mut metadata: JobMetadata,
) -> Result<u64, String> {
    if !common.use_vss {
        return submit_transfer_batch_inner(
            app,
            backend,
            transfer_type,
            target_pairs,
            common,
            chain,
            metadata,
        )
        .await;
    }
    if !matches!(transfer_type, OperationType::Sync | OperationType::Copy) {
        return Err(crate::localized_error!(
            "backendErrors.backup.vssOperationUnsupported"
        ));
    }
    let windows = cfg!(windows);
    if !crate::services::backup::vss::is_supported(windows, backend.is_local) {
        return Err(crate::localized_error!(
            "backendErrors.backup.vssUnsupported"
        ));
    }
    let sources: Vec<String> = target_pairs
        .iter()
        .map(|(source, _)| source.clone())
        .collect();
    #[cfg(windows)]
    {
        let checked_sources =
            crate::services::backup::vss::validate_sources(&sources, backend.is_local, windows)?;
        verify_vss_destinations(checked_sources, &mut target_pairs).await?;
    }
    let snapshot = crate::services::backup::vss::prepare(
        &sources,
        backend.is_local,
        windows,
        matches!(
            metadata.origin,
            Some(Origin::Startup | Origin::Automation | Origin::Workflow)
        ),
    )
    .await?;
    for ((source, _), prepared) in target_pairs.iter_mut().zip(snapshot.sources()) {
        source.clone_from(prepared);
    }
    metadata.vss_session = Some(snapshot.clone());
    let result = submit_transfer_batch_inner(
        app,
        backend,
        transfer_type,
        target_pairs,
        common,
        chain,
        metadata,
    )
    .await;
    if result.is_err()
        && let Err(error) = snapshot.finish().await
    {
        log::warn!("VSS cleanup also failed after transfer submission failed: {error}");
    }
    result
}

#[cfg(windows)]
async fn verify_vss_destinations(
    sources: Vec<String>,
    pairs: &mut [(String, String)],
) -> Result<(), String> {
    use crate::services::backup::vss::{
        canonical_paths_overlap, canonical_windows_path, unverified_destination,
    };

    let destinations = pairs
        .iter()
        .map(|(_, dest)| dest.clone())
        .collect::<Vec<_>>();
    let destinations = crate::utils::spawn_blocking(move || {
        let sources = sources
            .iter()
            .map(|source| canonical_windows_path(source))
            .collect::<Result<Vec<_>, _>>()?;
        destinations
            .into_iter()
            .map(|dest| {
                // A network remote may resolve back to this volume. Only fixed local paths
                // can be proved disjoint by this check.
                let resolved = canonical_windows_path(&dest)?;
                if let Some(source) = sources
                    .iter()
                    .find(|source| canonical_paths_overlap(source, &resolved))
                {
                    return Err(crate::localized_error!(
                        "backendErrors.operations.sourceOverlapsDestination",
                        "source" => source,
                        "destination" => dest
                    ));
                }
                Ok(format!(":local,copy_links=false,links=false:{resolved}"))
            })
            .collect::<Result<Vec<_>, String>>()
    })
    .await
    .map_err(|_| unverified_destination())??;
    for ((_, destination), checked) in pairs.iter_mut().zip(destinations) {
        *destination = checked;
    }
    Ok(())
}

fn constrain_vss_payload(payload: &mut Value) -> Result<(), String> {
    let object = payload
        .as_object_mut()
        .ok_or_else(|| invalid_option("_config"))?;
    let config = object
        .entry("_config")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| invalid_option("_config"))?;
    // A backup directory is an additional write destination. Reject it until it
    // can go through the same admission checks as the main target.
    for key in ["BackupDir", "Suffix"] {
        if config
            .get(key)
            .is_some_and(|value| value.as_str() != Some(""))
        {
            return Err(crate::localized_error!(
                "backendErrors.backup.vssDestinationUnverified"
            ));
        }
        config.insert(key.to_owned(), json!(""));
    }
    // A lost snapshot is a read error and must never authorize continuing deletions.
    // rclone's fs.DeleteModeAfter (the RC field is a numeric enum).
    const DELETE_AFTER: u8 = 3;
    config.insert("DeleteMode".to_owned(), json!(DELETE_AFTER));
    config.insert("IgnoreErrors".to_owned(), json!(false));
    config.insert("Inplace".to_owned(), json!(false));
    Ok(())
}

/// The `operations/rmdirs` call that follows a delete of the same folder. It gets none of the
/// filters: `rmdirs` counts a folder that holds only files the filters exclude as empty and then
/// fails to remove it. The folder it was given stays.
fn rmdirs_after(delete: &Value) -> Value {
    let mut payload = delete.clone();
    if let Some(body) = payload.as_object_mut() {
        body.remove("_filter");
        body.insert("remote".to_string(), json!(""));
        body.insert("leaveRoot".to_string(), json!(true));
    }
    payload
}

async fn submit_transfer_batch_inner(
    app: AppHandle,
    backend: Backend,
    transfer_type: OperationType,
    target_pairs: Vec<(String, String)>,
    common: &crate::rclone::commands::common::CommonConfigParams,
    chain: ChainMode,
    metadata: JobMetadata,
) -> Result<u64, String> {
    let dry_run = metadata.dry_run;
    let delete_mode = if transfer_type == OperationType::Delete {
        DeleteMode::from_config(&common.rclone_config)?
    } else {
        DeleteMode::Files
    };
    if target_pairs.is_empty()
        || target_pairs
            .iter()
            .any(|(source, _)| source.trim().is_empty())
    {
        return Err(invalid_option("source"));
    }
    if transfer_type.takes_destination()
        && target_pairs.iter().any(|(_, dest)| dest.trim().is_empty())
    {
        return Err(invalid_option("destination"));
    }
    if (transfer_type == OperationType::Bisync || transfer_type == OperationType::Archivecreate)
        && target_pairs.len() != 1
    {
        return Err(crate::localized_error!(
            "backendErrors.operations.singleSourceOnly",
            "operation" => format!("{transfer_type:?}")
        ));
    }

    let transport = RoutingTransport::for_backend(app.clone(), backend.clone());
    let probe_sources = async {
        let windows = backend_os(&app, &backend).await? == "windows";
        let mut tasks = Vec::with_capacity(target_pairs.len());
        for (source, _) in &target_pairs {
            let transport = transport.as_ref();
            let runtime_remote_options = common.runtime_remote_options.as_ref();
            tasks.push(async move {
                if transfer_type == OperationType::Copyurl {
                    Ok(false)
                } else {
                    is_directory(transport, source, runtime_remote_options, windows).await
                }
            });
        }
        let dirs = join_all(tasks)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, String>((windows, dirs))
    };

    let (windows, dir_results) = if metadata.requires_start_confirmation() {
        tokio::time::timeout(std::time::Duration::from_secs(30), probe_sources)
            .await
            .map_err(
                |error| crate::localized_error!("backendErrors.request.failed", "error" => error),
            )?
    } else {
        probe_sources.await
    }?;

    // Validate that Sync, Bisync, Check and Index do not contain files
    if matches!(
        transfer_type,
        OperationType::Sync | OperationType::Bisync | OperationType::Check | OperationType::Index
    ) {
        for ((source, _), is_dir) in target_pairs.iter().zip(&dir_results) {
            if !*is_dir {
                return Err(crate::localized_error!(
                    "backendErrors.operations.directoriesOnly",
                    "operation" => format!("{transfer_type:?}"),
                    "source" => source
                ));
            }
        }
    }

    // Sources synced into the same destination run as one union source: separate syncs would
    // each delete there what the others copied. The probes above still stop a missing source,
    // which a union would otherwise skip and so delete its files from the destination.
    let (target_pairs, dir_results) = if transfer_type == OperationType::Sync {
        let mut groups: Vec<(Vec<String>, String)> = Vec::new();
        for (source, dest) in target_pairs {
            match groups
                .iter_mut()
                .find(|(_, group_dest)| *group_dest == dest)
            {
                Some((sources, _)) => sources.push(source),
                None => groups.push((vec![source], dest)),
            }
        }
        let pairs = groups
            .into_iter()
            .map(|(mut sources, dest)| {
                let source = if sources.len() == 1 {
                    sources.remove(0)
                } else {
                    if let Some(source) = sources.iter().find(|s| overlaps(s, &dest, windows)) {
                        return Err(crate::localized_error!(
                            "backendErrors.operations.sourceOverlapsDestination",
                            "source" => source,
                            "destination" => &dest
                        ));
                    }
                    union_of(&sources, common.runtime_remote_options.as_ref())?
                };
                Ok((source, dest))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let dirs = vec![true; pairs.len()];
        (pairs, dirs)
    } else {
        (target_pairs, dir_results)
    };

    let filenames = common
        .rclone_config
        .get("filenames")
        .and_then(Value::as_array);

    // Copies or moves of several sources into one destination run one after another: at the
    // same time they race for a path that is in more than one source, and which file ends up
    // there is chance. They run last source first, so the first listed one ends up there, as in
    // a sync of several sources. A move still deletes every source's file; only `--backup-dir`
    // keeps the versions it replaced.
    let one_by_one = matches!(transfer_type, OperationType::Copy | OperationType::Move)
        && target_pairs
            .iter()
            .enumerate()
            .any(|(i, (_, dest))| target_pairs[..i].iter().any(|(_, other)| other == dest));

    // The empty folders can only be removed once the files are gone, and the calls of one
    // batch run at the same time: every delete then its rmdirs is a chain.
    let then_rmdirs = delete_mode == DeleteMode::FilesAndEmptyFolders;

    let mut inputs = Vec::new();
    let mut chain_jobs = Vec::new();

    for (i, ((source, mut dest), is_dir)) in target_pairs.into_iter().zip(dir_results).enumerate() {
        let mut config = common.rclone_config.clone();
        if transfer_type == OperationType::Archivecreate {
            let format = config
                .get("format")
                .and_then(Value::as_str)
                .unwrap_or("zip");
            dest = build_archive_final_dest(&source, &dest, format);
        }
        if transfer_type == OperationType::Copyurl
            && let Some(filename) = filenames.and_then(|names| names.get(i))
        {
            let filename = filename.as_str().unwrap_or("");
            if !filename.is_empty() {
                dest = format!(
                    "{}/{}",
                    dest.trim_end_matches(|ch| ch == '/' || (windows && ch == '\\')),
                    filename
                );
            }
            if let Some(map) = config.as_object_mut() {
                map.insert("autoFilename".to_string(), json!(filename.is_empty()));
            }
        }

        let params = GenericTransferParams {
            source: source.clone(),
            dest: dest.clone(),
            rclone_config: config,
            filter_options: common.filter_options.clone(),
            backend_options: common.backend_options.clone(),
            runtime_remote_options: common.runtime_remote_options.clone(),
            transfer_type,
            is_dir,
            dry_run: Some(dry_run),
            resync: metadata.resync.clone(),
        };
        let (endpoint, payload) = if matches!(
            transfer_type,
            OperationType::Archivecreate | OperationType::Cryptcheck
        ) {
            let (endpoint, payload) =
                build_special_transfer_payload(&app, &backend, &params).await?;
            (endpoint.to_string(), payload)
        } else if one_by_one || then_rmdirs {
            let mut payload = params.to_rclone_body(windows)?;
            if metadata.vss_session.is_some() {
                constrain_vss_payload(&mut payload)?;
            }
            let endpoint = payload
                .as_object_mut()
                .and_then(|body| body.remove("_path"))
                .and_then(|path| path.as_str().map(str::to_string))
                .ok_or_else(|| invalid_option("_path"))?;
            (endpoint, payload)
        } else {
            let mut payload = params.to_rclone_body(windows)?;
            if metadata.vss_session.is_some() {
                constrain_vss_payload(&mut payload)?;
            }
            inputs.push(payload);
            continue;
        };
        let mut job_metadata = metadata.clone();
        job_metadata.source = if metadata.vss_session.is_some() {
            metadata.source.get(i).cloned().into_iter().collect()
        } else {
            vec![source]
        };
        job_metadata.destination = dest;
        // Only folders hold empty folders; a file source is deleted as a file.
        // They stay Delete jobs: a profile's running state and its Stop button go by job type.
        let rmdirs = (then_rmdirs && is_dir).then(|| ChainJob {
            endpoint: operations::RMDIRS.to_string(),
            payload: rmdirs_after(&payload),
            metadata: job_metadata.clone(),
        });
        chain_jobs.push(ChainJob {
            endpoint,
            payload,
            metadata: job_metadata,
        });
        chain_jobs.extend(rmdirs);
    }
    if one_by_one {
        chain_jobs.reverse();
    }

    if let Some(snapshot) = metadata.vss_session.as_ref()
        && snapshot.interrupted().await
    {
        return Err(crate::localized_error!("backendErrors.backup.vssLeaseLost"));
    }

    if !metadata.preview
        && let Some(Starter::QuickRun {
            id, workflow: None, ..
        }) = &metadata.starter
        && app
            .try_state::<crate::rclone::backend::BackendManager>()
            .is_some_and(|manager| {
                manager
                    .quick_run_launches_for(&backend.name)
                    .is_deleting(id)
            })
    {
        return Err(
            crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => id),
        );
    }

    // Every input is validated and encoded above, before the first mutating request is sent.
    if !chain_jobs.is_empty() {
        if metadata.vss_session.is_some() {
            let preceding_jobs = chain_jobs.len() - 1;
            for job in chain_jobs.iter_mut().take(preceding_jobs) {
                job.metadata.vss_chain_continues = true;
            }
        }
        return run_chain(app, backend, chain_jobs, chain).await;
    }
    crate::rclone::commands::job::submit_batch_job_with_options(
        app,
        inputs,
        metadata,
        SubmitJobOptions {
            backend: Some(backend),
            ..Default::default()
        },
    )
    .await
}

pub(crate) fn validate_bisync_target(
    request: &BisyncResyncOptions,
    backend: &Backend,
    common: &CommonConfigParams,
    dry_run: bool,
) -> Result<(), String> {
    let (sources, dest) = &common.unexpanded_paths;
    if request.backend_revision != backend.connection_revision
        || sources.as_slice() != [request.path1.as_str()]
        || dest.as_deref() != Some(request.path2.as_str())
        || dry_run != request.dry_run
    {
        return Err(crate::localized_error!(
            "backendErrors.operations.bisyncTargetChanged"
        ));
    }
    Ok(())
}

/// Encodes a directory bisync target for preview comparison, with the launch flags held constant.
pub(crate) fn bisync_preview_payload(common: &CommonConfigParams) -> Result<Value, String> {
    let [source] = common.source.as_slice() else {
        return Err(invalid_option("source"));
    };
    GenericTransferParams {
        source: source.clone(),
        dest: common.dest.clone(),
        rclone_config: common.rclone_config.clone(),
        filter_options: common.filter_options.clone(),
        backend_options: common.backend_options.clone(),
        runtime_remote_options: common.runtime_remote_options.clone(),
        transfer_type: OperationType::Bisync,
        is_dir: true,
        dry_run: Some(false),
        resync: None,
    }
    .to_rclone_body(false)
}

pub(crate) fn validate_client_execution_id(id: &str, prefix: &str) -> Result<(), String> {
    if id.len() <= 64
        && id.strip_prefix(prefix).is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
    {
        Ok(())
    } else {
        Err(invalid_option("executeId"))
    }
}

fn validate_profile_resync(operation: OperationType, params: &ProfileParams) -> Result<(), String> {
    if params.profile_snapshot_id.is_some() && params.wizard_execute_id.is_none() {
        return Err(invalid_option("profileSnapshotId"));
    }
    if let Some(id) = &params.wizard_execute_id {
        if params.resync.is_none() {
            return Err(invalid_option("executeId"));
        }
        validate_client_execution_id(id, "wizard-resync-")?;
    }
    if let Some(resync) = &params.resync
        && (operation != OperationType::Bisync
            || matches!(
                params.source,
                Some(Origin::Automation | Origin::Startup | Origin::Workflow)
            )
            || params
                .backend_name
                .as_ref()
                .is_some_and(|backend| backend != &resync.backend_name))
    {
        return Err(invalid_option("resync"));
    }
    Ok(())
}

pub async fn start_profile_batch(
    app: AppHandle,
    transfer_type: OperationType,
    params: ProfileParams,
) -> Result<u64, String> {
    validate_profile_resync(transfer_type, &params)?;
    let expected_backend = params
        .resync
        .as_ref()
        .map(|r| r.backend_name.as_str())
        .or(params.backend_name.as_deref());
    let resolved = crate::rclone::commands::common::resolve_profile_settings(
        &app,
        &params.remote_name,
        &params.profile_name,
        transfer_type,
        expected_backend,
    )
    .await
    .map_err(|error| {
        if params.profile_snapshot_id.is_some() {
            crate::localized_error!("backendErrors.operations.bisyncTargetChanged")
        } else {
            error
        }
    })?;

    start_resolved_profile_batch(app, resolved, transfer_type, params).await
}

pub(crate) async fn start_resolved_profile_batch(
    app: AppHandle,
    resolved: ResolvedProfile,
    transfer_type: OperationType,
    params: ProfileParams,
) -> Result<u64, String> {
    validate_profile_resync(transfer_type, &params)?;
    let backend = resolved.backend;
    let mut common = resolved.params;
    let dry_run = lookup_dry_run(
        &common.rclone_config,
        common.backend_options.as_ref(),
        transfer_type,
    );
    if let Some(resync) = &params.resync {
        if backend.name != resync.backend_name {
            return Err(
                crate::localized_error!("backendErrors.request.failed", "error" => "Backend selection changed"),
            );
        }
        validate_bisync_target(resync, &backend, &common, dry_run)?;
    }
    if let Some(id) = &params.profile_snapshot_id {
        crate::services::flow::quick_run::commands::validate_profile_preview(
            &app,
            &backend,
            &params.remote_name,
            id,
            &common,
            true,
        )
        .await?;
    }

    // A changed folder of one source has to be synced with the same folder of every other
    // source, so a sync of several sources runs whole, as one union.
    let several_sync_sources = transfer_type == OperationType::Sync && common.source.len() > 1;
    let mut scoped = params
        .scoped_targets
        .filter(|t| !t.is_empty() && !several_sync_sources);
    // An index run keeps the whole folder as its source and tells rclone what changed in it.
    if transfer_type == OperationType::Index
        && let Some(targets) = scoped.take()
    {
        narrow_to_changes(&mut common.source, &mut common.rclone_config, targets);
    }

    let (target_pairs, is_scoped) = if transfer_type != OperationType::Bisync
        && let Some(scoped) = scoped
    {
        (scoped, true)
    } else {
        let dest = common.dest.clone();
        if dest.is_empty() && transfer_type.takes_destination() {
            return Err(crate::localized_error!(
                "backendErrors.operations.destinationMissing"
            ));
        }
        (
            common
                .source
                .iter()
                .map(|s| (s.clone(), dest.clone()))
                .collect(),
            false,
        )
    };

    let metadata_source = if is_scoped {
        target_pairs.iter().map(|(s, _)| s.clone()).collect()
    } else {
        common.source.clone()
    };
    let metadata_dest = if is_scoped {
        target_pairs
            .first()
            .map(|(_, d)| d.clone())
            .unwrap_or_else(|| common.dest.clone())
    } else {
        common.dest.clone()
    };

    let mut metadata = JobMetadata::new(
        params.remote_name.clone(),
        transfer_type.as_job_type().unwrap_or(JobType::Sync),
        metadata_source,
        metadata_dest,
    )
    .with_starter(Some(Starter::profile(params.profile_name.clone())))
    .with_origin(params.source)
    .with_no_cache(params.no_cache.unwrap_or(false))
    .with_dry_run(dry_run)
    .with_execute_id(params.execute_id.or(params.wizard_execute_id));
    metadata.resync = params.resync;

    submit_transfer_batch(
        app,
        backend,
        transfer_type,
        target_pairs,
        &common,
        ChainMode::Background,
        metadata,
    )
    .await
}

#[cfg(test)]
pub(crate) mod batch_tests {
    use super::*;
    use crate::rclone::backend::{BackendManager, runtime::RuntimeInfo};
    use crate::rclone::commands::common::{CommonConfigParams, parse_common_config};
    use crate::utils::types::state::RcloneState;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    struct BatchBackend {
        app: AppHandle,
        backend: Backend,
        server: tokio::task::JoinHandle<Vec<(String, Value)>>,
    }

    impl Drop for BatchBackend {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    pub(crate) async fn read_rpc(listener: &TcpListener) -> (TcpStream, String, Value) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let (header_end, content_length, path) = loop {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            if let Some(index) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..index]);
                let path = headers.split_whitespace().nth(1).unwrap().to_string();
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
        while request.len() < header_end + content_length {
            assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
        }
        let body = if content_length == 0 {
            Value::Null
        } else {
            serde_json::from_slice(&request[header_end..header_end + content_length]).unwrap()
        };
        (stream, path, body)
    }

    pub(crate) async fn respond(mut stream: TcpStream, status: &str, body: Value) {
        let body = body.to_string();
        stream.write_all(format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ).as_bytes()).await.unwrap();
    }

    impl BatchBackend {
        async fn new(
            stats: Vec<(&'static str, Result<bool, &'static str>)>,
            expect_job: bool,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Captured NAS",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let app = AppHandle::default();
            let manager = BackendManager::new();
            manager
                .set_runtime_info(
                    &backend.name,
                    RuntimeInfo {
                        os: Some("linux".into()),
                        ..Default::default()
                    },
                )
                .await;
            app.manage(manager);
            app.manage(RcloneState::new(
                reqwest::Client::builder()
                    .timeout(Duration::from_secs(3))
                    .build()
                    .unwrap(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));
            let server = crate::utils::spawn(async move {
                let mut pending = Vec::new();
                // Wait for every probe before replying, then finish in reverse source order.
                // A sequential probe implementation cannot progress through this server.
                for _ in &stats {
                    let request = read_rpc(&listener).await;
                    assert_eq!(request.1, "/operations/stat");
                    pending.push(request);
                }
                let mut requests = Vec::new();
                for (remote, result) in stats.into_iter().rev() {
                    let index = pending
                        .iter()
                        .position(|(_, _, body)| body["remote"] == remote)
                        .unwrap();
                    let (stream, path, body) = pending.remove(index);
                    let (status, response) = match result {
                        Ok(is_dir) => ("200 OK", json!({"item": {"IsDir": is_dir}})),
                        Err(error) => ("403 Forbidden", json!({"error": error})),
                    };
                    respond(stream, status, response).await;
                    requests.push((path, body));
                    tokio::task::yield_now().await;
                }
                if expect_job {
                    let (stream, path, body) = read_rpc(&listener).await;
                    requests.push((path, body));
                    // Capture the first job without starting job monitoring or mutating files.
                    respond(
                        stream,
                        "500 Internal Server Error",
                        json!({"error": "batch captured"}),
                    )
                    .await;
                }
                requests
            });
            Self {
                app,
                backend,
                server,
            }
        }

        async fn submit(
            &self,
            operation: OperationType,
            common: &CommonConfigParams,
        ) -> Result<u64, String> {
            let pairs = common
                .source
                .iter()
                .map(|source| (source.clone(), common.dest.clone()))
                .collect();
            self.submit_pairs(operation, common, pairs).await
        }

        async fn submit_pairs(
            &self,
            operation: OperationType,
            common: &CommonConfigParams,
            pairs: Vec<(String, String)>,
        ) -> Result<u64, String> {
            let metadata = JobMetadata::new(
                "drive",
                operation.as_job_type().unwrap(),
                common.source.clone(),
                common.dest.clone(),
            )
            .with_no_cache(true);
            tokio::time::timeout(
                Duration::from_secs(5),
                submit_transfer_batch(
                    self.app.clone(),
                    self.backend.clone(),
                    operation,
                    pairs,
                    common,
                    ChainMode::Foreground,
                    metadata,
                ),
            )
            .await
            .expect("batch preparation must finish")
        }

        async fn requests(&mut self) -> Vec<(String, Value)> {
            tokio::time::timeout(Duration::from_secs(5), &mut self.server)
                .await
                .unwrap()
                .unwrap()
        }
    }

    #[tokio::test]
    async fn client_execution_ids_cannot_bind_to_an_active_automation() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::flow::quick_run::{
            commands::{create_quick_run, start_quick_run},
            types::{QuickRun, QuickRunInput, QuickRunPreview},
        };

        let cache = AutomationsCache::new();
        let quick_run: QuickRun = serde_json::from_value(json!({
            "id": "scheduled", "name": "Scheduled", "operationType": "bisync", "remoteName": "drive",
            "config": {"app": {"autoStart": true}, "rclone": {"path1": "/local", "path2": "drive:folder"}}
        })).unwrap();
        let added = cache
            .load_from_quick_runs(&[quick_run], "Local")
            .await
            .unwrap()
            .added;
        let id = &added[0].id;
        let execution = cache
            .try_start_automation(id, "Local", None, true)
            .await
            .unwrap()
            .unwrap()
            .execution_id
            .unwrap();
        assert!(cache.bind_job_execution("Local", &execution, 27).await);
        let before = cache.get_automation(id).await.unwrap();
        let app = AppHandle::default();
        app.manage(BackendManager::new());
        app.manage(cache);
        let backend = app.state::<BackendManager>().get_active().await;
        let resync = BisyncResyncOptions {
            backend_name: backend.name.clone(),
            backend_revision: backend.connection_revision,
            path1: "/local".into(),
            path2: "drive:folder".into(),
            dry_run: true,
            mode: None,
        };
        for request in [None, Some(resync.clone())] {
            let params: ProfileParams = serde_json::from_value(json!({
                "remoteName": "drive", "profileName": "Other", "resync": request,
                "executeId": execution
            }))
            .unwrap();
            assert!(params.execute_id.is_none());
            assert_eq!(
                start_profile_batch(app.clone(), OperationType::Bisync, params)
                    .await
                    .unwrap_err(),
                invalid_option("executeId")
            );
        }
        assert_eq!(
            start_quick_run(
                app.clone(),
                "other".into(),
                Some(resync),
                None,
                Some(execution.clone())
            )
            .await
            .unwrap_err(),
            invalid_option("executeId"),
        );
        let input: QuickRunInput = serde_json::from_value(json!({
            "name": "Preview", "operationType": "bisync", "remoteName": "drive",
            "config": {"rclone": {"path1": "/local", "path2": "drive:folder", "dry_run": true}}
        }))
        .unwrap();
        let preview = QuickRunPreview {
            backend_name: backend.name,
            execute_id: execution,
            profile: false,
        };
        assert_eq!(
            create_quick_run(app.clone(), input, None, None, Some(preview), None, None)
                .await
                .unwrap_err(),
            invalid_option("executeId")
        );
        let after = app
            .state::<AutomationsCache>()
            .get_automation(id)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(after).unwrap(),
            serde_json::to_value(before).unwrap()
        );
    }

    #[tokio::test]
    async fn wizard_profile_preview_uses_the_first_resync_settings_and_rejects_changes() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };
        use crate::services::flow::quick_run::{
            commands::{create_quick_run, delete_quick_run, start_quick_run},
            types::{QuickRunInput, QuickRunPreview},
        };
        use crate::services::settings::{
            AppSettingsManager, remote::manager::save_remote_settings, schema::AppSettings,
        };

        let temp = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("profile-preview", "1.0.0")
                .with_config_dir(temp.path())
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = Backend::new_remote(
            "Fixture",
            "127.0.0.1",
            listener.local_addr().unwrap().port(),
        );
        let manager = BackendManager::new();
        manager
            .add(&settings, backend, Default::default())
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
        let backend = manager.get_active().await;
        let jobs = manager.job_cache_for("Fixture");
        let remote = json!({
            "name": "drive",
            "runtimeRemoteConfigs": {"Default": {"drive": {"root_folder_id": "expected-root"}}},
            "filterConfigs": {"Default": {"IncludeRule": ["*.txt"]}},
            "backendConfigs": {"Default": {"Transfers": 2}}
        });
        settings
            .sub_settings("remotes")
            .unwrap()
            .set("drive", &remote)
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

        let (captured, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let server = crate::utils::spawn(async move {
            let mut next_id = 20;
            loop {
                let (stream, path, body) = read_rpc(&listener).await;
                let response = match path.as_str() {
                    "/operations/stat" => json!({"item": {"IsDir": true}}),
                    "/job/batch" if body["_async"] == true => {
                        next_id += 1;
                        captured.send(body["inputs"][0].clone()).unwrap();
                        json!({"jobid": next_id})
                    }
                    "/job/batch" => {
                        json!({"results": [{"finished": false}, {}, {"transferred": []}]})
                    }
                    _ => panic!("Unexpected request: {path}"),
                };
                respond(stream, "200 OK", response).await;
            }
        });

        let request = BisyncResyncOptions {
            backend_name: backend.name,
            backend_revision: backend.connection_revision,
            path1: "/local".into(),
            path2: "drive:folder".into(),
            dry_run: false,
            mode: None,
        };
        let preview = |name: &'static str, profile| {
            let app = app.clone();
            let request = request.clone();
            let jobs = jobs.clone();
            async move {
                let preview = QuickRunPreview {
                    backend_name: request.backend_name.clone(),
                    execute_id: name.into(),
                    profile,
                };
                let draft: QuickRunInput = serde_json::from_value(json!({
                    "name": "Draft", "operationType": "bisync", "remoteName": "drive",
                    "config": {"rclone": {"path1": "/local", "path2": "drive:folder", "dry_run": true}}
                })).unwrap();
                let id = create_quick_run(
                    app.clone(),
                    draft,
                    None,
                    None,
                    Some(preview.clone()),
                    Some(request.backend_revision.clone()),
                    None,
                )
                .await
                .unwrap()
                .quick_run
                .id;
                let result = start_quick_run(
                    app.clone(),
                    id.clone(),
                    Some(BisyncResyncOptions {
                        dry_run: true,
                        ..request
                    }),
                    Some(preview.clone()),
                    None,
                )
                .await
                .unwrap();
                jobs.complete_job(result.job_id.unwrap(), true, None)
                    .await
                    .unwrap();
                delete_quick_run(app, id, None, Some(preview), None)
                    .await
                    .unwrap();
                result.profile_snapshot_id
            }
        };
        let params = |id: &str| -> ProfileParams {
            serde_json::from_value(json!({
                "remoteName": "drive", "profileName": "TwoWay", "resync": request,
                "executeId": "wizard-resync-1", "profileSnapshotId": id,
            }))
            .unwrap()
        };
        let store = app
            .state::<AppSettingsManager>()
            .sub_settings("remotes")
            .unwrap();
        let changed = crate::localized_error!("backendErrors.operations.bisyncTargetChanged");
        let not_saved = crate::localized_error!("backendErrors.operations.bisyncTargetChanged", "wizardProfileMissing" => true);
        tokio::time::timeout(Duration::from_secs(5), async {
            let token = preview("preview-profile", true).await.unwrap();
            let dry_run = calls.recv().await.unwrap();
            let draft = json!({"bisyncConfigs": {"TwoWay": {
                "app": {}, "rclone": {"path1": "/local", "path2": "drive:folder"}
            }}});
            let save = |settings| {
                save_remote_settings(
                    app.clone(),
                    "drive".into(),
                    settings,
                    Some(request.backend_name.clone()),
                    Some(true),
                    Some(request.backend_revision.clone()),
                    Some(
                        serde_json::from_value(json!({
                            "name": "TwoWay", "saveId": "wizard-save-1", "profileSnapshotId": token,
                        }))
                        .unwrap(),
                    ),
                )
            };
            let inherited_changes = [
                (
                    "/runtimeRemoteConfigs/Default/drive/root_folder_id",
                    json!("different-root"),
                ),
                ("/filterConfigs/Default/IncludeRule", json!(["*.jpg"])),
                ("/backendConfigs/Default/Transfers", json!(4)),
            ];
            let inline_changes = [
                ("_filter", json!({"MaxSize": 1024})),
                ("_config", json!({"Checkers": 3})),
            ];
            for (path, value) in &inherited_changes {
                let mut edited = remote.clone();
                *edited.pointer_mut(path).unwrap() = value.clone();
                store.set("drive", &edited).unwrap();
                assert_eq!(save(draft.clone()).await.unwrap_err(), not_saved, "{path}");
                assert!(
                    store
                        .get_value("drive")
                        .unwrap()
                        .get("bisyncConfigs")
                        .is_none()
                );
            }
            store.set("drive", &remote).unwrap();
            for (key, options) in &inline_changes {
                let mut edited = draft.clone();
                edited["bisyncConfigs"]["TwoWay"]["rclone"][*key] = options.clone();
                assert_eq!(save(edited).await.unwrap_err(), not_saved, "{key}");
                assert!(
                    store
                        .get_value("drive")
                        .unwrap()
                        .get("bisyncConfigs")
                        .is_none()
                );
            }
            save(draft.clone()).await.unwrap();
            let original = store.get_value("drive").unwrap();

            for (path, value) in &inherited_changes {
                let mut edited = original.clone();
                *edited.pointer_mut(path).unwrap() = value.clone();
                store.set("drive", &edited).unwrap();
                // The original save ID still identifies the saved profile during recovery.
                save(draft.clone()).await.unwrap();
                assert_eq!(
                    start_profile_batch(app.clone(), OperationType::Bisync, params(&token))
                        .await
                        .unwrap_err(),
                    changed,
                    "{path}"
                );
            }
            for (key, options) in &inline_changes {
                let mut edited = original.clone();
                edited["bisyncConfigs"]["TwoWay"]["rclone"][*key] = options.clone();
                store.set("drive", &edited).unwrap();
                assert_eq!(
                    start_profile_batch(app.clone(), OperationType::Bisync, params(&token))
                        .await
                        .unwrap_err(),
                    changed,
                    "{key}"
                );
            }
            assert!(calls.try_recv().is_err());
            let mut masked = original.clone();
            masked["bisyncConfigs"]["TwoWay"]["rclone"]["_config"] = json!({"Transfers": 9});
            store.set("drive", &masked).unwrap();
            start_profile_batch(app.clone(), OperationType::Bisync, params(&token))
                .await
                .unwrap();
            let first_run = calls.recv().await.unwrap();
            assert_eq!(
                dry_run["path2"],
                "drive,root_folder_id='expected-root':folder"
            );
            assert_eq!(dry_run["_filter"]["IncludeRule"], json!(["*.txt"]));
            assert_eq!(dry_run["_config"]["Transfers"], 2);
            assert_eq!(dry_run["dryRun"], true);
            assert_eq!(first_run["dry_run"], false);
            for key in ["path1", "path2", "_filter", "_config", "resync"] {
                assert_eq!(dry_run[key], first_run[key], "{key}");
            }
            assert_eq!(
                start_profile_batch(app.clone(), OperationType::Bisync, params(&token))
                    .await
                    .unwrap_err(),
                changed
            );
            assert!(preview("preview-quick-run", false).await.is_none());
            let quick_run = calls.recv().await.unwrap();
            assert_eq!(quick_run["path2"], "drive:folder");
            assert!(quick_run.get("_filter").is_none());
            assert!(quick_run["_config"].get("Transfers").is_none());

            let preset: QuickRunInput = serde_json::from_value(json!({
                "name": "TwoWay Quick Run", "operationType": "bisync", "remoteName": "drive",
                "config": draft["bisyncConfigs"]["TwoWay"],
            }))
            .unwrap();
            let saved = create_quick_run(app.clone(), preset, None, Some(true), None, None, None)
                .await
                .unwrap();
            start_quick_run(
                app.clone(),
                saved.quick_run.id,
                Some(request.clone()),
                None,
                None,
            )
            .await
            .unwrap();
            let first_quick_run = calls.recv().await.unwrap();
            for key in ["path1", "path2", "_filter", "_config", "resync"] {
                assert_eq!(quick_run[key], first_quick_run[key], "{key}");
            }
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn bisync_resync_cannot_be_retried_after_failure_or_stop() {
        use crate::rclone::commands::job::{retry_job, stop_job};
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use crate::utils::types::jobs::JobStatus;

        for (explicit, dry_run, stop) in [
            (true, false, false),
            (true, false, true),
            (true, true, false),
            (true, true, true),
            (false, false, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Fixture",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let directory = tempfile::tempdir().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("retry-bisync", "1.0.0")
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
                .add(&settings, backend, Default::default())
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
            settings.sub_settings("remotes").unwrap().set("drive", &json!({
                "name": "drive", "bisyncConfigs": {"Daily": {
                    "app": {}, "rclone": {"path1": "drive:folder", "path2": "/target", "dry_run": dry_run}
                }}
            })).unwrap();
            let cache = manager.job_cache_for("Fixture");
            let app = AppHandle::default();
            app.manage(settings);
            let backend_revision = manager.get_active().await.connection_revision;
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RcloneState::new(
                reqwest::Client::builder()
                    .timeout(Duration::from_secs(3))
                    .build()
                    .unwrap(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));

            let server = crate::utils::spawn(async move {
                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/operations/stat");
                respond(stream, "200 OK", json!({"item": {"IsDir": true}})).await;
                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/job/batch");
                assert_eq!(body["inputs"][0]["_path"], "sync/bisync");
                assert_eq!(
                    body["inputs"][0].get("resync"),
                    explicit.then_some(json!(true)).as_ref()
                );
                respond(stream, "200 OK", json!({"jobid": 7})).await;

                loop {
                    let (stream, path, body) = read_rpc(&listener).await;
                    match path.as_str() {
                        "/job/stop" => {
                            assert!(stop);
                            assert_eq!(body["jobid"], 7);
                            respond(stream, "200 OK", json!({})).await;
                            break;
                        }
                        "/job/batch" => {
                            assert_eq!(
                                body["inputs"][0],
                                json!({"_path": "job/status", "jobid": 7})
                            );
                            let status = if stop {
                                json!({"finished": false})
                            } else {
                                json!({"finished": true, "success": false, "error": "fixture failure"})
                            };
                            respond(
                                stream,
                                "200 OK",
                                json!({"results": [status, {}, {"transferred": []}]}),
                            )
                            .await;
                            if !stop {
                                break;
                            }
                        }
                        _ => panic!("Unexpected RPC: {path}"),
                    }
                }
            });

            tokio::time::timeout(Duration::from_secs(5), async {
                let jobid = start_profile_batch(
                    app.clone(),
                    OperationType::Bisync,
                    ProfileParams {
                        remote_name: "drive".into(),
                        profile_name: "Daily".into(),
                        resync: explicit.then(|| BisyncResyncOptions {
                            backend_name: "Fixture".into(),
                            backend_revision: backend_revision.clone(),
                            path1: "drive:folder".into(),
                            path2: "/target".into(),
                            dry_run,
                            mode: None,
                        }),
                        backend_name: Some("Fixture".into()),
                        source: None,
                        no_cache: None,
                        scoped_targets: None,
                        wizard_execute_id: None,
                        profile_snapshot_id: None,
                        execute_id: None,
                    },
                )
                .await
                .unwrap();
                if stop {
                    stop_job(app.clone(), jobid, Some("Fixture".into()))
                        .await
                        .unwrap();
                }
                let info = cache.wait_until_finished(jobid).await.unwrap();
                assert_eq!(
                    info.status,
                    if stop {
                        JobStatus::Stopped
                    } else {
                        JobStatus::Failed
                    }
                );
                assert_eq!(info.request.is_some(), !explicit);
                assert_eq!(serde_json::to_value(&info).unwrap()["retryable"], !explicit);
                if explicit {
                    assert_eq!(
                        retry_job(app.clone(), jobid).await.unwrap_err(),
                        crate::localized_error!("backendErrors.job.notRetryable")
                    );
                }
                server.await.unwrap();
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn undo_finds_an_unacknowledged_resync_on_its_own_backend() {
        use crate::rclone::commands::job::stop_resync_execution;
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        let fixture = BatchBackend::new(vec![], false).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager = rcman::SettingsManager::builder("undo", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("workflows").with_profiles())
            .build()
            .unwrap();
        let manager = fixture.app.state::<BackendManager>();
        let backend = Backend::new_remote(
            "Original",
            "127.0.0.1",
            listener.local_addr().unwrap().port(),
        );
        manager
            .add(&settings, backend.clone(), Default::default())
            .await
            .unwrap();
        manager
            .set_runtime_info(
                "Original",
                RuntimeInfo {
                    os: Some("linux".into()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            manager
                .job_cache_for("Original")
                .get_jobs()
                .await
                .is_empty()
        );

        let starter = Starter::profile("Keep in sync");
        let metadata = JobMetadata::new("drive", JobType::Bisync, vec![], "")
            .with_starter(Some(starter.clone()));
        let other = metadata
            .clone()
            .with_execute_id(Some("other-run".into()))
            .group_name();
        let mut metadata = metadata.with_execute_id(Some("lost-reply".into()));
        metadata.resync = Some(BisyncResyncOptions {
            backend_name: "Original".into(),
            backend_revision: String::new(),
            path1: "drive:folder".into(),
            path2: "/target".into(),
            dry_run: false,
            mode: None,
        });
        let server = crate::utils::spawn(async move {
            let (stream, path, _) = read_rpc(&listener).await;
            assert_eq!(path, "/operations/stat");
            respond(stream, "200 OK", json!({"item": {"IsDir": true}})).await;
            let (stream, path, body) = read_rpc(&listener).await;
            assert_eq!(path, "/job/batch");
            assert_eq!(body["inputs"][0]["resync"], true);
            let group = body["_group"].as_str().unwrap().to_string();
            // rclone accepted the Resync, but the app received no response.
            drop(stream);

            for attempt in 0..3 {
                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/job/list");
                let ids = if attempt == 0 {
                    json!([])
                } else {
                    json!([7, 8])
                };
                respond(
                    stream,
                    "200 OK",
                    json!({"runningIds": ids, "finishedIds": [], "executeId": "rclone"}),
                )
                .await;
                if attempt == 0 {
                    continue;
                }

                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/job/batch");
                respond(
                    stream,
                    "200 OK",
                    json!({"results": [
                        {"id": 7, "group": group, "finished": false, "executeId": "rclone"},
                        {"id": 8, "group": other, "finished": false, "executeId": "rclone"}
                    ]}),
                )
                .await;

                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/job/stopgroup");
                assert_eq!(body["group"], group);
                if attempt == 1 {
                    respond(
                        stream,
                        "503 Service Unavailable",
                        json!({"error": "unavailable"}),
                    )
                    .await;
                    continue;
                }
                respond(stream, "200 OK", json!({})).await;
                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/job/status");
                assert_eq!(body["jobid"], 7);
                respond(stream, "200 OK", json!({"group": group, "finished": true})).await;
            }
        });

        let common = parse_common_config(
            &json!({"rclone": {"path1": "drive:folder", "path2": "/target"}}),
            &json!({"name": "drive"}),
        )
        .unwrap();
        assert_eq!(
            submit_transfer_batch(
                fixture.app.clone(),
                backend,
                OperationType::Bisync,
                vec![("drive:folder".into(), "/target".into())],
                &common,
                ChainMode::Background,
                metadata,
            )
            .await
            .unwrap_err(),
            crate::localized_error!("backendErrors.job.startUnconfirmed"),
        );
        assert_ne!(manager.get_active_name().await, "Original");
        assert!(
            manager
                .job_cache_for("Original")
                .get_jobs()
                .await
                .is_empty()
        );

        let revision = manager.get("Original").await.unwrap().connection_revision;
        let stop = || {
            stop_resync_execution(
                fixture.app.clone(),
                "Original".into(),
                revision.clone(),
                "lost-reply".into(),
                "drive".into(),
                starter.clone(),
                false,
            )
        };
        assert!(stop().await.is_err());
        assert!(stop().await.is_err());
        stop().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wizard_preview_recovers_with_or_without_a_started_rclone_job() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{
            engine::AutomationScheduler, runtime::RuntimeTasks, watcher::WatcherManager,
        };
        use crate::services::flow::quick_run::{
            commands::{
                create_quick_run, get_quick_run, recover_quick_run_preview, start_quick_run,
                update_quick_run,
            },
            types::{QuickRunInput, QuickRunPreview},
        };
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use tokio::sync::oneshot;

        for (restarted, submitted_start, has_job, finished, hang) in [
            (false, false, false, false, false),
            (false, true, true, false, false),
            (false, true, true, false, true),
            (false, true, true, true, false),
            (true, true, true, false, false),
            (true, true, false, false, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend = Backend::new_remote(
                "Fixture",
                "127.0.0.1",
                listener.local_addr().unwrap().port(),
            );
            let directory = tempfile::tempdir().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("recover-preview", "1.0.0")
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
                .add(&settings, backend.clone(), Default::default())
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
            let cache = manager.job_cache_for("Fixture");
            let app = AppHandle::default();
            app.manage(settings);
            let backend_revision = manager.get_active().await.connection_revision;
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RuntimeTasks::default());
            app.manage(AutomationScheduler::new());
            app.manage(WatcherManager::new());
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));
            let preview = || QuickRunPreview {
                backend_name: "Fixture".into(),
                execute_id: "preview-exec".into(),
                profile: false,
            };
            let resync = || BisyncResyncOptions {
                backend_name: "Fixture".into(),
                backend_revision: backend_revision.clone(),
                path1: "drive:folder".into(),
                path2: "/target".into(),
                dry_run: true,
                mode: None,
            };

            let input = QuickRunInput {
                id: None,
                name: "Preview".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({"rclone": {"path1": "drive:folder", "path2": "/target", "dry_run": true}}),
            };
            let create = |input, preview| {
                create_quick_run(
                    app.clone(),
                    input,
                    Some("Fixture".into()),
                    Some(true),
                    preview,
                    Some(backend_revision.clone()),
                    None,
                )
            };
            let permanent = create(input.clone(), None).await.unwrap().quick_run.id;
            let temporary = create(input.clone(), Some(preview()))
                .await
                .unwrap()
                .quick_run
                .id;
            let mut without_dry_run = input.clone();
            without_dry_run.config["rclone"]["dry_run"] = json!(false);
            let unsafe_owner = QuickRunPreview {
                execute_id: "preview-unsafe".into(),
                ..preview()
            };
            let unsafe_preview = create(without_dry_run, Some(unsafe_owner.clone()))
                .await
                .unwrap()
                .quick_run
                .id;
            let settings = app.state::<AppSettingsManager>();
            assert!(
                recover_quick_run_preview(app.clone(), permanent.clone(), preview())
                    .await
                    .is_err()
            );
            assert!(
                start_quick_run(
                    app.clone(),
                    permanent.clone(),
                    Some(resync()),
                    Some(preview()),
                    None
                )
                .await
                .is_err()
            );
            let wrong_preview = QuickRunPreview {
                execute_id: "another-execution".into(),
                ..preview()
            };
            assert!(
                recover_quick_run_preview(app.clone(), temporary.clone(), wrong_preview.clone())
                    .await
                    .is_err()
            );
            assert!(
                start_quick_run(
                    app.clone(),
                    temporary.clone(),
                    Some(resync()),
                    Some(wrong_preview),
                    None
                )
                .await
                .is_err()
            );
            assert!(
                start_quick_run(app.clone(), temporary.clone(), None, None, None)
                    .await
                    .is_err()
            );
            let mut edited = input.clone();
            edited.id = Some(temporary.clone());
            edited.config["rclone"]["path2"] = json!("/another-target");
            assert!(update_quick_run(app.clone(), edited).await.is_err());
            let manager = app.state::<BackendManager>();
            let previews = manager.preview_runs_for("Fixture");
            assert_eq!(
                previews.lock().await.active["preview-exec"].record.config["rclone"]["path2"],
                "/target"
            );
            assert!(
                start_quick_run(
                    app.clone(),
                    unsafe_preview.clone(),
                    None,
                    Some(unsafe_owner),
                    None
                )
                .await
                .is_err()
            );
            assert!(previews.lock().await.active.contains_key("preview-unsafe"));
            assert!(get_quick_run(&settings, &permanent).unwrap().is_some());
            // None of these requests should have reached rclone.
            assert!(
                tokio::time::timeout(Duration::from_millis(25), listener.accept())
                    .await
                    .is_err()
            );

            let (submitted, submission_started) = oneshot::channel();
            let (release_submission, submission_released) = oneshot::channel();
            let server = crate::utils::spawn(async move {
                if !submitted_start {
                    return listener;
                }
                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/operations/stat");
                respond(stream, "200 OK", json!({"item": {"IsDir": true}})).await;
                let (start_stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/job/batch");
                assert_eq!(body["inputs"][0]["resync"], true);
                assert_eq!(body["_async"], true);
                let group = body["_group"].as_str().unwrap().to_owned();
                submitted.send(()).unwrap();
                tokio::select! {
                    biased;
                    result = submission_released => result.unwrap(),
                    request = listener.accept() => panic!("Recovery contacted rclone during submission: {:?}", request.unwrap().1),
                }
                let stalled_start = if hang {
                    Some(start_stream)
                } else {
                    drop(start_stream);
                    None
                };
                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/job/list");
                drop(stalled_start);
                // A failed live query cannot prove absence even though the app cache is empty.
                let stalled_list = if hang {
                    Some(stream)
                } else {
                    respond(
                        stream,
                        "500 Internal Server Error",
                        json!({"error": "unavailable"}),
                    )
                    .await;
                    None
                };
                if !restarted {
                    let (stream, path, _) = read_rpc(&listener).await;
                    assert_eq!(path, "/job/list");
                    // The daemon has not registered the submitted job yet.
                    respond(
                        stream,
                        "200 OK",
                        json!({"finishedIds": [], "runningIds": [], "executeId": "rclone-session"}),
                    )
                    .await;
                }
                drop(stalled_list);
                let (stream, path, _) = read_rpc(&listener).await;
                assert_eq!(path, "/job/list");
                respond(
                    stream,
                    "200 OK",
                    json!({"finishedIds": if has_job && finished { json!([7]) } else { json!([]) }, "runningIds": if has_job && !finished { json!([7]) } else { json!([]) }, "executeId": "rclone-session"}),
                )
                .await;
                if has_job {
                    let (stream, path, body) = read_rpc(&listener).await;
                    let status = json!({"id": 7, "group": group, "finished": finished, "executeId": "rclone-session"});
                    if finished {
                        assert_eq!(path, "/job/status");
                        assert_eq!(body["jobid"], 7);
                        respond(stream, "200 OK", status).await;
                        return listener;
                    }
                    assert_eq!(path, "/job/batch");
                    assert_eq!(body["inputs"], json!([{"_path": "job/status", "jobid": 7}]));
                    respond(stream, "200 OK", json!({"results": [status]})).await;
                    let (stream, path, body) = read_rpc(&listener).await;
                    assert_eq!(path, "/job/stopgroup");
                    assert_eq!(body["group"], group);
                    respond(stream, "200 OK", json!({})).await;
                    for finished in [false, true] {
                        let (stream, path, body) = read_rpc(&listener).await;
                        assert_eq!(path, "/job/status");
                        assert_eq!(body["jobid"], 7);
                        respond(
                            stream,
                            "200 OK",
                            json!({"group": group, "finished": finished}),
                        )
                        .await;
                    }
                }
                listener
            });

            tokio::time::timeout(Duration::from_secs(if hang { 25 } else { 7 }), async {
                let recovery = recover_quick_run_preview(app.clone(), temporary.clone(), preview());
                tokio::pin!(recovery);
                if submitted_start {
                    let start = crate::utils::spawn(start_quick_run(
                        app.clone(), temporary.clone(), Some(resync()), Some(preview()), None
                    ));
                    submission_started.await.unwrap();

                    assert!(previews.try_lock().is_err(), "Start released the preview lock before submission ended");
                    assert!(
                        tokio::time::timeout(Duration::from_millis(100), recovery.as_mut()).await.is_err(),
                        "Recovery ran before submission ended",
                    );

                    release_submission.send(()).unwrap();
                    assert_eq!(
                        start.await.unwrap().unwrap_err(),
                        crate::localized_error!("backendErrors.job.startUnconfirmed"),
                    );
                }
                assert!(cache.get_jobs().await.is_empty());
                if submitted_start {
                    assert_eq!(recovery.await.unwrap_err(), crate::localized_error!("backendErrors.job.lost"));
                    assert!(previews.lock().await.active.contains_key("preview-exec"));
                } else {
                    recovery.await.unwrap();
                }
                if restarted {
                    let restarted_app = AppHandle::default();
                    let restarted_manager = BackendManager::new();
                    restarted_manager.add(settings.inner(), backend, Default::default()).await.unwrap();
                    let registry = restarted_manager.preview_runs_for("Fixture");
                    assert!(registry.lock().await.active.is_empty());
                    restarted_app.manage(restarted_manager);
                    restarted_app.manage(RcloneState::new(
                        reqwest::Client::new(),
                        Arc::new(RoutingTransport::new(restarted_app.clone())),
                    ));
                    let recovery = recover_quick_run_preview(restarted_app, temporary.clone(), preview()).await;
                    if has_job {
                        recovery.unwrap();
                        assert_eq!(
                            registry.lock().await.recovered["preview-exec"].quick_run_id,
                            temporary
                        );
                    } else {
                        assert_eq!(recovery.unwrap_err(), crate::localized_error!("backendErrors.job.lost"));
                        assert!(registry.lock().await.recovered.is_empty());
                    }
                    let listener = server.await.unwrap();
                    assert!(tokio::time::timeout(Duration::from_millis(25), listener.accept()).await.is_err());
                    return;
                }
                if submitted_start {
                    assert_eq!(
                        recover_quick_run_preview(app.clone(), temporary.clone(), preview()).await.unwrap_err(),
                        crate::localized_error!("backendErrors.job.lost"),
                    );
                    assert!(previews.lock().await.active.contains_key("preview-exec"));
                    assert_eq!(
                        start_quick_run(app.clone(), temporary.clone(), Some(resync()), Some(preview()), None)
                            .await.unwrap_err(),
                        crate::localized_error!("backendErrors.job.startUnconfirmed"),
                    );
                    recover_quick_run_preview(app.clone(), temporary.clone(), preview()).await.unwrap();
                }
                assert!(!previews.lock().await.active.contains_key("preview-exec"));
                // A delayed start cannot use the record after recovery has released the lock.
                assert_eq!(
                    start_quick_run(app.clone(), temporary.clone(), Some(resync()), Some(preview()), None)
                        .await.unwrap_err(),
                    crate::localized_error!("backendErrors.automation.quickRunNotFound", "id" => temporary),
                );
                let listener = server.await.unwrap();
                // The first recovery's reply was lost. Only the owning preview can use its confirmation.
                recover_quick_run_preview(app.clone(), temporary.clone(), preview()).await.unwrap();
                assert!(recover_quick_run_preview(app.clone(), permanent.clone(), preview()).await.is_err());
                let wrong_backend = QuickRunPreview { backend_name: "Local".into(), ..preview() };
                assert!(recover_quick_run_preview(app.clone(), temporary, wrong_backend).await.is_err());
                assert!(create(input, Some(preview())).await.is_err());
                assert!(get_quick_run(&settings, &permanent).unwrap().is_some());
                assert!(tokio::time::timeout(Duration::from_millis(25), listener.accept()).await.is_err());
            }).await.unwrap();
        }
    }

    #[tokio::test]
    async fn bisync_confirms_the_backend_ordered_unexpanded_paths_and_dry_run() {
        use crate::rclone::commands::{mount::mount_remote_profile, serve::start_serve_profile};
        use crate::services::flow::quick_run::{commands::start_quick_run, types::QuickRun};
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend =
            Backend::new_remote("NAS", "127.0.0.1", listener.local_addr().unwrap().port());
        let (record, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let server = crate::utils::spawn(async move {
            loop {
                let (stream, path, body) = read_rpc(&listener).await;
                let (status, response) = match path.as_str() {
                    "/operations/stat" => ("200 OK", json!({"item": {"IsDir": true}})),
                    _ => (
                        "500 Internal Server Error",
                        json!({"error": "batch captured"}),
                    ),
                };
                record.send((path, body)).unwrap();
                respond(stream, status, response).await;
            }
        });
        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager = rcman::SettingsManager::builder("bisync-test", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("workflows").with_profiles())
            .build()
            .unwrap();
        let manager = BackendManager::new();
        manager
            .add(&settings, backend, Default::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "NAS").await.unwrap();
        manager
            .set_runtime_info(
                "NAS",
                RuntimeInfo {
                    os: Some("linux".into()),
                    ..Default::default()
                },
            )
            .await;
        let backend = manager.get_active().await;
        let config = json!({"app": {}, "rclone": {
            "path1": "drive:$(os)", "path2": "/target", "dry_run": false
        }});
        settings
            .sub_settings("remotes")
            .unwrap()
            .set("drive", &json!({"bisyncConfigs": {"Daily": config}}))
            .unwrap();
        let quick_runs = settings.sub_settings("quick_runs").unwrap();
        for (id, operation_type) in [
            ("bisync", OperationType::Bisync),
            ("mount", OperationType::Mount),
            ("serve", OperationType::Serve),
        ] {
            quick_runs
                .set(
                    id,
                    &QuickRun {
                        id: id.into(),
                        name: id.into(),
                        description: None,
                        remote_name: "drive".into(),
                        operation_type,
                        config: config.clone(),
                    },
                )
                .unwrap();
        }
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(RcloneState::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        let params = ProfileParams {
            remote_name: "drive".into(),
            profile_name: "Daily".into(),
            backend_name: None,
            source: Some(Origin::Dashboard),
            no_cache: None,
            scoped_targets: None,
            wizard_execute_id: None,
            profile_snapshot_id: None,
            execute_id: None,
            resync: None,
        };
        let request = BisyncResyncOptions {
            backend_name: backend.name.clone(),
            backend_revision: backend.connection_revision.clone(),
            path1: "drive:$(os)".into(),
            path2: "/target".into(),
            dry_run: false,
            mode: None,
        };
        for (request, error) in [
            (
                BisyncResyncOptions {
                    backend_name: "Local".into(),
                    ..request.clone()
                },
                "Backend selection changed",
            ),
            (
                BisyncResyncOptions {
                    path1: "drive:linux".into(),
                    ..request.clone()
                },
                "bisyncTargetChanged",
            ),
            (
                BisyncResyncOptions {
                    path2: "/other".into(),
                    ..request.clone()
                },
                "bisyncTargetChanged",
            ),
            (
                BisyncResyncOptions {
                    dry_run: true,
                    ..request.clone()
                },
                "bisyncTargetChanged",
            ),
        ] {
            let profile = ProfileParams {
                resync: Some(request.clone()),
                ..params.clone()
            };
            assert!(
                start_profile_batch(app.clone(), OperationType::Bisync, profile)
                    .await
                    .unwrap_err()
                    .contains(error)
            );
            assert!(
                start_quick_run(app.clone(), "bisync".into(), Some(request), None, None)
                    .await
                    .unwrap_err()
                    .contains(error)
            );
            assert!(requests.try_recv().is_err());
        }
        for source in [Origin::Automation, Origin::Startup, Origin::Workflow] {
            let denied = ProfileParams {
                source: Some(source),
                resync: Some(request.clone()),
                ..params.clone()
            };
            assert!(
                start_profile_batch(app.clone(), OperationType::Bisync, denied)
                    .await
                    .unwrap_err()
                    .contains("invalidFlags")
            );
        }
        let confirmed = ProfileParams {
            resync: Some(request.clone()),
            ..params
        };
        let different_backend = ProfileParams {
            backend_name: Some("Local".into()),
            ..confirmed.clone()
        };
        assert_eq!(
            start_profile_batch(app.clone(), OperationType::Bisync, different_backend)
                .await
                .unwrap_err(),
            invalid_option("resync")
        );
        assert!(
            start_profile_batch(app.clone(), OperationType::Sync, confirmed.clone())
                .await
                .unwrap_err()
                .contains("invalidFlags")
        );
        assert!(
            mount_remote_profile(app.clone(), confirmed.clone())
                .await
                .unwrap_err()
                .contains("invalidFlags")
        );
        assert!(
            start_serve_profile(app.clone(), confirmed.clone())
                .await
                .err()
                .unwrap()
                .contains("invalidFlags")
        );
        for id in ["mount", "serve"] {
            assert!(
                start_quick_run(app.clone(), id.into(), Some(request.clone()), None, None)
                    .await
                    .unwrap_err()
                    .contains("invalidFlags")
            );
        }
        let qr = crate::services::automation::runtime::quick_run(&app, "bisync").unwrap();
        let workflow =
            crate::utils::types::starter::WorkflowRun::new("wf", "Workflow", "node", vec![]);
        assert!(
            crate::services::flow::quick_run::commands::start_quick_run_snapshot(
                app.clone(),
                backend.clone(),
                qr,
                Some(workflow),
                None,
                Some(request.clone()),
                None,
            )
            .await
            .unwrap_err()
            .contains("invalidFlags")
        );
        assert!(requests.try_recv().is_err());

        let manager = app.state::<BackendManager>();
        manager.update("NAS", backend.clone()).await.unwrap();
        assert_eq!(
            manager.get_active().await.connection_revision,
            request.backend_revision
        );
        manager
            .update(
                "NAS",
                Backend {
                    config_path: Some("/changed.conf".into()),
                    ..backend
                },
            )
            .await
            .unwrap();
        let changed = manager.get_active().await;
        assert_ne!(changed.connection_revision, request.backend_revision);
        let start_profile = |resync| {
            start_profile_batch(
                app.clone(),
                OperationType::Bisync,
                ProfileParams {
                    resync: Some(resync),
                    ..confirmed.clone()
                },
            )
        };
        let start_quick =
            |resync| start_quick_run(app.clone(), "bisync".into(), Some(resync), None, None);
        let target_changed =
            crate::localized_error!("backendErrors.operations.bisyncTargetChanged");
        assert_eq!(
            start_profile(request.clone()).await.unwrap_err(),
            target_changed
        );
        assert_eq!(
            start_quick(request.clone()).await.unwrap_err(),
            target_changed
        );
        assert!(requests.try_recv().is_err());

        let scoped = |mut args: Value| {
            args["backendName"] = json!(&request.backend_name);
            args["backendRevision"] = json!(&request.backend_revision);
            args
        };
        let settings = app.state::<AppSettingsManager>();
        let remotes = settings.sub_settings("remotes").unwrap();
        let saved_remote = remotes.get_value("drive").unwrap();
        let presets = settings.sub_settings("quick_runs").unwrap();
        let preset_ids = presets.list().unwrap();
        for (command, args) in [
            ("mkdir", json!({"remote": "/", "path": "unconfirmed"})),
            (
                "save_remote_settings",
                json!({"remoteName": "drive", "settings": {"bisyncConfigs": {}}}),
            ),
            (
                "create_quick_run",
                json!({"quickRun": {
                    "name": "Unconfirmed", "operationType": "bisync", "remoteName": "drive", "config": config,
                }}),
            ),
            ("delete_quick_run", json!({"quickRunId": "bisync"})),
        ] {
            assert_eq!(
                crate::app::dispatch::bridge_dispatch(&app, command, scoped(args))
                    .await
                    .unwrap_err(),
                json!(target_changed),
                "{command}"
            );
        }
        assert_eq!(remotes.get_value("drive").unwrap(), saved_remote);
        assert_eq!(presets.list().unwrap(), preset_ids);
        assert!(
            requests.try_recv().is_err(),
            "stale setup must not send mkdir"
        );

        // The same commands reach this listener when the confirmation matches.
        let current = BisyncResyncOptions {
            backend_revision: changed.connection_revision,
            ..request
        };
        assert!(
            start_profile(current.clone())
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        assert!(
            start_quick(current)
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        let submitted = std::iter::from_fn(|| requests.try_recv().ok())
            .filter(|(path, _)| path == "/job/batch")
            .count();
        assert_eq!(submitted, 2);
        server.abort();
    }

    #[tokio::test]
    async fn wizard_stops_a_started_preview_on_its_original_connection_after_an_edit() {
        use crate::rclone::commands::job::stop_resync_execution;
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::flow::quick_run::{
            commands::{
                create_quick_run, recover_quick_run_preview, start_quick_run, stop_quick_run,
            },
            types::{QuickRunInput, QuickRunPreview},
        };
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};

        let original = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replacement = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend =
            Backend::new_remote("NAS", "127.0.0.1", original.local_addr().unwrap().port());
        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager =
            rcman::SettingsManager::builder("preview-owner", "1.0.0")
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
            .add(&settings, backend, Default::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "NAS").await.unwrap();
        manager
            .set_runtime_info(
                "NAS",
                RuntimeInfo {
                    os: Some("linux".into()),
                    ..Default::default()
                },
            )
            .await;
        let owner = manager.get_active().await;
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(AutomationsCache::new());
        app.manage(RcloneState::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));
        let preview = QuickRunPreview {
            backend_name: "NAS".into(),
            execute_id: "preview-exec".into(),
            profile: false,
        };
        let input = QuickRunInput {
            id: None,
            name: "Preview".into(),
            description: None,
            operation_type: OperationType::Bisync,
            remote_name: "drive".into(),
            config: json!({"rclone": {"path1": "drive:folder", "path2": "/target", "dry_run": true}}),
        };
        let record = create_quick_run(
            app.clone(),
            input,
            None,
            None,
            Some(preview.clone()),
            Some(owner.connection_revision.clone()),
            None,
        )
        .await
        .unwrap()
        .quick_run;
        let resync = BisyncResyncOptions {
            backend_name: "NAS".into(),
            backend_revision: owner.connection_revision.clone(),
            path1: "drive:folder".into(),
            path2: "/target".into(),
            dry_run: true,
            mode: None,
        };
        let replacement_port = replacement.local_addr().unwrap().port();
        let (unexpected, mut traffic) = tokio::sync::mpsc::unbounded_channel();
        let other_server = crate::utils::spawn(async move {
            loop {
                let (stream, path, _) = read_rpc(&replacement).await;
                unexpected.send(path).unwrap();
                respond(
                    stream,
                    "200 OK",
                    json!({"runningIds": [], "finishedIds": [], "executeId": "replacement"}),
                )
                .await;
            }
        });
        let (stopped, mut stop_requests) = tokio::sync::mpsc::unbounded_channel();
        let original_server = crate::utils::spawn(async move {
            let mut group = Value::Null;
            let mut status_attempts = 0;
            let mut finished = false;
            loop {
                let (stream, path, body) = read_rpc(&original).await;
                let status = json!({"id": 7, "group": group, "finished": finished, "success": false, "executeId": "original"});
                let response = match path.as_str() {
                    "/operations/stat" => json!({"item": {"IsDir": true}}),
                    "/job/batch" if body["_async"] == true => {
                        group = body["_group"].clone();
                        json!({"jobid": 7})
                    }
                    "/job/batch" => json!({"results": [status, {}, {"transferred": []}]}),
                    "/job/status" => {
                        status_attempts += 1;
                        if status_attempts == 1 {
                            respond(
                                stream,
                                "500 Internal Server Error",
                                json!({"error": "unavailable"}),
                            )
                            .await;
                            continue;
                        }
                        status
                    }
                    "/job/stopgroup" => {
                        assert_eq!(body["group"], group);
                        stopped.send(()).unwrap();
                        finished = true;
                        json!({})
                    }
                    _ => panic!("Unexpected request: {path}"),
                };
                respond(stream, "200 OK", response).await;
            }
        });

        tokio::time::timeout(Duration::from_secs(6), async {
            let execution = start_quick_run(
                app.clone(),
                record.id.clone(),
                Some(resync),
                Some(preview.clone()),
                None,
            )
            .await
            .unwrap();
            assert_eq!(execution.job_id, Some(7));
            let manager = app.state::<BackendManager>();
            manager
                .update(
                    "NAS",
                    Backend {
                        port: replacement_port,
                        ..owner.clone()
                    },
                )
                .await
                .unwrap();

            // Only the original endpoint can confirm the preview's status.
            let lost = crate::localized_error!("backendErrors.job.lost");
            assert_eq!(
                stop_quick_run(
                    app.clone(),
                    record.id.clone(),
                    execution.job_id,
                    Some("NAS".into()),
                    Some(execution.execute_id.clone()),
                    Some(true),
                    None,
                )
                .await
                .unwrap_err(),
                lost
            );
            assert_eq!(
                stop_resync_execution(
                    app.clone(),
                    "NAS".into(),
                    owner.connection_revision,
                    execution.execute_id,
                    "drive".into(),
                    execution.starter.unwrap(),
                    true
                )
                .await
                .unwrap_err(),
                lost
            );
            assert!(stop_requests.try_recv().is_err());

            recover_quick_run_preview(app, record.id, preview)
                .await
                .unwrap();
            assert_eq!(stop_requests.recv().await, Some(()));
            assert!(
                traffic.try_recv().is_err(),
                "the replacement connection received a request"
            );
        })
        .await
        .unwrap();
        original_server.abort();
        other_server.abort();
    }

    #[tokio::test]
    async fn stopping_a_quick_run_automation_stops_its_first_job_and_ends_the_chain() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::{commands::stop_automation, engine::execute_automation};
        use crate::services::flow::quick_run::types::QuickRun;
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use crate::utils::types::jobs::JobStatus;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend =
            Backend::new_remote("NAS", "127.0.0.1", listener.local_addr().unwrap().port());
        let directory = tempfile::tempdir().unwrap();
        let settings: AppSettingsManager = rcman::SettingsManager::builder("stop-chain", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("workflows").with_profiles())
            .build()
            .unwrap();
        let manager = BackendManager::new();
        manager
            .add(&settings, backend, Default::default())
            .await
            .unwrap();
        manager.switch_to(&settings, "NAS").await.unwrap();
        manager
            .set_runtime_info(
                "NAS",
                RuntimeInfo {
                    os: Some("linux".into()),
                    ..Default::default()
                },
            )
            .await;
        let preset = QuickRun {
            id: "chain".into(),
            name: "Move".into(),
            description: None,
            remote_name: "drive".into(),
            operation_type: OperationType::Move,
            config: json!({
                "app": {"cronEnabled": true, "cronExpression": "0 0 1 1 *"},
                "rclone": {"srcFs": ["drive:first", "drive:second"], "dstFs": "target:backup"}
            }),
        };
        settings
            .sub_settings("quick_runs")
            .unwrap()
            .set(&preset.id, &preset)
            .unwrap();
        let automations = AutomationsCache::new();
        assert_eq!(
            automations
                .load_from_quick_runs(&[preset], "NAS")
                .await
                .unwrap()
                .added
                .len(),
            1
        );
        let jobs = manager.job_cache_for("NAS");
        let app = AppHandle::default();
        app.manage(settings);
        app.manage(manager);
        app.manage(automations.clone());
        app.manage(RcloneState::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));
        let (record, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let server = crate::utils::spawn(async move {
            loop {
                let (stream, path, body) = read_rpc(&listener).await;
                let response = match path.as_str() {
                    "/operations/stat" => json!({"item": {"IsDir": true}}),
                    "/sync/move" => {
                        record.send((path, body)).unwrap();
                        json!({"jobid": 7})
                    }
                    "/job/batch" => json!({"results": [
                        {"finished": false, "executeId": "fixture"}, {}, {"transferred": []}
                    ]}),
                    "/job/stop" => {
                        record.send((path, body)).unwrap();
                        json!({})
                    }
                    _ => panic!("Unexpected request: {path}"),
                };
                respond(stream, "200 OK", response).await;
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            assert!(execute_automation("chain", &app, None).await.unwrap());
            let automation = automations.get_automation("chain").await.unwrap();
            assert_eq!(automation.current_job_id.as_deref(), Some("7"));
            assert_ne!(
                jobs.get_job(7).await.unwrap().execute_id,
                automation.execution_id
            );
            let (path, body) = requests.recv().await.unwrap();
            assert_eq!(path, "/sync/move");
            assert_eq!(body["srcFs"], "drive:second");

            stop_automation(app, "chain".into()).await.unwrap();
            assert_eq!(
                requests.recv().await.unwrap(),
                ("/job/stop".into(), json!({"jobid": 7}))
            );
            loop {
                let automation = automations.get_automation("chain").await.unwrap();
                if automation.execution_id.is_none() {
                    assert_eq!(automation.stopped_count, 1);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(jobs.get_job(7).await.unwrap().status, JobStatus::Stopped);
            assert!(
                requests.try_recv().is_err(),
                "the second move should never be submitted"
            );
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn background_bisync_launches_do_not_forward_resync_flags() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::automation::engine::{WatchTrigger, execute_automation};
        use crate::services::flow::quick_run::types::QuickRun;
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use crate::utils::types::state::RcApiEngine;
        use std::collections::HashSet;
        use std::path::PathBuf;

        let scenarios: &[&str] = &[
            "profile-cron",
            "profile-watch",
            "profile-startup",
            #[cfg(feature = "tray")]
            "profile-tray",
            "quick-run-cron",
            "quick-run-watch",
            #[cfg(feature = "tray")]
            "quick-run-tray",
        ];

        for scenario in scenarios {
            let mut runner = BatchBackend::new(vec![("folder", Ok(true))], true).await;
            let directory = tempfile::tempdir().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("bisync-test", "1.0.0")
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
            let manager = runner.app.state::<BackendManager>();
            let backend_name = &runner.backend.name;
            manager
                .add(&settings, runner.backend.clone(), Default::default())
                .await
                .unwrap();
            manager.switch_to(&settings, backend_name).await.unwrap();
            let remote = json!({"bisyncConfigs": {"Daily": {
                "app": {
                    "autoStart": true,
                    "cronEnabled": true,
                    "cronExpression": "0 0 1 1 *",
                    "watchEnabled": true
                },
                "rclone": {"path1": "drive:folder", "path2": "/target", "resync": true, "resyncMode": "path2"}
            }}});
            settings
                .sub_settings("remotes")
                .unwrap()
                .set("drive", &remote)
                .unwrap();
            let quick_run = QuickRun {
                id: "qr-bg-bisync".into(),
                name: "Daily Quick Run".into(),
                description: None,
                remote_name: "drive".into(),
                operation_type: OperationType::Bisync,
                config: json!({
                    "app": {
                        "autoStart": true,
                        "cronEnabled": true,
                        "cronExpression": "0 0 1 1 *",
                        "watchEnabled": true
                    },
                    "rclone": {
                        "path1": "drive:folder",
                        "path2": "/target",
                        "resync": true,
                        "resyncMode": "path2"
                    }
                }),
            };
            settings
                .sub_settings("quick_runs")
                .unwrap()
                .set(&quick_run.id, &quick_run)
                .unwrap();
            runner.app.manage(settings);
            let remotes =
                HashMap::from([("drive".to_owned(), serde_json::from_value(remote).unwrap())]);
            let cache = AutomationsCache::new();
            let loaded_profiles = cache
                .load_from_remote_configs(&remotes, backend_name)
                .await
                .unwrap();
            let loaded_qrs = cache
                .load_from_quick_runs(&[quick_run], backend_name)
                .await
                .unwrap();
            runner.app.manage(cache);

            match *scenario {
                "profile-cron" => {
                    let error = execute_automation(&loaded_profiles.added[0].id, &runner.app, None)
                        .await
                        .unwrap_err();
                    assert!(error.contains("batch captured"));
                }
                "profile-watch" => {
                    let trigger = WatchTrigger {
                        args: loaded_profiles.added[0].args.clone(),
                        changed_paths: HashSet::from([PathBuf::from("/target/file.txt")]),
                    };
                    let error = execute_automation(
                        &loaded_profiles.added[0].id,
                        &runner.app,
                        Some(trigger),
                    )
                    .await
                    .unwrap_err();
                    assert!(error.contains("batch captured"));
                }
                "profile-startup" => {
                    let mut engine = RcApiEngine::default();
                    engine.mark_running();
                    runner.app.manage(engine.phase_watch());
                    crate::services::lifecycle::startup::autostart_profiles(
                        runner.app.clone(),
                        Some((runner.backend.clone(), remotes)),
                    )
                    .await;
                }
                #[cfg(feature = "tray")]
                "profile-tray" => {
                    use crate::services::tray::{action::TrayAction, actions::handle_menu_id};
                    let action = TrayAction::StartProfile(
                        OperationType::Bisync,
                        "drive".into(),
                        "Daily".into(),
                    );
                    handle_menu_id(&runner.app, &action.to_id());
                }
                "quick-run-cron" => {
                    let error = execute_automation(&loaded_qrs.added[0].id, &runner.app, None)
                        .await
                        .unwrap_err();
                    assert!(error.contains("batch captured"));
                }
                "quick-run-watch" => {
                    let trigger = WatchTrigger {
                        args: loaded_qrs.added[0].args.clone(),
                        changed_paths: HashSet::from([PathBuf::from("/target/file.txt")]),
                    };
                    let error =
                        execute_automation(&loaded_qrs.added[0].id, &runner.app, Some(trigger))
                            .await
                            .unwrap_err();
                    assert!(error.contains("batch captured"));
                }
                #[cfg(feature = "tray")]
                "quick-run-tray" => {
                    use crate::services::tray::{action::TrayAction, actions::handle_menu_id};
                    let action = TrayAction::StartQuickRun("qr-bg-bisync".into());
                    handle_menu_id(&runner.app, &action.to_id());
                }
                _ => unreachable!(),
            }

            let requests = runner.requests().await;
            let (endpoint, body) = &requests[1];
            assert_eq!(endpoint, "/job/batch", "{scenario}");
            let input = &body["inputs"][0];
            assert_eq!(input["_path"], "sync/bisync", "{scenario}");
            assert!(input.get("resync").is_none(), "{scenario}");
            assert!(input.get("resyncMode").is_none(), "{scenario}");
        }
    }

    #[tokio::test]
    async fn bisync_wizard_preview_uses_real_bisync_and_rejects_missing_or_invalid_path1() {
        use crate::services::flow::quick_run::{
            commands::{create_quick_run, start_quick_run},
            types::{QuickRunInput, QuickRunPreview},
        };

        async fn setup_app(port: u16, dir: &std::path::Path) -> (AppHandle, String) {
            use crate::rclone::state::automations::AutomationsCache;
            use crate::services::settings::{AppSettingsManager, schema::AppSettings};

            let backend = Backend::new_remote("Fixture", "127.0.0.1", port);
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("preview-missing-path", "1.0.0")
                    .with_config_dir(dir)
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
                .add(&settings, backend, Default::default())
                .await
                .unwrap();
            manager.switch_to(&settings, "Fixture").await.unwrap();
            manager
                .set_runtime_info(
                    "Fixture",
                    RuntimeInfo {
                        os: Some(std::env::consts::OS.into()),
                        ..Default::default()
                    },
                )
                .await;
            let rev = manager.get_active().await.connection_revision;
            let app = AppHandle::default();
            app.manage(settings);
            app.manage(manager);
            app.manage(AutomationsCache::new());
            app.manage(RcloneState::new(
                reqwest::Client::new(),
                Arc::new(RoutingTransport::new(app.clone())),
            ));
            (app, rev)
        }

        let directory = tempfile::tempdir().unwrap();
        let existing_local = directory.path().join("existing-folder");
        std::fs::create_dir(&existing_local).unwrap();
        let existing_path = existing_local.to_string_lossy().to_string();
        let missing_local = directory.path().join("uncreated-folder");
        assert!(!missing_local.exists());
        let missing_path = missing_local.to_string_lossy().to_string();

        // 1. Existing local path1 runs genuine sync/bisync with resync, chosen mode and dryRun.
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (app, rev) =
                setup_app(listener.local_addr().unwrap().port(), directory.path()).await;
            let preview = QuickRunPreview {
                backend_name: "Fixture".into(),
                execute_id: "preview-existing".into(),
                profile: false,
            };
            let created = create_quick_run(
                app.clone(),
                QuickRunInput {
                    id: None,
                    name: "Preview".into(),
                    description: None,
                    operation_type: OperationType::Bisync,
                    remote_name: "drive".into(),
                    config: json!({
                        "rclone": {
                            "path1": existing_path,
                            "path2": "drive:folder",
                            "dry_run": true
                        }
                    }),
                },
                Some("Fixture".into()),
                Some(true),
                Some(preview.clone()),
                Some(rev.clone()),
                None,
            )
            .await
            .unwrap();
            let resync = BisyncResyncOptions {
                backend_name: "Fixture".into(),
                backend_revision: rev,
                path1: existing_path.clone(),
                path2: "drive:folder".into(),
                dry_run: true,
                mode: Some(crate::utils::types::remotes::BisyncResyncMode::Path2),
            };
            let expected_path1 = existing_path.clone();
            let server = crate::utils::spawn(async move {
                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/operations/stat");
                assert_eq!(body["remote"], "existing-folder");
                respond(stream, "200 OK", json!({"item": {"IsDir": true}})).await;

                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/job/batch");
                let input = &body["inputs"][0];
                assert_eq!(input["_path"], "sync/bisync");
                assert_eq!(input["path1"], expected_path1);
                assert_eq!(input["path2"], "drive:folder");
                assert_eq!(input["resync"], true);
                assert_eq!(input["resyncMode"], "path2");
                assert_eq!(input["dryRun"], true);
                assert_eq!(input["dry_run"], true);
                respond(stream, "200 OK", json!({"jobid": 11})).await;
            });

            let exec = start_quick_run(
                app.clone(),
                created.quick_run.id,
                Some(resync),
                Some(preview),
                None,
            )
            .await
            .unwrap();
            server.await.unwrap();
            assert_eq!(exec.job_id, Some(11));
            let job = app
                .state::<BackendManager>()
                .job_cache_for("Fixture")
                .get_job(11)
                .await
                .unwrap();
            assert!(job.request.is_none());
        }

        // 2. Missing local path1, existing file, and access error are all rejected without
        //    submitting job/batch or creating anything on disk.
        for case in ["missing-local", "file", "access-error"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let case_dir = tempfile::tempdir().unwrap();
            let (app, rev) =
                setup_app(listener.local_addr().unwrap().port(), case_dir.path()).await;
            let preview = QuickRunPreview {
                backend_name: "Fixture".into(),
                execute_id: format!("preview-{case}"),
                profile: false,
            };
            let created = create_quick_run(
                app.clone(),
                QuickRunInput {
                    id: None,
                    name: "Preview".into(),
                    description: None,
                    operation_type: OperationType::Bisync,
                    remote_name: "drive".into(),
                    config: json!({
                        "rclone": {
                            "path1": missing_path,
                            "path2": "drive:folder",
                            "dry_run": true
                        }
                    }),
                },
                Some("Fixture".into()),
                Some(true),
                Some(preview.clone()),
                Some(rev.clone()),
                None,
            )
            .await
            .unwrap();
            let resync = BisyncResyncOptions {
                backend_name: "Fixture".into(),
                backend_revision: rev,
                path1: missing_path.clone(),
                path2: "drive:folder".into(),
                dry_run: true,
                mode: Some(crate::utils::types::remotes::BisyncResyncMode::Path1),
            };
            let server = crate::utils::spawn(async move {
                let (stream, path, body) = read_rpc(&listener).await;
                assert_eq!(path, "/operations/stat");
                assert_eq!(body["remote"], "uncreated-folder");
                match case {
                    "missing-local" => respond(stream, "200 OK", json!({"item": null})).await,
                    "file" => respond(stream, "200 OK", json!({"item": {"IsDir": false}})).await,
                    "access-error" => {
                        respond(
                            stream,
                            "500 Internal Server Error",
                            json!({"error": "permission denied"}),
                        )
                        .await;
                    }
                    _ => unreachable!(),
                }
                assert!(
                    tokio::time::timeout(Duration::from_millis(25), listener.accept())
                        .await
                        .is_err(),
                    "job/batch must not be submitted for {case}"
                );
            });

            let err = start_quick_run(app, created.quick_run.id, Some(resync), Some(preview), None)
                .await
                .unwrap_err();
            server.await.unwrap();
            assert!(!missing_local.exists());
            match case {
                "missing-local" => {
                    assert!(err.contains("Cannot determine source type"), "{err}");
                }
                "file" => assert!(err.contains("directoriesOnly"), "{err}"),
                "access-error" => assert!(err.contains("permission denied"), "{err}"),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn bisync_batch_uses_the_request_once_and_ignores_shared_resync_flags() {
        use crate::utils::types::remotes::BisyncResyncMode;
        for mode in [None, Some(BisyncResyncMode::Path1)] {
            let mut runner = BatchBackend::new(vec![("folder", Ok(true))], true).await;
            let config = json!({"path1": "drive:folder", "path2": "/target",
                "resync": true, "_config": {"resync_mode": "newer", "Transfers": 4},
                "workdir": "/work", "conflictResolve": "none",
                "backend": {"resync": true}, "_filter": {"--ReSync": true}
            });
            let mut common = parse_common_config(&config, &json!({})).unwrap();
            common.backend_options = Some(HashMap::from([
                ("--RESYNC".into(), json!(true)),
                ("--resync-mode".into(), json!("path2")),
                ("--path2".into(), json!("/unconfirmed-target")),
            ]));
            common.filter_options = Some(HashMap::from([
                ("ResyncMode".into(), json!("older")),
                ("IncludeRule".into(), json!(["*.txt"])),
                ("--path1".into(), json!("drive:unconfirmed-source")),
            ]));
            let mut metadata = JobMetadata::new(
                "drive",
                JobType::Bisync,
                common.source.clone(),
                &common.dest,
            );
            metadata.resync = mode.map(|mode| BisyncResyncOptions {
                backend_name: runner.backend.name.clone(),
                backend_revision: runner.backend.connection_revision.clone(),
                path1: "drive:folder".into(),
                path2: "/target".into(),
                dry_run: false,
                mode: Some(mode),
            });
            assert!(
                submit_transfer_batch(
                    runner.app.clone(),
                    runner.backend.clone(),
                    OperationType::Bisync,
                    vec![("drive:folder".into(), "/target".into())],
                    &common,
                    ChainMode::Foreground,
                    metadata
                )
                .await
                .unwrap_err()
                .contains("batch captured")
            );
            let requests = runner.requests().await;
            let body = &requests[1].1["inputs"][0];
            if let Some(mode) = mode {
                assert_eq!(body["resync"], true);
                assert_eq!(body["resyncMode"], json!(mode));
            } else {
                for key in ["resync", "resyncMode"] {
                    assert!(body.get(key).is_none(), "{key} found in {body}");
                }
                for key in body.as_object().unwrap().keys() {
                    let normalized = crate::utils::json_helpers::normalize_option_key(key);
                    assert!(
                        !["resync", "resyncMode", "resync_mode"]
                            .iter()
                            .any(|resync| normalized.eq_ignore_ascii_case(resync)),
                        "{key} found in {body}"
                    );
                }
            }
            assert_eq!(body["path1"], "drive:folder");
            assert_eq!(body["path2"], "/target");
            assert_eq!(body["workdir"], "/work");
            assert_eq!(body["conflictResolve"], "none");
            assert_eq!(body["_config"], json!({"Transfers": 4}));
            assert_eq!(body["_filter"], json!({"IncludeRule": ["*.txt"]}));
        }
    }

    #[tokio::test]
    async fn quick_run_and_workflow_nodes_submit_bisync_with_only_explicit_resync() {
        use crate::rclone::backend::CopySources;
        use crate::services::automation::runtime::WorkflowSnapshot;
        use crate::services::flow::{
            quick_run::{commands::start_quick_run, types::QuickRun},
            workflow::{
                engine::{
                    RunContext,
                    nodes::jobs::{quick_run_node, transfer_node},
                },
                types::WorkflowNode,
            },
        };
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use crate::utils::types::remotes::BisyncResyncMode;

        for entry in [
            "quick run resync",
            "quick run start",
            "quick run node",
            "bisync node",
        ] {
            let mut runner = BatchBackend::new(vec![("folder", Ok(true))], true).await;
            let directory = tempfile::tempdir().unwrap();
            let settings: AppSettingsManager =
                rcman::SettingsManager::builder("bisync-entry", "1.0.0")
                    .with_config_dir(directory.path())
                    .with_schema::<AppSettings>()
                    .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("backend").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("workflows").with_profiles(),
                    )
                    .with_sub_settings(
                        rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles(),
                    )
                    .build()
                    .unwrap();
            let manager = runner.app.state::<BackendManager>();
            manager
                .add(&settings, runner.backend.clone(), CopySources::default())
                .await
                .unwrap();
            manager
                .switch_to(&settings, &runner.backend.name)
                .await
                .unwrap();
            let config = json!({"rclone": {"path1": "drive:folder", "path2": "/target",
                "resync": true, "_config": {"resyncMode": "newer"}
            }});
            let preset = QuickRun {
                id: "daily".into(),
                name: "Daily".into(),
                description: None,
                remote_name: "drive".into(),
                operation_type: OperationType::Bisync,
                config: config.clone(),
            };
            settings
                .sub_settings("quick_runs")
                .unwrap()
                .set("daily", &preset)
                .unwrap();
            runner.app.manage(settings);

            let explicit = entry == "quick run resync";
            let backend_revision = runner
                .app
                .state::<BackendManager>()
                .get_active()
                .await
                .connection_revision;
            let result = if entry.starts_with("quick run ") && entry != "quick run node" {
                let resync = explicit.then(|| BisyncResyncOptions {
                    backend_name: runner.backend.name.clone(),
                    backend_revision,
                    path1: "drive:folder".into(),
                    path2: "/target".into(),
                    dry_run: false,
                    mode: Some(BisyncResyncMode::Path1),
                });
                start_quick_run(runner.app.clone(), "daily".into(), resync, None, None)
                    .await
                    .map(|_| ())
            } else {
                let ctx = RunContext {
                    app: runner.app.clone(),
                    backend: runner.backend.clone(),
                    snapshot: Arc::new(WorkflowSnapshot {
                        definition: Default::default(),
                        quick_runs: HashMap::from([("daily".into(), preset)]),
                        quick_run_names: HashMap::new(),
                    }),
                    cancel: Default::default(),
                    active_jobs: Default::default(),
                    node_results: Default::default(),
                    run_id: "run".into(),
                    dry_run: false,
                    ancestors: vec![],
                };
                let node = WorkflowNode::default();
                if entry == "quick run node" {
                    quick_run_node(&ctx, &node, &json!({"quickRunId": "daily"}))
                        .await
                        .map(|_| ())
                } else {
                    transfer_node(
                        &ctx,
                        &node,
                        &json!({"remoteName": "drive", "config": config}),
                        OperationType::Bisync,
                    )
                    .await
                    .map(|_| ())
                }
            };
            assert!(result.unwrap_err().contains("batch captured"), "{entry}");
            let requests = runner.requests().await;
            assert_eq!(requests[1].0, "/job/batch");
            let input = &requests[1].1["inputs"][0];
            if explicit {
                assert_eq!(input["resync"], true);
                assert_eq!(input["resyncMode"], "path1");
            } else {
                assert!(input.get("resync").is_none(), "{entry}");
                assert!(input.get("resyncMode").is_none(), "{entry}");
            }
            assert!(input["_config"].get("resyncMode").is_none(), "{entry}");
        }
    }

    #[tokio::test]
    #[ignore = "requires rclone 1.76.0 or newer on PATH"]
    async fn bisync_one_time_resync() {
        use crate::rclone::state::automations::AutomationsCache;
        use crate::services::settings::{AppSettingsManager, schema::AppSettings};
        use crate::utils::types::{jobs::JobStatus, remotes::BisyncResyncMode};
        use std::fs;
        use std::process::{Child, Command, Stdio};

        struct Daemon(Child);
        impl Drop for Daemon {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("rclone.conf");
        fs::write(&config, "").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let _daemon = Daemon(
            Command::new("rclone")
                .arg("--config")
                .arg(&config)
                .args(["rcd", "--rc-no-auth", "--rc-addr", &address.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while TcpStream::connect(address).await.is_err() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("rclone RC must start");

        let settings: AppSettingsManager = rcman::SettingsManager::builder("bisync-test", "1.0.0")
            .with_config_dir(directory.path())
            .with_schema::<AppSettings>()
            .with_sub_settings(rcman::SubSettingsConfig::new("remotes").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("backend").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("quick_runs").with_profiles())
            .with_sub_settings(rcman::SubSettingsConfig::singlefile("workflows").with_profiles())
            .build()
            .unwrap();
        let backend = Backend::new_remote("Fixture", "127.0.0.1", address.port());
        let manager = BackendManager::new();
        manager
            .add(
                &settings,
                backend,
                crate::rclone::backend::CopySources::default(),
            )
            .await
            .unwrap();
        manager.switch_to(&settings, "Fixture").await.unwrap();
        let cache = manager.job_cache_for("Fixture");

        let [left, right, workdir, dry_left, dry_right, dry_workdir] =
            ["left", "right", "work", "dry-left", "dry-right", "dry-work"]
                .map(|name| directory.path().join(name));
        for path in [&left, &right, &workdir, &dry_left, &dry_right, &dry_workdir] {
            fs::create_dir(path).unwrap();
        }
        let record = json!({"bisyncConfigs": {
            "Daily": {"app": {}, "rclone": {
                "path1": left, "path2": right, "workdir": workdir,
                "resync": true, "resyncMode": "path2"
            }},
            "Preview": {"app": {}, "rclone": {
                "path1": dry_left, "path2": dry_right, "workdir": dry_workdir,
                "dry_run": true, "resync": true, "resyncMode": "path2"
            }}
        }});
        settings
            .sub_settings("remotes")
            .unwrap()
            .set("drive", &record)
            .unwrap();
        let app = AppHandle::default();
        app.manage(settings);
        let backend_revision = manager.get_active().await.connection_revision;
        app.manage(manager);
        app.manage(AutomationsCache::new());
        app.manage(RcloneState::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            Arc::new(RoutingTransport::new(app.clone())),
        ));

        let run = |profile: &str, explicit: bool| {
            let profile = profile.to_owned();
            let resync = explicit.then(|| {
                let rclone = &record["bisyncConfigs"][&profile]["rclone"];
                BisyncResyncOptions {
                    backend_name: "Fixture".into(),
                    backend_revision: backend_revision.clone(),
                    path1: rclone["path1"].as_str().unwrap().into(),
                    path2: rclone["path2"].as_str().unwrap().into(),
                    dry_run: rclone["dry_run"] == true,
                    mode: Some(BisyncResyncMode::Path1),
                }
            });
            let app = app.clone();
            let cache = cache.clone();
            async move {
                let params = ProfileParams {
                    remote_name: "drive".into(),
                    profile_name: profile,
                    backend_name: None,
                    source: Some(Origin::Dashboard),
                    no_cache: None,
                    scoped_targets: None,
                    wizard_execute_id: None,
                    profile_snapshot_id: None,
                    execute_id: None,
                    resync,
                };
                let id = start_profile_batch(app, OperationType::Bisync, params)
                    .await
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(25), cache.wait_until_finished(id))
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        for name in ["keep1", "keep2", "keep3", "to-delete", "conflict"] {
            fs::write(left.join(name), b"shared").unwrap();
        }
        fs::write(left.join("winner"), b"left version").unwrap();
        fs::write(right.join("winner"), b"a different right version").unwrap();

        let first = run("Daily", true).await;
        assert_eq!(first.status, JobStatus::Completed, "{:?}", first.error);
        assert!(first.request.is_none());
        assert_eq!(fs::read(right.join("winner")).unwrap(), b"left version");
        assert_eq!(fs::read(left.join("winner")).unwrap(), b"left version");
        assert_eq!(
            fs::read_dir(&workdir)
                .unwrap()
                .flatten()
                .filter(|file| { file.path().extension().is_some_and(|ext| ext == "lst") })
                .count(),
            2
        );
        let saved = app
            .state::<AppSettingsManager>()
            .sub_settings("remotes")
            .unwrap()
            .get_value("drive")
            .unwrap();
        assert_eq!(
            saved["bisyncConfigs"]["Daily"]["rclone"]["resyncMode"],
            "path2"
        );

        fs::remove_file(left.join("to-delete")).unwrap();
        let deleted = run("Daily", false).await;
        assert_eq!(deleted.status, JobStatus::Completed, "{:?}", deleted.error);
        assert!(!right.join("to-delete").exists());

        for (offset, side, content) in [
            (10, &left, b"left conflict version".as_slice()),
            (
                20,
                &right,
                b"modified independently on the right".as_slice(),
            ),
        ] {
            let file = fs::File::create(side.join("conflict")).unwrap();
            std::io::Write::write_all(&mut &file, content).unwrap();
            let changed = std::time::SystemTime::now() + Duration::from_secs(offset);
            file.set_times(fs::FileTimes::new().set_modified(changed))
                .unwrap();
        }
        let conflict = run("Daily", false).await;
        assert_eq!(
            conflict.status,
            JobStatus::Completed,
            "{:?}",
            conflict.error
        );
        for side in [&left, &right] {
            let contents: Vec<_> = fs::read_dir(side)
                .unwrap()
                .flatten()
                .map(|entry| fs::read(entry.path()).unwrap())
                .collect();
            assert!(contents.iter().any(|data| data == b"left conflict version"));
            assert!(
                contents
                    .iter()
                    .any(|data| data == b"modified independently on the right")
            );
        }

        fs::write(dry_left.join("winner"), b"dry left").unwrap();
        fs::write(dry_right.join("winner"), b"dry right").unwrap();
        fs::write(dry_right.join("only-right"), b"from right").unwrap();
        let preview = run("Preview", true).await;
        assert_eq!(preview.status, JobStatus::Completed, "{:?}", preview.error);
        assert!(
            preview
                .stats
                .as_ref()
                .and_then(|stats| stats["transfers"].as_u64())
                .is_some_and(|transfers| transfers >= 1),
            "expected dry-run preview stats to report transfers: {:?}",
            preview.stats
        );
        assert_eq!(fs::read(dry_left.join("winner")).unwrap(), b"dry left");
        assert_eq!(fs::read(dry_right.join("winner")).unwrap(), b"dry right");
        assert!(!dry_left.join("only-right").exists());
        assert!(
            fs::read_dir(&dry_workdir)
                .unwrap()
                .flatten()
                .all(|file| { file.path().extension().is_none_or(|ext| ext != "lst") })
        );
        let live_config = app
            .state::<AppSettingsManager>()
            .sub_settings("remotes")
            .unwrap();
        let mut next = record.clone();
        next["bisyncConfigs"]["Preview"]["rclone"]["dry_run"] = json!(false);
        live_config.set("drive", &next).unwrap();
        let normal_first_run = run("Preview", false).await;
        assert_eq!(
            normal_first_run.status,
            JobStatus::Failed,
            "{:?}",
            normal_first_run.error
        );
        assert!(normal_first_run.error.unwrap().contains("bisync aborted"));
        assert!(normal_first_run.request.is_some());

        // Wizard preview requires an existing local path1 and does not create it on disk.
        let missing_local = directory.path().join("uncreated-local");
        assert!(!missing_local.exists());
        let missing_preview = crate::services::flow::quick_run::types::QuickRunPreview {
            backend_name: "Fixture".into(),
            execute_id: "preview-missing-local".into(),
            profile: false,
        };
        let created = crate::services::flow::quick_run::commands::create_quick_run(
            app.clone(),
            crate::services::flow::quick_run::types::QuickRunInput {
                id: None,
                name: "Missing Local Preview".into(),
                description: None,
                operation_type: OperationType::Bisync,
                remote_name: "drive".into(),
                config: json!({
                    "rclone": {
                        "path1": missing_local,
                        "path2": dry_right,
                        "dry_run": true
                    }
                }),
            },
            Some("Fixture".into()),
            Some(true),
            Some(missing_preview.clone()),
            Some(backend_revision.clone()),
            None,
        )
        .await
        .unwrap();
        let err = crate::services::flow::quick_run::commands::start_quick_run(
            app.clone(),
            created.quick_run.id,
            Some(BisyncResyncOptions {
                backend_name: "Fixture".into(),
                backend_revision,
                path1: missing_local.to_string_lossy().into_owned(),
                path2: dry_right.to_string_lossy().into_owned(),
                dry_run: true,
                mode: Some(BisyncResyncMode::Path1),
            }),
            Some(missing_preview),
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("Cannot determine source type"), "{err}");
        assert!(!missing_local.exists());
    }

    #[tokio::test]
    async fn prepared_vss_directories_run_as_one_read_only_union() {
        let mut runner = BatchBackend::new(
            vec![("First folder", Ok(true)), ("Second's folder", Ok(true))],
            true,
        )
        .await;
        let prefix =
            ":local,copy_links=false,links=false,no_check_updated=false:/protected/snapshot";
        let mut common = common_config();
        common.source = vec![
            format!("{prefix}/First folder"),
            format!("{prefix}/Second's folder"),
        ];
        common.dest = "/fixture/destination".into();
        let pairs = common
            .source
            .iter()
            .map(|source| (source.clone(), common.dest.clone()))
            .collect();
        let metadata = JobMetadata::new(
            "fixture",
            OperationType::Sync.as_job_type().unwrap(),
            common.source.clone(),
            common.dest.clone(),
        )
        .with_no_cache(true);

        let error = submit_transfer_batch_inner(
            runner.app.clone(),
            runner.backend.clone(),
            OperationType::Sync,
            pairs,
            &common,
            ChainMode::Foreground,
            metadata,
        )
        .await
        .unwrap_err();
        assert!(error.contains("batch captured"), "{error}");
        let requests = runner.requests().await;
        assert_eq!(requests[0].1["fs"], prefix);
        assert_eq!(requests[1].1["fs"], prefix);
        let inputs = requests[2].1["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0]["_path"], crate::rclone::endpoints::sync::SYNC);
        assert_eq!(
            inputs[0]["srcFs"],
            r#":union,upstreams='":local,copy_links=false,links=false,no_check_updated=false:/protected/snapshot/First folder:ro" ":local,copy_links=false,links=false,no_check_updated=false:/protected/snapshot/Second''s folder:ro"':"#
        );
        assert_eq!(inputs[0]["dstFs"], "/fixture/destination");
    }

    #[tokio::test]
    async fn vss_rejects_remote_rclone_before_any_transfer_request() {
        let mut runner = BatchBackend::new(vec![], false).await;
        let common = vss_config(r"D:\Source");
        for operation in [OperationType::Sync, OperationType::Copy] {
            let error = runner.submit(operation, &common).await.unwrap_err();
            assert!(
                error.contains("backendErrors.backup.vssUnsupported"),
                "{error}"
            );
        }
        assert!(runner.requests().await.is_empty());
    }

    #[test]
    fn vss_preserves_the_io_error_guard_and_rejects_secondary_write_paths() {
        let mut safe = json!({"_config": {"DeleteMode": 1, "IgnoreErrors": true, "Inplace": true, "Transfers": 4}});
        constrain_vss_payload(&mut safe).unwrap();
        assert_eq!(safe["_config"]["DeleteMode"], 3);
        assert_eq!(safe["_config"]["IgnoreErrors"], false);
        assert_eq!(safe["_config"]["Inplace"], false);
        assert_eq!(safe["_config"]["BackupDir"], "");
        assert_eq!(safe["_config"]["Transfers"], 4);

        for options in [
            json!({"BackupDir": "other:history"}),
            json!({"Suffix": ".old"}),
        ] {
            let result = constrain_vss_payload(&mut json!({"_config": options}));
            assert!(result.unwrap_err().contains("vssDestinationUnverified"));
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn vss_does_not_accept_unverified_destinations() {
        for destination in [
            "samehost:share",
            "sftp:target",
            r"\\host\share",
            r"?:target",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let source = directory.path().to_str().unwrap().to_owned();
            let error =
                verify_vss_destinations(vec![source.clone()], &mut [(source, destination.into())])
                    .await
                    .unwrap_err();
            assert!(error.contains("vssDestinationUnverified"), "{error}");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn invalid_snapshot_source_stops_local_transfer_during_preparation() {
        let mut runner = BatchBackend::new(vec![], false).await;
        runner.backend.is_local = true;
        let common = vss_config("D:relative");
        let error = runner
            .submit(OperationType::Copy, &common)
            .await
            .unwrap_err();
        assert!(
            error.contains("backendErrors.backup.vssSourceInvalid"),
            "{error}"
        );
        assert!(runner.requests().await.is_empty());
    }

    fn vss_config(source: &str) -> CommonConfigParams {
        parse_common_config(
            &json!({
                "app": { "useVss": true },
                "rclone": { "srcFs": [source], "dstFs": "target:backup" }
            }),
            &json!({}),
        )
        .unwrap()
    }

    fn common_config() -> CommonConfigParams {
        parse_common_config(
            &json!({
                "srcFs": ["drive:first/旅行.txt", "drive:second/Arşiv"],
                "dstFs": "target:backup",
                "remotes": {"drive": {"region": "a'b,c"}}
            }),
            &json!({}),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn delete_and_empty_folders_start_with_the_delete_of_the_first_source() {
        let mut runner =
            BatchBackend::new(vec![("old", Ok(true)), ("older", Ok(true))], true).await;
        let mut common = common_config();
        common.source = vec!["drive:old".into(), "drive:older".into()];
        common.dest = String::new();
        common.rclone_config = json!({"deleteMode": "filesAndEmptyFolders"});
        let error = runner
            .submit(OperationType::Delete, &common)
            .await
            .unwrap_err();
        assert!(error.contains("batch captured"), "{error}");
        let requests = runner.requests().await;
        // One job at a time, not a job/batch: the rmdirs must wait for the delete.
        assert_eq!(requests[2].0, "/operations/delete");
        assert!(requests[2].1["fs"].as_str().unwrap().ends_with(":old"));
    }

    #[tokio::test]
    async fn inline_local_snapshot_sources_keep_their_root_in_stat_and_transfer_payloads() {
        let prefix = ":local,copy_links=false,links=false,no_check_updated=false:";
        for is_dir in [true, false] {
            let mut backend = BatchBackend::new(vec![("BackupData", Ok(is_dir))], true).await;
            let mut common = common_config();
            common.source = vec![format!("{prefix}/protected/snapshot/BackupData")];
            let operation = if is_dir {
                OperationType::Sync
            } else {
                OperationType::Copy
            };
            assert!(
                backend
                    .submit(operation, &common)
                    .await
                    .unwrap_err()
                    .contains("batch captured")
            );
            let requests = backend.requests().await;
            assert_eq!(requests[0].1["fs"], format!("{prefix}/protected/snapshot"));
            assert_eq!(requests[0].1["remote"], "BackupData");
            let input = &requests[1].1["inputs"][0];
            if is_dir {
                assert_eq!(input["srcFs"], common.source[0]);
                assert_eq!(input["_path"], "sync/sync");
            } else {
                assert_eq!(input["srcFs"], format!("{prefix}/protected/snapshot"));
                assert_eq!(input["srcRemote"], "BackupData");
                assert_eq!(input["_path"], operations::COPYFILE);
            }
        }
    }

    #[tokio::test]
    async fn concurrent_probes_keep_file_and_directory_inputs_in_source_order() {
        let mut backend = BatchBackend::new(
            vec![("first/旅行.txt", Ok(false)), ("second/Arşiv", Ok(true))],
            true,
        )
        .await;
        let common = common_config();
        // Each source into a destination of its own, as a changed-only run sends them.
        let pairs = vec![
            (
                "drive:first/旅行.txt".to_string(),
                "target:backup".to_string(),
            ),
            (
                "drive:second/Arşiv".to_string(),
                "target:backup/Arşiv".to_string(),
            ),
        ];
        assert!(
            backend
                .submit_pairs(OperationType::Copy, &common, pairs)
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        let requests = backend.requests().await;
        assert_eq!(requests[0].1["remote"], "second/Arşiv");
        assert_eq!(requests[1].1["remote"], "first/旅行.txt");
        for (_, stat) in &requests[..2] {
            assert_eq!(stat["fs"], "drive,region='a''b,c':");
        }
        assert_eq!(requests[2].0, "/job/batch");
        let inputs = requests[2].1["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 2);
        assert_eq!(inputs[0]["_path"], operations::COPYFILE);
        assert_eq!(inputs[0]["srcFs"], "drive,region='a''b,c':first");
        assert_eq!(inputs[0]["srcRemote"], "旅行.txt");
        assert_eq!(inputs[0]["dstFs"], "target:backup");
        assert_eq!(inputs[0]["dstRemote"], "旅行.txt");
        assert_eq!(inputs[1]["_path"], crate::rclone::endpoints::sync::COPY);
        assert_eq!(inputs[1]["srcFs"], "drive,region='a''b,c':second/Arşiv");
        assert_eq!(inputs[1]["dstFs"], "target:backup/Arşiv");
    }

    #[tokio::test]
    async fn moves_of_several_sources_into_one_destination_run_last_source_first() {
        let mut backend = BatchBackend::new(
            vec![("first/旅行.txt", Ok(false)), ("second/Arşiv", Ok(true))],
            true,
        )
        .await;
        assert!(
            backend
                .submit(OperationType::Move, &common_config())
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        let requests = backend.requests().await;
        // The first job goes alone; the chain stops there because the test backend fails it.
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[2].0,
            format!("/{}", crate::rclone::endpoints::sync::MOVE)
        );
        let job = &requests[2].1;
        assert!(job.get("_path").is_none());
        assert_eq!(job["srcFs"], "drive,region='a''b,c':second/Arşiv");
        assert_eq!(job["dstFs"], "target:backup");
    }

    #[tokio::test]
    async fn file_sources_reject_sync_before_job_submission() {
        let mut backend = BatchBackend::new(
            vec![("first/旅行.txt", Ok(false)), ("second/Arşiv", Ok(true))],
            false,
        )
        .await;
        let error = backend
            .submit(OperationType::Sync, &common_config())
            .await
            .unwrap_err();
        assert!(error.contains("backendErrors.operations.directoriesOnly"));
        assert!(error.contains("drive:first/旅行.txt"));
        assert_eq!(backend.requests().await.len(), 2);
    }

    #[tokio::test]
    async fn sync_sources_into_one_destination_run_as_one_union() {
        let mut backend = BatchBackend::new(
            vec![("first", Ok(true)), ("second/My \"Docs\"", Ok(true))],
            true,
        )
        .await;
        let common = parse_common_config(
            &json!({
                "srcFs": ["drive:first", "drive:second/My \"Docs\""],
                "dstFs": "target:backup",
                "remotes": {"drive": {"region": "a'b,c"}, "target": {"chunk_size": 8}}
            }),
            &json!({}),
        )
        .unwrap();
        assert!(
            backend
                .submit(OperationType::Sync, &common)
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        let requests = backend.requests().await;
        assert_eq!(requests[2].0, "/job/batch");
        let inputs = requests[2].1["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0]["_path"], crate::rclone::endpoints::sync::SYNC);
        assert_eq!(
            inputs[0]["srcFs"],
            r#":union,upstreams='"drive,region=''a''''b,c'':first:ro" "drive,region=''a''''b,c'':second/My ""Docs"":ro"':"#
        );
        assert_eq!(inputs[0]["dstFs"], "target,chunk_size='8':backup");
    }

    #[tokio::test]
    async fn a_destination_inside_one_of_several_sync_sources_is_refused() {
        let mut backend =
            BatchBackend::new(vec![("first", Ok(true)), ("second", Ok(true))], false).await;
        let common = parse_common_config(
            &json!({"srcFs": ["drive:first", "drive:second"], "dstFs": "drive:first/backup"}),
            &json!({}),
        )
        .unwrap();
        let error = backend
            .submit(OperationType::Sync, &common)
            .await
            .unwrap_err();
        assert!(error.contains("backendErrors.operations.sourceOverlapsDestination"));
        assert!(error.contains("drive:first/backup"));
        assert_eq!(backend.requests().await.len(), 2);
    }

    #[tokio::test]
    async fn a_changed_folder_of_several_sync_sources_syncs_them_whole() {
        let mut backend =
            BatchBackend::new(vec![("first", Ok(true)), ("second", Ok(true))], true).await;
        let common = parse_common_config(
            &json!({"srcFs": ["drive:first", "drive:second"], "dstFs": "target:backup"}),
            &json!({}),
        )
        .unwrap();
        let resolved = ResolvedProfile {
            backend: backend.backend.clone(),
            params: common,
        };
        let params = ProfileParams {
            resync: None,
            remote_name: "drive".into(),
            profile_name: "default".into(),
            backend_name: None,
            source: None,
            no_cache: Some(true),
            scoped_targets: Some(vec![("drive:first/sub".into(), "target:backup/sub".into())]),
            wizard_execute_id: None,
            profile_snapshot_id: None,
            execute_id: None,
        };
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            start_resolved_profile_batch(
                backend.app.clone(),
                resolved,
                OperationType::Sync,
                params,
            ),
        )
        .await
        .expect("batch preparation must finish");
        assert!(result.unwrap_err().contains("batch captured"));
        let requests = backend.requests().await;
        let inputs = requests[2].1["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(
            inputs[0]["srcFs"],
            r#":union,upstreams='"drive:first:ro" "drive:second:ro"':"#
        );
        assert_eq!(inputs[0]["dstFs"], "target:backup");
    }

    #[tokio::test]
    async fn failed_source_probes_prevent_job_submission() {
        let mut backend = BatchBackend::new(
            vec![
                ("first/旅行.txt", Ok(true)),
                ("second/Arşiv", Err("source denied")),
            ],
            false,
        )
        .await;
        let error = backend
            .submit(OperationType::Copy, &common_config())
            .await
            .unwrap_err();
        assert!(error.contains("source denied"));
        assert_eq!(backend.requests().await.len(), 2);
    }

    #[tokio::test]
    async fn copyurl_skips_probes_and_keeps_optional_filename_alignment() {
        let mut backend = BatchBackend::new(vec![], true).await;
        let common = parse_common_config(
            &json!({
                "srcFs": ["https://example.com/a", "https://example.com/b"],
                "dstFs": "target:incoming",
                "filenames": ["旅行.txt", null]
            }),
            &json!({}),
        )
        .unwrap();
        assert!(
            backend
                .submit(OperationType::Copyurl, &common)
                .await
                .unwrap_err()
                .contains("batch captured")
        );
        let requests = backend.requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "/job/batch");
        let inputs = requests[0].1["inputs"].as_array().unwrap();
        assert_eq!(inputs[0]["url"], "https://example.com/a");
        assert_eq!(inputs[0]["remote"], "incoming/旅行.txt");
        assert_eq!(inputs[0]["autoFilename"], false);
        assert_eq!(inputs[1]["url"], "https://example.com/b");
        assert_eq!(inputs[1]["remote"], "incoming");
        assert_eq!(inputs[1]["autoFilename"], true);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn special_params(operation: OperationType, dry_run: bool) -> GenericTransferParams {
        GenericTransferParams {
            resync: None,
            source: "source:photos".into(),
            dest: "target:backup/photos.zip".into(),
            rclone_config: json!({"format": "zip", "prefix": "my files", "fullPath": true}),
            filter_options: Some(HashMap::from([
                ("IncludeRule".into(), json!(["*.jpg", "a,b.png"])),
                ("exclude".into(), json!(["*.tmp"])),
            ])),
            backend_options: Some(HashMap::from([
                ("BWLimit".into(), json!("10M")),
                ("Transfers".into(), json!(2)),
                ("DryRun".into(), json!(!dry_run)),
            ])),
            runtime_remote_options: Some(HashMap::from([
                (
                    "source".into(),
                    json!({"env_auth": true, "region": "a'b,c:d"}),
                ),
                ("target".into(), json!({"chunk_size": 1048576})),
            ])),
            transfer_type: operation,
            is_dir: true,
            dry_run: Some(dry_run),
        }
    }

    fn command_schema() -> Value {
        json!({
            "main": [
                {"Name": "dry_run", "FieldName": "DryRun"},
                {"Name": "bwlimit", "FieldName": "BWLimit"},
                {"Name": "transfers", "FieldName": "Transfers"}
            ],
            "filter": [{"Name": "include", "FieldName": "RulesOpt.IncludeRule"}]
        })
    }

    #[test]
    fn special_transfers_preserve_common_options_and_runtime_paths() {
        for operation in [OperationType::Archivecreate, OperationType::Cryptcheck] {
            for dry_run in [true, false] {
                let mut params = special_params(operation, dry_run);
                if operation == OperationType::Cryptcheck {
                    params.rclone_config = json!({"one_way": true});
                }
                let body = params.to_rclone_body(false).unwrap();
                assert_eq!(body["dry_run"], dry_run);
                assert!(body["_config"].get("DryRun").is_none());
                assert_eq!(body["_config"]["Transfers"], 2);
                assert_eq!(body["_filter"]["IncludeRule"], json!(["*.jpg", "a,b.png"]));
                assert_eq!(
                    body["src"],
                    "source,env_auth='true',region='a''b,c:d':photos"
                );
                assert_eq!(body["dst"], "target,chunk_size='1048576':backup/photos.zip");
                assert!(body.get("source").is_none());
                assert!(body.get("target").is_none());

                let flags = command_flags(&body, &command_schema()).unwrap();
                assert!(flags.contains(&format!("--dry-run={dry_run}")));
                assert!(!flags.contains(&format!("--dry-run={}", !dry_run)));
                for flag in [
                    "--bwlimit=10M",
                    "--transfers=2",
                    "--include=*.jpg",
                    "--include=a,b.png",
                    "--exclude=*.tmp",
                ] {
                    assert!(
                        flags.contains(&flag.to_string()),
                        "missing {flag}: {flags:?}"
                    );
                }
                if operation == OperationType::Archivecreate {
                    assert!(flags.contains(&"--full-path=true".to_string()));
                    assert!(flags.contains(&"--prefix=my files".to_string()));
                } else {
                    assert!(flags.contains(&"--one-way=true".to_string()));
                }
            }
        }
    }

    #[test]
    fn cryptcheck_options_named_by_the_form_reach_the_endpoint_and_the_cli_by_their_cli_names() {
        let mut params = special_params(OperationType::Cryptcheck, false);
        params.rclone_config = json!({
            "oneWay": true,
            "missingOnSrc": "/tmp/src.txt",
            "missingOnDst": "-",
            "differ": "/tmp/differ.txt"
        });
        let body = params.to_rclone_body(false).unwrap();
        assert_eq!(body["one_way"], true);
        assert_eq!(body["missing_on_src"], "/tmp/src.txt");
        assert_eq!(body["missing_on_dst"], "-");
        assert_eq!(body["differ"], "/tmp/differ.txt");
        for form in ["oneWay", "missingOnSrc", "missingOnDst"] {
            assert!(body.get(form).is_none(), "{form} was kept");
        }

        let flags = command_flags(&body, &command_schema()).unwrap();
        for flag in [
            "--one-way=true",
            "--missing-on-src=/tmp/src.txt",
            "--missing-on-dst=-",
            "--differ=/tmp/differ.txt",
        ] {
            assert!(
                flags.contains(&flag.to_string()),
                "missing {flag}: {flags:?}"
            );
        }
    }

    #[test]
    fn command_encoding_rejects_unknown_or_structured_flags() {
        for body in [
            json!({"_config": {"UnknownSetting": true}}),
            json!({"_filter": {"UnknownFilter": "*.jpg"}}),
            json!({"vfsOpt": {"CacheMode": "full"}}),
            json!({"format": null}),
            json!({"format": [null]}),
            json!({"include": []}),
        ] {
            let error = command_flags(&body, &command_schema()).unwrap_err();
            assert!(error.contains("backendErrors.rclone.invalidFlags"));
        }
    }

    #[test]
    fn command_encoding_applies_nested_precedence() {
        let flags = command_flags(
            &json!({
                "dry_run": false, "include": ["*.png"],
                "_config": {"DryRun": true}, "_filter": {"IncludeRule": ["*.txt"]}
            }),
            &command_schema(),
        )
        .unwrap();
        assert_eq!(flags, vec!["--dry-run=true", "--include=*.txt"]);
    }

    #[test]
    fn explicit_dry_run_cannot_be_overridden_by_legacy_aliases() {
        for dry_run in [true, false] {
            let mut params = special_params(OperationType::Archivecreate, dry_run);
            params.rclone_config =
                json!({"_config": {"dry_run": !dry_run, "dryRun": !dry_run, "DryRun": !dry_run}});
            let body = params.to_rclone_body(false).unwrap();
            assert_eq!(body["dry_run"], dry_run);
            assert!(body["_config"].get("DryRun").is_none());
            assert!(body["_config"].get("dry_run").is_none());
            assert!(body["_config"].get("dryRun").is_none());
        }
        assert!(lookup_dry_run(
            &json!({"_config": {"DryRun": true}}),
            None,
            OperationType::Archivecreate
        ));
    }

    #[test]
    fn test_build_archive_final_dest() {
        // 1. With existing archive extension, keeps as is
        assert_eq!(
            build_archive_final_dest("/home/user/docs", "remote:backups/myarchive.zip", "zip"),
            "remote:backups/myarchive.zip"
        );
        assert_eq!(
            build_archive_final_dest(
                "/home/user/docs",
                "remote:backups/myarchive.tar.gz",
                "tar.gz"
            ),
            "remote:backups/myarchive.tar.gz"
        );

        // 2. Trailing slash / folder destination, appends folder_name.format
        assert_eq!(
            build_archive_final_dest("/home/user/myfolder", "remote:backups/", "zip"),
            "remote:backups/myfolder.zip"
        );
        assert_eq!(
            build_archive_final_dest("gdrive:photos", "local:/backup", "tar"),
            "local:/backup/photos.tar"
        );

        // 3. Trailing colon
        assert_eq!(
            build_archive_final_dest("/home/user/data", "gdrive:", "zip"),
            "gdrive:data.zip"
        );
    }

    #[test]
    fn overlapping_paths_are_one_inside_the_other_on_the_same_remote() {
        for (a, b) in [
            ("/data/a", "/data/a/backup"),
            ("/data/a/", "/data/a"),
            ("drive:", "drive:photos"),
            ("drive:photos/2024", "drive:/photos"),
        ] {
            assert!(overlaps(a, b, false), "{a} {b}");
            assert!(overlaps(b, a, false), "{b} {a}");
        }
        for (a, b) in [
            ("/data/a", "/data/ab"),
            ("drive:photos", "other:photos"),
            ("drive:photos", "/photos"),
            ("/Data/a", "/data/a/backup"),
        ] {
            assert!(!overlaps(a, b, false), "{a} {b}");
        }
        assert!(overlaps(r"C:\Data\A", r"c:\data\a\Backup", true));
        assert!(!overlaps(r"C:\Data\A", r"D:\Data\A", true));
        // On Windows too, a remote's name and paths keep their case.
        assert!(!overlaps("Drive:photos", "drive:photos/backup", true));
        assert!(!overlaps("drive:Photos", "drive:photos/backup", true));
    }

    #[test]
    fn test_sync_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "src:".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({
                "dryRun": true,
                "_config": {
                    "transfers": 4
                }
            }),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("srcFs").unwrap(), "src:");
        assert_eq!(obj.get("dstFs").unwrap(), "dst:");
        // One name reaches rclone: the flat `dry_run`.
        assert!(obj.get("dryRun").is_none());
        assert_eq!(obj.get("dry_run").unwrap(), true);

        let config = obj.get("_config").unwrap().as_object().unwrap();
        assert_eq!(config.get("transfers").unwrap(), 4);
        assert!(config.get("DryRun").is_none());
    }

    #[test]
    fn test_bisync_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "path1".to_string(),
            dest: "path2".to_string(),
            rclone_config: json!({
                "resync": true
            }),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Bisync,
            is_dir: true,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("path1").unwrap(), "path1");
        assert_eq!(obj.get("path2").unwrap(), "path2");
        assert!(obj.get("resync").is_none());
    }

    #[test]
    fn explicit_bisync_only_falls_back_to_a_valid_operation_preference() {
        use crate::utils::types::remotes::BisyncResyncMode;
        let mut params = GenericTransferParams {
            resync: Some(BisyncResyncOptions {
                backend_name: "Local".into(),
                backend_revision: String::new(),
                path1: "/local".into(),
                path2: "drive:".into(),
                dry_run: false,
                mode: None,
            }),
            source: "/local".into(),
            dest: "drive:".into(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: Some(HashMap::from([("resyncMode".into(), json!("larger"))])),
            runtime_remote_options: None,
            transfer_type: OperationType::Bisync,
            is_dir: true,
            dry_run: Some(false),
        };
        for (saved, expected) in [
            (json!({}), Value::Null),
            (
                json!({"_config": {"resyncMode": " NEWER "}}),
                json!("newer"),
            ),
            (
                json!({"resyncMode": "none", "options": {"resyncMode": "path2"}}),
                Value::Null,
            ),
            (json!({"resyncMode": ""}), Value::Null),
        ] {
            params.rclone_config = saved;
            let body = params.to_rclone_body(false).unwrap();
            assert_eq!(body["resync"], true);
            assert_eq!(body["resyncMode"], expected);
            assert!(body["_config"].get("resyncMode").is_none());
        }
        params.rclone_config = json!({"resync_mode": "unknown"});
        assert!(
            params
                .to_rclone_body(false)
                .unwrap_err()
                .contains("resyncMode")
        );
        params.resync.as_mut().unwrap().mode = Some(BisyncResyncMode::Older);
        assert_eq!(params.to_rclone_body(false).unwrap()["resyncMode"], "older");
        params.transfer_type = OperationType::Copy;
        assert_eq!(
            params.to_rclone_body(false).unwrap_err(),
            invalid_option("resync")
        );
        params.transfer_type = OperationType::Bisync;
        params.resync = None;
        assert!(
            params
                .to_rclone_body(false)
                .unwrap()
                .get("resyncMode")
                .is_none()
        );
    }

    #[test]
    fn report_options_are_sent_as_request_parameters_not_config() {
        let reports = [
            "combined",
            "missingOnSrc",
            "missingOnDst",
            "match",
            "differ",
            "error",
            "destAfter",
        ];
        for transfer_type in [
            OperationType::Sync,
            OperationType::Copy,
            OperationType::Move,
        ] {
            let mut config = serde_json::Map::new();
            for name in reports {
                config.insert(name.to_string(), json!(true));
            }
            config.insert("createEmptySrcDirs".to_string(), json!(true));
            let params = GenericTransferParams {
                resync: None,
                source: "src:".to_string(),
                dest: "dst:".to_string(),
                rclone_config: Value::Object(config),
                filter_options: None,
                backend_options: None,
                runtime_remote_options: None,
                transfer_type,
                is_dir: true,
                dry_run: None,
            };

            let body = params.to_rclone_body(false).unwrap();
            for name in reports {
                assert_eq!(body[name], true, "{name} for {transfer_type:?}");
            }
            assert_eq!(body["createEmptySrcDirs"], true);
            assert!(body.get("_config").is_none());
        }
    }

    #[test]
    fn test_sync_body_generation_with_runtime_remote_overrides() {
        let params = GenericTransferParams {
            resync: None,
            source: "srcRemote:bucket/a".to_string(),
            dest: "dstRemote:bucket/b".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: Some(HashMap::from([(
                "srcRemote".to_string(),
                json!({"env_auth":true, "provider":"AWS"}),
            )])),
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(
            obj.get("srcFs").unwrap(),
            "srcRemote,env_auth='true',provider='AWS':bucket/a"
        );
        assert_eq!(obj.get("dstFs").unwrap(), "dstRemote:bucket/b");
        assert!(obj.get("srcRemote").is_none());
    }

    #[test]
    fn inline_local_windows_file_copy_preserves_snapshot_parent_and_dry_run() {
        let params = GenericTransferParams {
            resync: None,
            source: r":local,copy_links=false,links=false,no_check_updated=false:C:\ProgramData\VSS\snapshot\Žlté\file.txt".into(),
            dest: "NAS:backup".into(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Copy,
            is_dir: false,
            dry_run: Some(true),
        };
        let body = params.to_rclone_body(true).unwrap();
        assert_eq!(
            body["srcFs"],
            ":local,copy_links=false,links=false,no_check_updated=false:C:/ProgramData/VSS/snapshot/Žlté"
        );
        assert_eq!(body["srcRemote"], "file.txt");
        assert_eq!(body["dstFs"], "NAS:backup");
        assert_eq!(body["dstRemote"], "file.txt");
        assert_eq!(body["dry_run"], true);
    }

    #[test]
    fn test_file_copy_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "src:file.txt".to_string(),
            dest: "dst:backup/".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Copy,
            is_dir: false,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("srcFs").unwrap(), "src:");
        assert_eq!(obj.get("srcRemote").unwrap(), "file.txt");
        assert_eq!(obj.get("dstFs").unwrap(), "dst:backup");
        assert_eq!(obj.get("dstRemote").unwrap(), "file.txt");
        assert_eq!(obj.get("_path").unwrap(), operations::COPYFILE);
    }

    #[test]
    fn test_file_copy_body_generation_failure() {
        let params = GenericTransferParams {
            resync: None,
            source: "::invalid".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Copy,
            is_dir: false,
            dry_run: None,
        };

        let result = params.to_rclone_body(false);
        assert!(result.is_err());
        let error = result.unwrap_err();
        assert!(error.contains("backendErrors.operations.filePathsInvalid"));
        assert!(error.contains("::invalid") && error.contains("dst:"));
    }

    #[test]
    fn operations_that_are_not_transfers_are_refused_instead_of_sent_without_an_endpoint() {
        let params = GenericTransferParams {
            resync: None,
            source: "a:".into(),
            dest: "b:".into(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Serve,
            is_dir: true,
            dry_run: None,
        };
        let error = params.to_rclone_body(false).unwrap_err();
        assert!(error.contains("backendErrors.operations.unsupportedOperation"));
    }

    #[test]
    fn archive_destinations_keep_a_known_extension() {
        assert!(has_archive_extension("/x/Backup.TAR.GZ"));
        assert!(has_archive_extension("remote:a.zip"));
        assert!(!has_archive_extension("remote:folder"));
        assert_eq!(
            build_archive_final_dest("remote:photos", "/out", "zip"),
            "/out/photos.zip"
        );
    }

    #[test]
    fn test_file_move_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "src:file.txt".to_string(),
            dest: "dst:backup/".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Move,
            is_dir: false,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("srcFs").unwrap(), "src:");
        assert_eq!(obj.get("srcRemote").unwrap(), "file.txt");
        assert_eq!(obj.get("dstFs").unwrap(), "dst:backup");
        assert_eq!(obj.get("dstRemote").unwrap(), "file.txt");
        assert_eq!(obj.get("_path").unwrap(), operations::MOVEFILE);
    }

    #[test]
    fn test_body_generation_with_filters_and_backend_config_merge() {
        let params = GenericTransferParams {
            resync: None,
            source: "src:".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({
                "_filter": {
                    "IncludeRule": "*.jpg"
                },
                "_config": {
                    "Transfers": 8
                }
            }),
            filter_options: Some(HashMap::from([
                ("exclude".to_string(), json!("*.png")),
                ("ExcludeRule".to_string(), json!(["*.bak"])),
            ])),
            backend_options: Some(HashMap::from([
                ("checkers".to_string(), json!(16)),
                ("Checkers".to_string(), json!(32)),
            ])),
            runtime_remote_options: None,
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        // Flat lowercase keys placed directly at root level
        assert_eq!(obj.get("exclude").unwrap(), "*.png");
        assert_eq!(obj.get("checkers").unwrap(), 16);

        // PascalCase nested options placed into their respective blocks
        let filter = obj.get("_filter").unwrap().as_object().unwrap();
        assert_eq!(filter.get("IncludeRule").unwrap(), "*.jpg");
        assert_eq!(filter.get("ExcludeRule").unwrap(), &json!(["*.bak"]));

        let config = obj.get("_config").unwrap().as_object().unwrap();
        assert_eq!(config.get("Transfers").unwrap(), 8);
        assert_eq!(config.get("Checkers").unwrap(), 32);
    }

    #[test]
    fn test_delete_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "src:/folder/to/delete".to_string(),
            dest: "".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Delete,
            is_dir: true,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("fs").unwrap(), "src:/folder/to/delete");
        assert!(obj.get("remote").is_none());
        assert_eq!(obj.get("_path").unwrap(), operations::DELETE);
    }

    #[test]
    fn delete_preserves_paths_filters_and_dry_run() {
        assert_eq!(OperationType::Delete.endpoint(), Some(operations::DELETE));
        for source in ["crypt:", "crypt:folder with spaces/ç", "/tmp/local folder"] {
            for is_dir in [true, false] {
                let mut params = special_params(OperationType::Delete, true);
                params.source = source.into();
                params.is_dir = is_dir;
                params.rclone_config = json!({});
                params.runtime_remote_options = None;
                let body = params.to_rclone_body(false).unwrap();
                assert_eq!(body["dry_run"], true);
                assert_eq!(body["_filter"]["IncludeRule"], json!(["*.jpg", "a,b.png"]));
                if is_dir {
                    assert_eq!(body["_path"], operations::DELETE);
                    assert_eq!(body["fs"], source);
                    assert!(body.get("remote").is_none());
                } else {
                    assert_eq!(body["_path"], operations::DELETEFILE);
                    assert!(body.get("remote").is_some());
                }
            }
        }
        let mut params = special_params(OperationType::Delete, false);
        let body = params.to_rclone_body(false).unwrap();
        assert_eq!(
            body["fs"],
            "source,env_auth='true',region='a''b,c:d':photos"
        );
        params.is_dir = false;
        params.source = "::invalid".into();
        assert!(params.to_rclone_body(false).is_err());
    }

    #[test]
    #[ignore = "requires the rclone executable with RC support"]
    fn filtered_delete_keeps_nonmatching_files() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("rclone.conf");
        std::fs::write(&config, b"").unwrap();
        let selected = directory.path().join("selected folder ç");
        std::fs::create_dir_all(selected.join("nested")).unwrap();
        for name in [
            "keep.txt",
            ".DS_Store",
            "._keep.txt",
            "nested/keep.txt",
            "nested/.DS_Store",
        ] {
            std::fs::write(selected.join(name), b"test").unwrap();
        }
        let outside = directory.path().join(".DS_Store");
        std::fs::write(&outside, b"outside selection").unwrap();
        for (dry_run, filter_key) in [(true, "IncludeRule"), (true, "include"), (false, "include")]
        {
            let mut params = special_params(OperationType::Delete, dry_run);
            params.source = selected.to_str().unwrap().into();
            params.rclone_config = json!({});
            params.backend_options = None;
            params.runtime_remote_options = None;
            params.filter_options = Some(HashMap::from([(
                filter_key.into(),
                json!([".DS_Store", "._*"]),
            )]));
            let mut body = params.to_rclone_body(false).unwrap();
            let endpoint = body.as_object_mut().unwrap().remove("_path").unwrap();
            let output = std::process::Command::new("rclone")
                .arg("--config")
                .arg(&config)
                .args([
                    "rc",
                    "--loopback",
                    endpoint.as_str().unwrap(),
                    "--json",
                    &body.to_string(),
                ])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            for name in [".DS_Store", "._keep.txt", "nested/.DS_Store"] {
                assert_eq!(selected.join(name).exists(), dry_run, "{name}");
            }
            assert!(selected.join("keep.txt").exists());
            assert!(selected.join("nested/keep.txt").exists());
            assert!(outside.exists());
        }
    }

    fn delete_params(mode: Option<&str>, is_dir: bool) -> GenericTransferParams {
        let mut params = special_params(OperationType::Delete, false);
        params.source = if is_dir {
            "drive:old"
        } else {
            "drive:old/a.txt"
        }
        .into();
        params.rclone_config = match mode {
            Some(mode) => json!({"deleteMode": mode}),
            None => json!({}),
        };
        params.backend_options = None;
        params.runtime_remote_options = None;
        params.is_dir = is_dir;
        params
    }

    #[test]
    fn delete_mode_picks_the_endpoint_and_defaults_to_delete() {
        for (mode, endpoint) in [
            (None, operations::DELETE),
            (Some(""), operations::DELETE),
            (Some("files"), operations::DELETE),
            (Some("filesAndEmptyFolders"), operations::DELETE),
            (Some("purge"), operations::PURGE),
            (Some("emptyFolders"), operations::RMDIRS),
        ] {
            let body = delete_params(mode, true).to_rclone_body(false).unwrap();
            assert_eq!(body["_path"], endpoint, "{mode:?}");
            assert_eq!(body["fs"], "drive:old", "{mode:?}");
            // The mode is the app's, not an rclone parameter.
            assert!(body.get("deleteMode").is_none(), "{mode:?}");
        }
        let error = delete_params(Some("everything"), true)
            .to_rclone_body(false)
            .unwrap_err();
        assert!(error.contains("deleteMode"), "{error}");
    }

    #[test]
    fn only_the_delete_modes_that_obey_filters_are_given_them() {
        for (mode, filtered) in [
            (None, true),
            (Some("files"), true),
            (Some("filesAndEmptyFolders"), true),
            (Some("purge"), false),
            (Some("emptyFolders"), false),
        ] {
            let body = delete_params(mode, true).to_rclone_body(false).unwrap();
            assert_eq!(body.get("_filter").is_some(), filtered, "{mode:?}");
        }
    }

    #[test]
    fn purge_and_empty_folders_take_the_folder_as_fs_with_an_empty_remote() {
        let purge = delete_params(Some("purge"), true)
            .to_rclone_body(false)
            .unwrap();
        assert_eq!(purge["remote"], "");
        assert!(purge.get("leaveRoot").is_none());
        let empty = delete_params(Some("emptyFolders"), true)
            .to_rclone_body(false)
            .unwrap();
        assert_eq!(empty["remote"], "");
        assert_eq!(empty["leaveRoot"], true);
        for body in [&purge, &empty] {
            assert_eq!(body["dry_run"], false);
        }
    }

    #[test]
    fn a_file_is_deleted_as_a_file_except_by_the_modes_that_need_a_folder() {
        for mode in [
            None,
            Some("files"),
            Some("filesAndEmptyFolders"),
            Some("purge"),
        ] {
            let body = delete_params(mode, false).to_rclone_body(false).unwrap();
            assert_eq!(body["_path"], operations::DELETEFILE, "{mode:?}");
            assert_eq!(body["fs"], "drive:");
            assert_eq!(body["remote"], "old/a.txt");
        }
        let error = delete_params(Some("emptyFolders"), false)
            .to_rclone_body(false)
            .unwrap_err();
        assert!(
            error.contains("backendErrors.operations.directoriesOnly"),
            "{error}"
        );
    }

    #[test]
    fn rmdirs_after_a_delete_keeps_the_folder_and_drops_the_filters() {
        let delete = delete_params(Some("filesAndEmptyFolders"), true)
            .to_rclone_body(false)
            .unwrap();
        assert!(delete.get("_filter").is_some());
        let rmdirs = rmdirs_after(&delete);
        assert_eq!(rmdirs["fs"], "drive:old");
        assert_eq!(rmdirs["remote"], "");
        assert_eq!(rmdirs["leaveRoot"], true);
        assert_eq!(rmdirs["dry_run"], delete["dry_run"]);
        assert!(rmdirs.get("_filter").is_none());
        // The delete it follows is untouched.
        assert!(delete.get("_filter").is_some());
    }

    #[test]
    #[ignore = "requires the rclone executable with RC support"]
    fn every_delete_mode_does_what_it_says_on_a_real_tree() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("rclone.conf");
        std::fs::write(&config, b"").unwrap();
        let build = |name: &str| {
            let root = directory.path().join(name);
            for folder in ["empty/inner", "mixed/inner", "only logs"] {
                std::fs::create_dir_all(root.join(folder)).unwrap();
            }
            for file in [
                "a.txt",
                "a.log",
                "mixed/b.txt",
                "mixed/inner/c.log",
                "only logs/d.log",
            ] {
                std::fs::write(root.join(file), b"test").unwrap();
            }
            root
        };
        let call = |params: &GenericTransferParams, rmdirs_after_delete: bool| {
            let mut body = params.to_rclone_body(false).unwrap();
            let endpoint = body.as_object_mut().unwrap().remove("_path").unwrap();
            let mut calls = vec![(endpoint.as_str().unwrap().to_string(), body.clone())];
            if rmdirs_after_delete {
                let mut rmdirs = rmdirs_after(&body);
                rmdirs.as_object_mut().unwrap().remove("_path");
                calls.push((operations::RMDIRS.to_string(), rmdirs));
            }
            for (endpoint, body) in calls {
                let output = std::process::Command::new("rclone")
                    .arg("--config")
                    .arg(&config)
                    .args(["rc", "--loopback", &endpoint, "--json", &body.to_string()])
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{endpoint}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        };
        let listing = |root: &std::path::Path| {
            let mut entries = Vec::new();
            let mut stack = vec![root.to_path_buf()];
            if !root.exists() {
                stack.clear();
            }
            while let Some(path) = stack.pop() {
                for entry in std::fs::read_dir(&path).unwrap() {
                    let path = entry.unwrap().path();
                    let relative = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_string();
                    entries.push(if path.is_dir() {
                        format!("{relative}/")
                    } else {
                        relative
                    });
                    if path.is_dir() {
                        stack.push(path);
                    }
                }
            }
            entries.sort();
            entries
        };
        // Files that are not `*.log` go; the filter keeps the logs, so the folders that
        // hold them must stay and the run must not fail on them.
        let filter = Some(HashMap::from([(
            "ExcludeRule".to_string(),
            json!(["*.log"]),
        )]));
        let cases: [(&str, bool, Vec<&str>); 4] = [
            (
                "files",
                false,
                vec![
                    "a.log",
                    "empty/",
                    "empty/inner/",
                    "mixed/",
                    "mixed/inner/",
                    "mixed/inner/c.log",
                    "only logs/",
                    "only logs/d.log",
                ],
            ),
            (
                "filesAndEmptyFolders",
                true,
                vec![
                    "a.log",
                    "mixed/",
                    "mixed/inner/",
                    "mixed/inner/c.log",
                    "only logs/",
                    "only logs/d.log",
                ],
            ),
            ("purge", false, vec![]),
            (
                "emptyFolders",
                false,
                vec![
                    "a.log",
                    "a.txt",
                    "mixed/",
                    "mixed/b.txt",
                    "mixed/inner/",
                    "mixed/inner/c.log",
                    "only logs/",
                    "only logs/d.log",
                ],
            ),
        ];
        for (mode, then_rmdirs, expected) in cases {
            let root = build(mode);
            let mut params = delete_params(Some(mode), true);
            params.source = root.to_str().unwrap().into();
            params.filter_options.clone_from(&filter);
            call(&params, then_rmdirs);
            assert_eq!(listing(&root), expected, "{mode}");
            // Everything but a purge keeps the folder itself.
            assert_eq!(root.exists(), mode != "purge", "{mode}");
        }
    }

    #[test]
    #[ignore = "requires the rclone executable with RC support"]
    fn cryptcheck_command_respects_task_excludes() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source with spaces ç");
        let encrypted = directory.path().join("encrypted");
        std::fs::create_dir_all(source.join("nested")).unwrap();
        std::fs::create_dir_all(&encrypted).unwrap();
        for name in ["keep.txt", ".DS_Store", "._keep.txt", "nested/.DS_Store"] {
            std::fs::write(source.join(name), b"cryptcheck regression").unwrap();
        }
        let password = std::process::Command::new("rclone")
            .args(["obscure", "test-password"])
            .output()
            .unwrap();
        assert!(password.status.success());
        let config = directory.path().join("rclone.conf");
        std::fs::write(
            &config,
            format!(
                "[encrypted]\ntype = crypt\nremote = {}\npassword = {}\n",
                encrypted.display(),
                String::from_utf8(password.stdout).unwrap().trim()
            ),
        )
        .unwrap();
        let copy = std::process::Command::new("rclone")
            .arg("--config")
            .arg(&config)
            .arg("copyto")
            .arg(source.join("keep.txt"))
            .arg("encrypted:keep.txt")
            .output()
            .unwrap();
        assert!(
            copy.status.success(),
            "{}",
            String::from_utf8_lossy(&copy.stderr)
        );
        struct Daemon(std::process::Child);
        impl Drop for Daemon {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        let mut daemon = Daemon(
            std::process::Command::new("rclone")
                .arg("--config")
                .arg(&config)
                .args(["rcd", "--rc-no-auth", "--rc-addr", &address])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let mut ready = false;
        for _ in 0..100 {
            assert!(
                daemon.0.try_wait().unwrap().is_none(),
                "rclone daemon exited"
            );
            if std::net::TcpStream::connect(&address).is_ok() {
                ready = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(ready, "rclone daemon did not start");
        let rpc = |endpoint: &str, payload: &Value| -> Value {
            let output = std::process::Command::new("rclone")
                .arg("--config")
                .arg(&config)
                .args([
                    "rc",
                    "--url",
                    &address,
                    endpoint,
                    "--json",
                    &payload.to_string(),
                ])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            serde_json::from_slice(&output.stdout).unwrap()
        };
        let schema = rpc("options/info", &json!({"blocks": "main,filter"}));
        let mut backend = Backend::new_remote("test", "127.0.0.1", 5572);
        backend.config_path = Some(config.clone());
        for (filtered, filter_key) in [(false, "exclude"), (true, "exclude"), (true, "ExcludeRule")]
        {
            let params = GenericTransferParams {
                resync: None,
                source: source.to_str().unwrap().into(),
                dest: "encrypted:".into(),
                rclone_config: json!({}),
                filter_options: filtered
                    .then(|| HashMap::from([(filter_key.into(), json!([".DS_Store", "._*"]))])),
                backend_options: Some(HashMap::from([("retries".into(), json!(1))])),
                runtime_remote_options: None,
                transfer_type: OperationType::Cryptcheck,
                is_dir: true,
                dry_run: None,
            };
            let body = params.to_rclone_body(false).unwrap();
            let mut args = vec![params.source.clone(), params.dest.clone()];
            args.extend(command_flags(&body, &schema).unwrap());
            assert!(args.contains(&"--retries=1".into()));
            let payload = backend.build_core_command_payload("cryptcheck", args, None);
            let result = rpc(crate::rclone::endpoints::core::COMMAND, &payload);
            assert_eq!(result["error"], !filtered, "{result}");
        }
    }

    #[test]
    fn test_copyurl_body_generation() {
        let params = GenericTransferParams {
            resync: None,
            source: "https://example.com/file.zip".to_string(),
            dest: "dst:Downloads".to_string(),
            rclone_config: json!({
                "autoFilename": true
            }),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Copyurl,
            is_dir: false,
            dry_run: None,
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("url").unwrap(), "https://example.com/file.zip");
        assert_eq!(obj.get("fs").unwrap(), "dst:");
        assert_eq!(obj.get("remote").unwrap(), "Downloads");
        assert_eq!(obj.get("autoFilename").unwrap(), true);
        assert_eq!(obj.get("_path").unwrap(), operations::COPYURL);
    }

    #[test]
    fn test_resolve_dry_run_explicit_and_auto_detect() {
        // Explicit true override
        let explicit_true = GenericTransferParams {
            resync: None,
            source: "src:".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: Some(true),
        };
        assert!(explicit_true.resolve_dry_run());

        // Explicit false override takes precedence over config
        let explicit_false = GenericTransferParams {
            resync: None,
            source: "src:".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({ "dryRun": true }),
            filter_options: None,
            backend_options: Some(HashMap::from([("DryRun".to_string(), json!(true))])),
            runtime_remote_options: None,
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: Some(false),
        };
        assert!(!explicit_false.resolve_dry_run());

        // Auto-detect for Bisync from rclone_config
        let bisync_detected = GenericTransferParams {
            resync: None,
            source: "p1".to_string(),
            dest: "p2".to_string(),
            rclone_config: json!({ "dry_run": true }),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Bisync,
            is_dir: true,
            dry_run: None,
        };
        assert!(bisync_detected.resolve_dry_run());

        // Auto-detect for Sync from backend_options
        let sync_detected = GenericTransferParams {
            resync: None,
            source: "src:".to_string(),
            dest: "dst:".to_string(),
            rclone_config: json!({}),
            filter_options: None,
            backend_options: Some(HashMap::from([("DryRun".to_string(), json!(true))])),
            runtime_remote_options: None,
            transfer_type: OperationType::Sync,
            is_dir: true,
            dry_run: None,
        };
        assert!(sync_detected.resolve_dry_run());
    }

    #[test]
    fn test_dry_run_payload_injection_for_bisync() {
        let params = GenericTransferParams {
            resync: None,
            source: "remote:p1".to_string(),
            dest: "local:/p2".to_string(),
            rclone_config: json!({ "resync": true }),
            filter_options: None,
            backend_options: None,
            runtime_remote_options: None,
            transfer_type: OperationType::Bisync,
            is_dir: true,
            dry_run: Some(true),
        };

        let body = params.to_rclone_body(false).unwrap();
        let obj = body.as_object().unwrap();

        assert_eq!(obj.get("path1").unwrap(), "remote:p1");
        assert_eq!(obj.get("path2").unwrap(), "local:/p2");
        assert_eq!(obj["dryRun"], true);
        assert_eq!(obj.get("dry_run").unwrap(), true);
        assert!(obj.get("resync").is_none());
        assert!(obj.get("_config").and_then(|c| c.get("DryRun")).is_none());
    }

    #[test]
    fn a_dry_run_saved_under_an_older_name_is_renamed_and_still_read() {
        let mut saved = json!({ "dryRun": true, "DryRun": false, "transfers": 4 });
        assert!(lookup_dry_run(&saved, None, OperationType::Bisync));
        normalize_dry_run(saved.as_object_mut().unwrap());
        assert_eq!(saved, json!({ "dry_run": true, "transfers": 4 }));
        // A `dry_run` already there wins over an older name.
        let mut both = json!({ "dry_run": false, "dryRun": true });
        normalize_dry_run(both.as_object_mut().unwrap());
        assert_eq!(both, json!({ "dry_run": false }));
        // The backend options decide for the operations other than bisync.
        let backend = HashMap::from([("DryRun".to_string(), json!(true))]);
        assert!(lookup_dry_run(
            &json!({}),
            Some(&backend),
            OperationType::Sync
        ));
        assert!(!lookup_dry_run(
            &json!({}),
            Some(&backend),
            OperationType::Bisync
        ));
    }
}
