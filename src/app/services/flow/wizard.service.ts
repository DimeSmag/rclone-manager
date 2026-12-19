import { Injectable, Injector, inject } from '@angular/core';
import { toObservable } from '@angular/core/rxjs-interop';
import {
  EMPTY,
  distinctUntilChanged,
  filter,
  firstValueFrom,
  fromEvent,
  map,
  skipWhile,
  takeUntil,
  timeout,
} from 'rxjs';
import {
  BATCH_OP_LABELS,
  BISYNC_TARGET_CHANGED,
  BisyncResyncOptions,
  JOB_STATUS,
  REMOTE_CONFIG_KEYS,
  JobInfo,
  LocalDrive,
  PrimaryActionType,
  QuickRun,
  QuickRunInput,
  RepairSheetType,
  SyncOperationType,
  isBisyncTargetChanged,
} from '@app/types';
import { TauriBaseService } from '../infrastructure/platform/tauri-base.service';
import { isAndroid } from '../infrastructure/platform/api-client.service';
import { PathService } from '../infrastructure/platform/path.service';
import { RemoteFacadeService } from '../facade/remote-facade.service';
import { PathInspectionService } from '../infrastructure/platform/path-inspection.service';
import { SystemInfoService } from '../infrastructure/system/system-info.service';
import { BackendService } from '../infrastructure/system/backend.service';
import { SystemHealthService } from '../infrastructure/maintenance/system-health.service';
import { AppSettingsService } from '../settings/app-settings.service';
import { FileSystemService } from '../operations/file-system.service';
import { WindowsMountTargetService } from '../operations/windows-mount-target.service';
import { RemoteManagementService } from '../remote/remote-management.service';
import { RemoteDiskUsageService } from '../remote/remote-disk-usage.service';
import { NAMES_ONLY, RemoteFileOperationsService } from '../remote/remote-file-operations.service';
import { RemotePresetsService } from '../remote/remote-presets';
import { JobManagementService } from '../operations/job-management.service';
import { MountManagementService } from '../operations/mount-management.service';
import { ServeManagementService } from '../operations/serve-management.service';
import { QuickRunSaveResult, QuickRunService } from './quick-run.service';
import { generatePrefixedId } from 'src/app/shared/utils';
import { FILE_REPORT_OPERATIONS } from 'src/app/shared/utils/job-report.util';
import {
  ExistingSetup,
  WIZARD_OPERATIONS,
  WizardDestination,
  WizardDestinationSetting,
  WizardNetwork,
  WizardPlan,
  WizardPresets,
  WizardProfileSave,
  PreviewResult,
  asDryRun,
  buildPlanProfile,
  buildPreview,
  describeSetup,
  isLoopbackHost,
  resolveDestination,
} from 'src/app/shared/utils/wizard.util';

export interface WizardRemote {
  readonly name: string;
  readonly type: string;
}

export class WizardPreviewError extends Error {
  constructor(
    key: 'modals.bisyncResync.previewCancelFailed' | 'modals.bisyncResync.previewCleanupFailed',
    readonly recover?: () => Promise<void>,
    readonly awaitingStop = false
  ) {
    super(key);
  }
}

/** Where the wizard runs, which decides the words it uses and the options it offers. */
export interface WizardEnvironment {
  readonly remotes: readonly WizardRemote[];
  /** Home folder of the machine rclone runs on, when rclone reports one. */
  readonly home?: string;
  readonly homeFree?: number;
  /** The files live on another machine: the server web UI or a remote rclone backend. */
  readonly isRemoteHost: boolean;
  readonly isAndroid: boolean;
  /** A mount can go to a drive letter (Windows with a local rclone). */
  readonly canUseDriveLetter: boolean;
  /** "Start with the computer" exists on this build. */
  readonly canStartOnLogin: boolean;
  readonly startsOnLogin: boolean;
}

/** What the wizard learns from starting what it saved. */
export interface WizardExecution {
  readonly executeId?: string;
  readonly jobId?: number;
  readonly startUnconfirmed?: boolean;
  readonly serveAddr?: string;
  readonly mountPoint?: string;
}

export interface WizardSettings {
  /** Opens the wizard when a new cloud has been added. */
  readonly afterRemote: boolean;
  /** What the settings say; `auto` follows the startup view. */
  readonly setting: WizardDestinationSetting;
  /** Where that puts what the wizard sets up. */
  readonly destination: WizardDestination;
  /** Shows the mascot in the main window. */
  readonly showMascot: boolean;
}

/** What tells one setup from another when asking how it is doing. */
export type SetupIdentity = Pick<ExistingSetup, 'kind' | 'id' | 'name' | 'remoteName'>;

/** What it takes to take a setup back: its name, and for a Quick Run its id. */
export interface WizardSetupRef {
  readonly backendName: string;
  readonly backendRevision?: string;
  readonly name: string;
  readonly destination?: WizardDestination;
  readonly quickRun?: { readonly id: string };
  readonly execution?: WizardExecution | null;
}

export interface WizardApplyResult {
  readonly backendName: string;
  readonly backendRevision?: string;
  readonly destination: WizardDestination;
  /** The name of the Quick Run or of the profile that was saved. */
  readonly name: string;
  readonly quickRun?: QuickRun;
  readonly execution: WizardExecution | null;
  /** The first two-way run finished and the next runs no longer rebuild the listings. */
  readonly firstRunDone?: boolean;
}

export interface WizardSaveAttempt {
  readonly id: string;
  unconfirmed?: boolean;
  profile?: WizardProfileSave;
}

const ORIGIN = 'quickrun';

const JOB_OBSERVATION_TIMEOUT_MS = 30_000;
const HOME_LABEL = 'titlebar.home';

function isUnsavedProfileRejection(rejection: string | undefined): boolean {
  if (!rejection?.startsWith('{')) return false;
  try {
    const error = JSON.parse(rejection);
    return error?.key === BISYNC_TARGET_CHANGED && error.params?.wizardProfileMissing === 'true';
  } catch {
    return false;
  }
}

/**
 * Real data and actions behind the "What do you want to do?" wizard. Everything it shows comes
 * from rclone or the system; nothing is estimated.
 */
@Injectable({ providedIn: 'root' })
export class WizardService extends TauriBaseService {
  private readonly injector = inject(Injector);
  private readonly remoteManagement = inject(RemoteManagementService);
  private readonly diskUsage = inject(RemoteDiskUsageService);
  private readonly fileOps = inject(RemoteFileOperationsService);
  private readonly presetsService = inject(RemotePresetsService);
  private readonly systemInfo = inject(SystemInfoService);
  private readonly systemHealth = inject(SystemHealthService);
  private readonly backend = inject(BackendService);
  private readonly appSettings = inject(AppSettingsService);
  private readonly remoteFacade = inject(RemoteFacadeService);
  private readonly paths = inject(PathService);
  private readonly pathInspection = inject(PathInspectionService);
  private readonly fileSystem = inject(FileSystemService);
  private readonly windowsMountTarget = inject(WindowsMountTargetService);
  private readonly quickRuns = inject(QuickRunService);
  private readonly jobs = inject(JobManagementService);
  private readonly mounts = inject(MountManagementService);
  private readonly serves = inject(ServeManagementService);

  /**
   * Mounting needs FUSE (or WinFsp) and it is not installed. Live, not part of the environment
   * the wizard loads once: installing the plugin from the review clears the warning.
   */
  readonly mountPluginMissing = this.systemHealth.mountPluginMissing;
  /** The user turned the mount plugin check off, so a missing plugin warns but does not block. */
  readonly mountPluginCheckSkipped = this.systemHealth.skipMountPluginCheck;

  async loadEnvironment(): Promise<WizardEnvironment> {
    const [configs, drives, startOnLogin] = await Promise.all([
      this.remoteManagement.getAllRemoteConfigs(),
      this.remoteManagement.getLocalDrives().catch((): LocalDrive[] => []),
      this.appSettings.getSettingValue<boolean>('general.start_on_startup'),
    ]);
    const remotes = Object.entries(configs).map(([name, config]) => ({
      name,
      type: String((config as { type?: unknown } | null)?.type ?? ''),
    }));
    const homeDrive = drives.find(d => d.label === HOME_LABEL) ?? drives[0];
    const home = homeDrive?.name || undefined;
    const android = isAndroid();
    return {
      remotes,
      home,
      // The drive list leaves the space of a folder that is not a mount point at 0; rclone knows.
      homeFree: home ? await this.localFree(home) : undefined,
      isRemoteHost: !this.isTauri || !this.backend.isLocalBackend(),
      isAndroid: android,
      canUseDriveLetter: this.fileSystem.canSelectDriveLetter(),
      canStartOnLogin: startOnLogin !== undefined,
      startsOnLogin: startOnLogin === true,
    };
  }

  /** Used and free bytes on the remote; empty when the backend does not report them. */
  async cloudUsage(remoteName: string): Promise<{ used?: number; free?: number }> {
    try {
      const usage = await this.diskUsage.load(remoteName);
      return { used: usage?.used, free: usage?.free };
    } catch {
      return {};
    }
  }

  /** Free bytes on the disk that holds `dir`, or on its closest existing parent. */
  async localFree(dir: string): Promise<number | undefined> {
    let current = dir;
    for (let depth = 0; current && depth < 32; depth++) {
      const free = await this.freeOf(current);
      if (free !== undefined) {
        return free;
      }
      const parent = this.paths.getParentPath(current);
      if (!parent || parent === current) {
        return undefined;
      }
      current = parent;
    }
    return undefined;
  }

  /**
   * The file manager's own way first (`operations/about` on the local path), `core/du` second.
   * A folder that does not exist yet fails both, which is why the caller walks up to its parent.
   */
  private async freeOf(dir: string): Promise<number | undefined> {
    const { root, relative } = this.paths.splitLocalForStat(dir);
    let aboutError: unknown;
    try {
      const { free } = await this.fileOps.getDiskUsage(root, relative, ORIGIN);
      if (typeof free === 'number') return free;
    } catch (error) {
      aboutError = error;
    }
    try {
      const { free } = await this.systemInfo.getLocalDiskUsage(dir);
      if (typeof free === 'number') return free;
    } catch (error) {
      console.error('[Wizard] No free space for', dir, { about: aboutError, du: error });
    }
    return undefined;
  }

  /** A new target can include folders that will be created at setup time. */
  async verifyBisyncPaths(
    remoteName: string,
    localPath: string,
    remotePath: string
  ): Promise<boolean> {
    const { root, relative } = this.paths.splitLocalForStat(localPath);
    const entries = await Promise.all([
      this.fileOps.getStat(root, relative, NAMES_ONLY, ORIGIN),
      this.fileOps.getStat(`${remoteName}:`, remotePath.replace(/^\/+/, ''), NAMES_ONLY, ORIGIN),
    ]);
    return entries.every(({ item }) => item === null || item?.IsDir === true);
  }

  /** Whether `localPath` already exists as a folder; `null` when it is a file or cannot be checked. */
  async localFolderExists(localPath: string): Promise<boolean | null> {
    const trimmed = localPath.trim();
    if (!trimmed) return false;
    try {
      const { root, relative } = this.paths.splitLocalForStat(trimmed);
      const { item } = await this.fileOps.getStat(root, relative, NAMES_ONLY, ORIGIN);
      if (item === null) return false;
      return item?.IsDir === true ? true : null;
    } catch {
      return null;
    }
  }

  /** Total bytes under an rclone path, local or remote; undefined when it cannot be measured. */
  async folderSize(fs: string): Promise<number | undefined> {
    try {
      return (await this.fileOps.getSize(fs, undefined, ORIGIN)).bytes;
    } catch {
      return undefined;
    }
  }

  /** Names of the visible folders right under a local folder. */
  async localFolders(dir: string): Promise<string[]> {
    const { root, relative } = this.paths.splitLocalForStat(dir);
    return this.listFolders(root, relative);
  }

  private async listFolders(root: string, relative: string): Promise<string[]> {
    try {
      const { list } = await this.fileOps.getRemotePaths(
        root,
        relative,
        { ...NAMES_ONLY, dirsOnly: true },
        ORIGIN
      );
      return (list ?? [])
        .filter(entry => entry.IsDir && !entry.Name.startsWith('.'))
        .map(entry => entry.Name)
        .sort((a, b) => a.localeCompare(b));
    } catch {
      return [];
    }
  }

  /**
   * Where a new mount or two-way copy of this remote goes by default: a free drive letter for a
   * mount on Windows, otherwise the folder the app's settings choose.
   */
  async defaultLocalPath(remoteName: string, kind: 'mount' | 'bisync'): Promise<string> {
    try {
      if (kind === 'mount') {
        const letter = await this.windowsMountTarget.defaultDriveLetter(remoteName);
        if (letter) return letter;
      }
      return await this.pathInspection.resolveDefaultPath(remoteName, kind);
    } catch {
      return '';
    }
  }

  /**
   * Where a phone finds the share. When rclone runs here, the addresses of this machine. For a
   * remote backend those would be the wrong ones and rclone reports none of its own, so it is the
   * address the app connects to it with, unless that one only works from this machine (an SSH
   * tunnel to `localhost`).
   */
  async network(): Promise<WizardNetwork | null> {
    if (!this.backend.isLocalBackend()) {
      const active = this.backend.backends().find(b => b.name === this.backend.activeBackend());
      const host = active?.host.trim();
      return host && !isLoopbackHost(host) ? { addresses: [host], viaBackend: true } : null;
    }
    try {
      const { hostName, addresses } = await this.systemInfo.getLocalAddresses();
      return { hostName, addresses };
    } catch (error) {
      console.debug('[Wizard] No network addresses:', error);
      return null;
    }
  }

  /**
   * Whether a port on the machine rclone runs on is free to listen on. `null` when that is not
   * known: rclone runs elsewhere, or this build has no such check (rclone built into the app).
   */
  async portFree(port: number): Promise<boolean | null> {
    if (!this.backend.isLocalBackend()) return null;
    try {
      return await this.invokeCommand<boolean>('check_port_available', { port });
    } catch {
      return null;
    }
  }

  /** The first free port from `from` upward, for a port that is taken; `null` when unknown. */
  async nextFreePort(from: number): Promise<number | null> {
    if (!this.backend.isLocalBackend()) return null;
    try {
      return await this.invokeCommand<number>('find_available_port', { startPort: from });
    } catch {
      return null;
    }
  }

  /** Presets a new remote of this type gets on this system: VFS cache, mount type and options. */
  presets(remoteType: string): WizardPresets {
    const { vfs, mount } = this.presetsService.resolvePresets(remoteType);
    return { vfs, mount };
  }

  installMountPlugin(): void {
    void this.systemHealth.showRepairSheet({ type: RepairSheetType.MOUNT_PLUGIN });
  }

  /**
   * Runs the operation once as a dry run and reports what it would change. Keeps the temporary
   * Quick Run if the stop of an identified job still needs confirmation.
   */
  async preview(
    input: QuickRunInput,
    previewName: string,
    onStarted?: (executeId: string) => void,
    options: {
      signal?: AbortSignal;
      resync?: BisyncResyncOptions;
      destination?: WizardDestination;
    } = {}
  ): Promise<PreviewResult | null> {
    const { signal, resync } = options;
    if (signal?.aborted) return null;
    const backendName = this.backend.activeBackend();
    if (input.operationType === 'bisync' && (!resync || resync.backendName !== backendName)) {
      throw new Error(BISYNC_TARGET_CHANGED);
    }
    const profile = options.destination === 'profile' && input.operationType === 'bisync';
    const preview = {
      backendName,
      executeId: generatePrefixedId('preview'),
      ...(profile ? { profile: true } : {}),
    };
    const draft = { ...asDryRun(input), name: previewName };
    if (profile) draft.config.app = { ...input.config.app, showOnTray: false };
    let saved: QuickRunSaveResult | null;
    try {
      saved = await this.quickRuns.save(
        draft,
        backendName,
        true,
        preview,
        ...(resync ? [resync.backendRevision] : [])
      );
    } catch (error) {
      if (isBisyncTargetChanged(error)) throw error;
      const removeUnconfirmed = async (): Promise<void> => {
        if (!(await this.quickRuns.remove('', backendName, preview))) {
          throw new WizardPreviewError(
            'modals.bisyncResync.previewCleanupFailed',
            removeUnconfirmed
          );
        }
      };
      await removeUnconfirmed();
      return null;
    }
    if (!saved) return null;
    let cleanupPending = true;
    const removePreview = async (): Promise<void> => {
      if (!cleanupPending) return;
      if (!(await this.quickRuns.remove(saved.id, backendName, preview))) {
        throw new WizardPreviewError('modals.bisyncResync.previewCleanupFailed', removePreview);
      }
      cleanupPending = false;
    };
    let awaitingStop = false;
    const recover = async (): Promise<void> => {
      if (!(await this.quickRuns.recoverPreview(saved.id, preview))) {
        throw new WizardPreviewError('modals.bisyncResync.previewCancelFailed', recover, true);
      }
      cleanupPending = false;
    };
    try {
      if (signal?.aborted || saved.automationError) return null;
      const confirmed =
        resync && input.operationType === 'bisync' ? { ...resync, dryRun: true } : undefined;
      const execution = await this.quickRuns.start(saved.id, confirmed, preview).catch(error => {
        if (isBisyncTargetChanged(error)) throw error;
        awaitingStop = true;
        return null;
      });
      if (!execution) return null;
      const { jobId, executeId } = execution;
      let stopped: Promise<boolean> | undefined;
      const cancel = (): void => {
        stopped ??=
          jobId === undefined
            ? recover().then(() => true)
            : this.quickRuns.stop(saved.id, {
                backendName,
                jobId,
                executeId,
                waitForCompletion: true,
              });
      };
      signal?.addEventListener('abort', cancel, { once: true });
      try {
        if (signal?.aborted) {
          cancel();
          return null;
        }
        onStarted?.(executeId);
        if (signal?.aborted) return null;
        let job: JobInfo;
        try {
          job = await this.waitForJob(executeId, signal);
          if (job.status !== JOB_STATUS.Completed) {
            throw new Error(job.error || job.stats.lastError);
          }
        } catch (error) {
          cancel();
          throw error;
        }
        if (signal?.aborted) return null;
        const report = FILE_REPORT_OPERATIONS.has(input.operationType)
          ? await this.jobs.getJobReport(job.jobid).catch(() => null)
          : null;
        const stats = await this.jobs.getJobStats(job.jobid, job.execute_id).catch(() => null);
        const result = buildPreview(input.operationType, { ...job.stats, ...stats }, report);
        if (profile && !execution.profileSnapshotId) throw new Error(BISYNC_TARGET_CHANGED);
        return execution.profileSnapshotId
          ? { ...result, profileSnapshotId: execution.profileSnapshotId }
          : result;
      } catch (error) {
        if (signal?.aborted) return null;
        throw error;
      } finally {
        signal?.removeEventListener('abort', cancel);
        if (stopped) awaitingStop = !(await stopped.catch(() => false));
      }
    } finally {
      await (awaitingStop
        ? Promise.reject(
            new WizardPreviewError('modals.bisyncResync.previewCancelFailed', recover, true)
          )
        : removePreview());
    }
  }

  /** The wizard's own settings, and where they say it keeps what it sets up. */
  async settings(): Promise<WizardSettings> {
    const [afterRemote, destination, defaultView, showMascot] = await Promise.all([
      this.appSettings.getSettingValue<boolean>('wizard.after_remote'),
      this.appSettings.getSettingValue<string>('wizard.destination'),
      this.appSettings.getSettingValue<string>('general.default_view'),
      this.appSettings.getSettingValue<boolean>('wizard.show_mascot'),
    ]).catch(() => [undefined, undefined, undefined, undefined]);
    const setting = destination === 'quick_run' || destination === 'profile' ? destination : 'auto';
    return {
      afterRemote: afterRemote !== false,
      setting,
      destination: resolveDestination(setting, defaultView),
      showMascot: showMascot === true,
    };
  }

  /** `auto` becomes the destination the startup view asks for. */
  async resolveDestination(setting: WizardDestinationSetting): Promise<WizardDestination> {
    const defaultView = await this.appSettings
      .getSettingValue<string>('general.default_view')
      .catch(() => undefined);
    return resolveDestination(setting, defaultView);
  }

  saveAfterRemote(value: boolean): Promise<void> {
    return this.appSettings.saveSetting('wizard', 'after_remote', value);
  }

  saveDestination(setting: WizardDestinationSetting): Promise<void> {
    return this.appSettings.saveSetting('wizard', 'destination', setting);
  }

  saveShowMascot(value: boolean): Promise<void> {
    return this.appSettings.saveSetting('wizard', 'show_mascot', value);
  }

  async apply(
    input: QuickRunInput,
    wizardPlan: WizardPlan,
    options: {
      destination?: WizardDestination;
      startOnLogin?: boolean;
      onStarted?: (executeId: string) => void;
      resync?: BisyncResyncOptions;
      profileSnapshotId?: string;
      saveAttempt?: WizardSaveAttempt;
    } = {}
  ): Promise<WizardApplyResult | null> {
    const { firstRunResync } = wizardPlan;
    const resync = firstRunResync ? options.resync : undefined;
    const backendName = this.backend.activeBackend();
    if (firstRunResync && (!resync || resync.backendName !== backendName)) {
      throw new Error(BISYNC_TARGET_CHANGED);
    }
    const attempt = resync
      ? (options.saveAttempt ?? { id: generatePrefixedId('wizard-save') })
      : undefined;
    if (!attempt?.unconfirmed)
      await this.pathInspection
        .createRequiredDirectoriesForOperation(
          input.operationType,
          input.config.rclone,
          backendName,
          ...(resync ? [resync.backendRevision] : [])
        )
        .catch(async error => {
          if (resync && isBisyncTargetChanged(error)) {
            await (options.destination === 'profile'
              ? this.refreshProfileResyncTarget()
              : this.quickRuns.refreshResyncTarget());
            throw error;
          }
          console.warn('[Wizard] Could not prepare the folders:', error);
        });

    const result =
      options.destination === 'profile'
        ? await this.startProfile(
            input,
            backendName,
            options.onStarted,
            resync,
            attempt,
            options.profileSnapshotId
          )
        : await this.startQuickRun(input, backendName, options.onStarted, resync, attempt);
    if (!result) return null;

    if (options.startOnLogin) {
      await this.appSettings
        .saveSetting('general', 'start_on_startup', true)
        .catch(error => console.warn('[Wizard] Could not turn on start with the system:', error));
    }

    if (!resync) return result;
    const executeId = result.execution?.executeId;
    const job =
      executeId && !result.execution?.startUnconfirmed
        ? await this.waitForJob(executeId, undefined, backendName, result.execution?.jobId).catch(
            () => undefined
          )
        : undefined;
    return {
      ...result,
      backendRevision: resync.backendRevision,
      firstRunDone: job?.status === JOB_STATUS.Completed,
    };
  }

  private async startQuickRun(
    input: QuickRunInput,
    backendName: string,
    onStarted?: (executeId: string) => void,
    resync?: BisyncResyncOptions,
    attempt?: WizardSaveAttempt
  ): Promise<WizardApplyResult | null> {
    const saved =
      resync && attempt
        ? await this.quickRuns
            .save(input, backendName, true, undefined, resync.backendRevision, attempt.id)
            .catch(error => {
              if (!isBisyncTargetChanged(error)) attempt.unconfirmed = true;
              throw error;
            })
        : await this.quickRuns.save(input, backendName);
    if (!saved) return null;
    const { automationError, ...quickRun } = saved;
    if (automationError || attempt?.unconfirmed) {
      return resync
        ? { destination: 'quick_run', backendName, name: quickRun.name, quickRun, execution: null }
        : null;
    }
    const executeId = resync ? generatePrefixedId('wizard-resync') : undefined;
    const execution = resync
      ? await this.quickRuns
          .start(quickRun.id, resync, undefined, executeId)
          .catch(() => ({ executeId, startUnconfirmed: true }))
      : await this.quickRuns.start(quickRun.id);
    if (execution?.executeId && !('startUnconfirmed' in execution))
      onStarted?.(execution.executeId);
    return { destination: 'quick_run', backendName, name: quickRun.name, quickRun, execution };
  }

  /**
   * The profile the wizard would save for this operation, against the profiles the remote has now
   * (so that its name is free), without saving it. Null for an operation with no profiles.
   */
  async planProfile(input: QuickRunInput): Promise<WizardProfileSave | null> {
    return buildPlanProfile(input, await this.remoteSettings(input.remoteName));
  }

  /** The remote's settings as the settings file holds them now. */
  private async remoteSettings(
    remoteName: string,
    backendName?: string
  ): Promise<Record<string, unknown>> {
    const all = await this.appSettings.getRemoteSettings(backendName);
    return all[remoteName] ?? {};
  }

  private async startProfile(
    input: QuickRunInput,
    backendName: string,
    onStarted?: (executeId: string) => void,
    resync?: BisyncResyncOptions,
    attempt?: WizardSaveAttempt,
    profileSnapshotId?: string
  ): Promise<WizardApplyResult | null> {
    const { remoteName, operationType } = input;
    const profile =
      attempt?.profile ??
      buildPlanProfile(input, await this.remoteSettings(remoteName, backendName));
    if (!profile) return null;
    if (attempt) attempt.profile = profile;
    if (resync && attempt) {
      const saved = await this.appSettings
        .saveRemoteSettings(
          remoteName,
          profile.settings,
          backendName,
          true,
          resync.backendRevision,
          {
            name: profile.name,
            saveId: attempt.id,
            ...(profileSnapshotId ? { profileSnapshotId } : {}),
          }
        )
        .catch(async error => {
          const rejection = this.commandRejection(error);
          if (isUnsavedProfileRejection(rejection)) {
            attempt.unconfirmed = false;
            attempt.profile = undefined;
            await this.refreshProfileResyncTarget();
            throw new Error(BISYNC_TARGET_CHANGED, { cause: error });
          }
          if (isBisyncTargetChanged(error)) {
            if (!attempt.unconfirmed) attempt.profile = undefined;
            await this.refreshProfileResyncTarget();
            throw error;
          }
          if (rejection === undefined) attempt.unconfirmed = true;
          if (!attempt.unconfirmed) attempt.profile = undefined;
          throw error;
        });
      if (saved.automationError || saved.recovered || attempt.unconfirmed) {
        return { destination: 'profile', backendName, name: saved.profileName, execution: null };
      }
    } else {
      const automationError = await this.appSettings.saveRemoteSettings(
        remoteName,
        profile.settings,
        backendName
      );
      if (automationError) throw new Error(automationError);
    }

    let execution: WizardExecution;
    if (operationType === 'mount') {
      await this.mounts.mountRemoteProfile(
        remoteName,
        profile.name,
        'dashboard',
        undefined,
        backendName
      );
      execution = {};
    } else if (operationType === 'serve') {
      const started = await this.serves.startServeProfile(remoteName, profile.name, backendName);
      execution = { serveAddr: started.addr };
    } else {
      const executeId = resync ? generatePrefixedId('wizard-resync') : undefined;
      try {
        const jobId = await this.jobs.startProfileBatch(
          BATCH_OP_LABELS[operationType as SyncOperationType],
          {
            remoteName,
            profileName: profile.name,
            source: 'dashboard',
            backendName,
            ...(resync ? { resync, executeId } : {}),
            ...(profileSnapshotId ? { profileSnapshotId } : {}),
          }
        );
        if (executeId) {
          execution = { executeId, jobId };
          onStarted?.(executeId);
        } else {
          const job = await this.waitForProfileJob(jobId, backendName, remoteName, profile.name);
          execution = { executeId: job?.execute_id };
          if (job) onStarted?.(job.execute_id);
        }
      } catch (error) {
        if (!resync) throw error;
        if (isBisyncTargetChanged(error)) {
          await this.refreshProfileResyncTarget();
          execution = {};
        } else {
          execution = this.isUnconfirmedStart(error) ? { executeId, startUnconfirmed: true } : {};
        }
      }
    }
    return { destination: 'profile', backendName, name: profile.name, execution };
  }

  private async refreshProfileResyncTarget(): Promise<void> {
    await Promise.allSettled([this.backend.loadBackends(), this.remoteFacade.refreshAll()]);
  }

  /**
   * Takes back what `apply` set up: stops what runs from it, then deletes the Quick Run or the
   * profile. The files in the cloud and on this computer are never touched.
   */
  async undo(
    result: WizardSetupRef,
    remoteName: string,
    operationType: PrimaryActionType
  ): Promise<void> {
    const { quickRun, backendName, backendRevision } = result;
    if (backendName !== this.backend.activeBackend()) {
      throw new Error(BISYNC_TARGET_CHANGED);
    }
    const resyncExecution = operationType === 'bisync' ? result.execution?.executeId : undefined;
    if (resyncExecution) {
      await this.invokeCommand('stop_resync_execution', {
        backendName,
        backendRevision,
        executeId: resyncExecution,
        remoteName,
        starter: quickRun
          ? { kind: 'quick_run', id: quickRun.id, name: result.name }
          : { kind: 'profile', name: result.name },
        startConfirmed: !result.execution?.startUnconfirmed,
      });
    }
    if (quickRun) {
      await this.quickRuns.stop(quickRun.id, {
        backendName,
        ...(backendRevision ? { backendRevision } : {}),
        throwOnError: true,
      });
      const removed = backendRevision
        ? await this.quickRuns.remove(quickRun.id, backendName, undefined, backendRevision)
        : await this.quickRuns.remove(quickRun.id, backendName);
      if (!removed) {
        throw new Error('The Quick Run could not be removed');
      }
      return;
    }
    if (!backendRevision) {
      for (const mount of this.mounts.getMountsForRemoteProfile(remoteName, result.name)) {
        await this.mounts.unmountRemote(mount.mount_point, remoteName, backendName);
      }
      for (const serve of this.serves.getServesForRemoteProfile(remoteName, result.name)) {
        await this.serves.stopServe(serve.id, remoteName, backendName);
      }
      if (!resyncExecution && result.execution?.executeId) {
        await this.cancel(result.execution.executeId, backendName);
      }
    }
    const configKey = REMOTE_CONFIG_KEYS[operationType];
    const settings = await this.remoteSettings(remoteName, backendName);
    const profiles = { ...(settings[configKey] as Record<string, unknown> | undefined) };
    delete profiles[result.name];
    if (backendRevision) {
      await this.appSettings.saveRemoteSettings(
        remoteName,
        { [configKey]: profiles },
        backendName,
        false,
        backendRevision
      );
    } else {
      await this.appSettings.saveRemoteSettings(remoteName, { [configKey]: profiles }, backendName);
    }
  }

  /**
   * Every Quick Run and profile the wizard can describe, in its own words. Profiles are read from
   * the settings of all remotes; the ones it could not have made are left out.
   */
  async loadSetups(remoteNames: readonly string[]): Promise<ExistingSetup[]> {
    await this.quickRuns.refresh();
    const all = this.remoteFacade.remoteSettings();
    const setups: ExistingSetup[] = [];
    for (const qr of this.quickRuns.quickRuns()) {
      const setup = describeSetup(
        {
          kind: 'quick_run',
          id: qr.id,
          name: qr.name,
          remoteName: qr.remoteName,
          operationType: qr.operationType,
          config: qr.config,
        },
        remoteNames
      );
      if (setup) setups.push(setup);
    }
    for (const [remoteName, settings] of Object.entries(all)) {
      for (const operationType of WIZARD_OPERATIONS) {
        const profiles = settings[REMOTE_CONFIG_KEYS[operationType]] as
          Record<string, unknown> | undefined;
        for (const [name, config] of Object.entries(profiles ?? {})) {
          const setup = describeSetup(
            { kind: 'profile', name, remoteName, operationType, config },
            remoteNames
          );
          if (setup) setups.push(setup);
        }
      }
    }
    return setups;
  }

  /** The live job of an execution, for showing its progress. */
  job(executeId: string): JobInfo | undefined {
    return this.jobs.jobs().find(job => job.execute_id === executeId);
  }

  /** Stops the live job of a setup that is being removed. */
  async cancel(executeId: string, backendName: string): Promise<void> {
    const job = this.job(executeId);
    if (job?.backend_name === backendName && job.status === JOB_STATUS.Running) {
      await this.jobs.stopJob(job.jobid, backendName);
    }
  }

  /** The system folder picker, for the folder a Windows mount is made in. */
  pickFolder(initialPath?: string): Promise<string> {
    return this.fileSystem.selectFolder(false, initialPath);
  }

  /** Opens a local folder the way the rest of the app does: the system file manager, or our own browser. */
  openFolder(path: string): Promise<void> {
    return this.fileSystem.openInFiles(path);
  }

  /** The job a profile started, which carries the profile's name as its starter. */
  private waitForProfileJob(
    jobId: number,
    backendName: string,
    remoteName: string,
    profileName: string
  ): Promise<JobInfo | undefined> {
    return firstValueFrom(
      toObservable(this.jobs.jobs, { injector: this.injector }).pipe(
        map(list =>
          list.find(
            job =>
              job.jobid === jobId &&
              job.backend_name === backendName &&
              job.remote_name === remoteName &&
              job.starter?.kind === 'profile' &&
              job.starter.name === profileName
          )
        ),
        filter((job): job is JobInfo => !!job),
        timeout(10_000)
      )
    ).catch(() => undefined);
  }

  /**
   * Waits for a terminal status in the job list. Losing the job or its updates rejects the wait.
   */
  private waitForJob(
    executeId: string,
    signal?: AbortSignal,
    backendName?: string,
    jobId?: number
  ): Promise<JobInfo> {
    return firstValueFrom(
      toObservable(this.jobs.jobs, { injector: this.injector }).pipe(
        map(list =>
          list.find(
            job =>
              job.execute_id === executeId &&
              (backendName === undefined || job.backend_name === backendName) &&
              (jobId === undefined || job.jobid === jobId)
          )
        ),
        skipWhile(job => !job),
        distinctUntilChanged(),
        timeout(JOB_OBSERVATION_TIMEOUT_MS),
        map(job => {
          if (!job) throw new Error('The job left the list before it stopped.');
          return job;
        }),
        filter(job => job.status !== JOB_STATUS.Running),
        takeUntil(signal ? fromEvent(signal, 'abort') : EMPTY)
      )
    );
  }
}
