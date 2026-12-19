import { TestBed } from '@angular/core/testing';
import { computed, signal } from '@angular/core';
import { HttpErrorResponse } from '@angular/common/http';
import { TranslateService } from '@ngx-translate/core';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { JOB_STATUS, JobInfo, QuickRun, QuickRunInput } from '@app/types';
import { WizardPreviewError, WizardSaveAttempt, WizardService } from './wizard.service';
import { QuickRunService } from './quick-run.service';
import { ApiClientService } from '../infrastructure/platform/api-client.service';
import { NotificationService } from '../ui/notification.service';
import { BackendTranslationService } from '../i18n/backend-translation.service';
import { RemoteFacadeService } from '../facade/remote-facade.service';
import { RemoteManagementService } from '../remote/remote-management.service';
import { RemoteDiskUsageService } from '../remote/remote-disk-usage.service';
import { RemoteFileOperationsService } from '../remote/remote-file-operations.service';
import { RemotePresetsService } from '../remote/remote-presets';
import { SystemInfoService } from '../infrastructure/system/system-info.service';
import { SystemHealthService } from '../infrastructure/maintenance/system-health.service';
import { BackendService } from '../infrastructure/system/backend.service';
import { AppSettingsService } from '../settings/app-settings.service';
import { PathService } from '../infrastructure/platform/path.service';
import { PathInspectionService } from '../infrastructure/platform/path-inspection.service';
import { FileSystemService } from '../operations/file-system.service';
import { WindowsMountTargetService } from '../operations/windows-mount-target.service';
import { JobManagementService } from '../operations/job-management.service';
import { MountManagementService } from '../operations/mount-management.service';
import { ServeManagementService } from '../operations/serve-management.service';
import { resolvePlan } from 'src/app/shared/utils/wizard.util';

const input = (rclone: Record<string, unknown> = {}): QuickRunInput => ({
  name: 'Drive backup',
  operationType: 'copy',
  remoteName: 'drive',
  config: { app: { watchEnabled: true }, rclone: { srcFs: '/a', dstFs: 'drive:a', ...rclone } },
});

const job = (status: JobInfo['status'], stats: Partial<JobInfo['stats']> = {}): JobInfo =>
  ({
    jobid: 7,
    backend_name: 'Local',
    execute_id: 'exec-1',
    remote_name: 'drive',
    status,
    stats: { transfers: 0, bytes: 0, deletes: 0, errors: 0, lastError: '', ...stats },
  }) as unknown as JobInfo;

describe('WizardService', () => {
  let service: WizardService;
  const jobs = signal<JobInfo[]>([]);
  const recoverPreview = vi.fn();
  const save = vi.fn();
  const start = vi.fn();
  const remove = vi.fn();
  const stop = vi.fn();
  const facadeStart = vi.fn();
  const facadeStop = vi.fn();
  const refresh = vi.fn();
  const mountedRemotes = signal<{ starter?: unknown }[]>([]);
  const runningServes = signal<{ starter?: unknown }[]>([]);
  const quickRunList = signal<{ id: string }[]>([]);
  const unmountRemote = vi.fn();
  const stopServe = vi.fn();
  const mountsOf = vi.fn();
  const servesOf = vi.fn();
  const stopJob = vi.fn();
  const getJobReport = vi.fn();
  const openInFiles = vi.fn();
  const canSelectDriveLetter = vi.fn();
  const selectFolder = vi.fn();
  const defaultDriveLetter = vi.fn();
  const resolveDefaultPath = vi.fn();
  const saveSetting = vi.fn();
  const getSettingValue = vi.fn();
  const getLocalDiskUsage = vi.fn();
  const getLocalAddresses = vi.fn();
  const getRemoteSettings = vi.fn();
  const remoteSettings = vi.fn();
  const saveRemoteSettings = vi.fn();
  const startProfileBatch = vi.fn();
  const mountRemoteProfile = vi.fn();
  const startServeProfile = vi.fn();
  const invoke = vi.fn();
  const isLocalBackend = signal(true);
  const backends = signal<{ name: string; host: string }[]>([]);
  const activeBackend = signal('Local');
  const getDiskUsage = vi.fn();
  const getRemotePaths = vi.fn();
  const getStat = vi.fn();
  const getAllRemoteConfigs = vi.fn();
  const getLocalDrives = vi.fn();
  const createDirs = vi.fn();
  const mountPluginInstalled = signal<boolean | null>(true);
  const skipMountPluginCheck = signal(false);

  beforeEach(() => {
    TestBed.resetTestingModule();
    jobs.set([]);
    isLocalBackend.set(true);
    backends.set([]);
    activeBackend.set('Local');
    for (const fn of [
      save,
      start,
      remove,
      stop,
      facadeStart,
      facadeStop,
      unmountRemote,
      stopServe,
      stopJob,
      saveSetting,
      getSettingValue,
      getLocalDiskUsage,
      saveRemoteSettings,
      startProfileBatch,
      mountRemoteProfile,
      startServeProfile,
    ]) {
      fn.mockReset();
    }
    startProfileBatch.mockResolvedValue(7);
    saveRemoteSettings.mockImplementation(
      async (_remote, _settings, _backend, _report, _revision, create) =>
        create ? { profileName: create.name, automationError: null, recovered: false } : null
    );
    recoverPreview.mockReset().mockResolvedValue(true);
    invoke.mockReset();
    getRemoteSettings.mockReset().mockResolvedValue({});
    remoteSettings.mockReset().mockReturnValue({});
    getDiskUsage.mockRejectedValue(new Error('about unavailable'));
    getRemotePaths.mockReset();
    getStat.mockReset();
    getAllRemoteConfigs.mockReset().mockResolvedValue({ drive: { type: 'drive' }, box: {} });
    getLocalDrives.mockReset().mockResolvedValue([
      { name: '/', label: 'nautilus.titles.fileSystem' },
      { name: '/home/me', label: 'titlebar.home' },
    ]);
    createDirs.mockReset().mockResolvedValue(undefined);
    saveSetting.mockResolvedValue(undefined);
    remove.mockResolvedValue(true);
    stop.mockResolvedValue(undefined);
    quickRunList.set([]);
    mountedRemotes.set([]);
    runningServes.set([]);
    refresh.mockReset().mockResolvedValue(undefined);
    mountsOf.mockReset().mockReturnValue([]);
    servesOf.mockReset().mockReturnValue([]);
    mountPluginInstalled.set(true);
    skipMountPluginCheck.set(false);

    TestBed.configureTestingModule({
      providers: [
        WizardService,
        { provide: ApiClientService, useValue: { invoke } },
        {
          provide: RemoteFacadeService,
          useValue: {
            startJob: facadeStart,
            stopJob: facadeStop,
            remoteSettings,
            refreshAll: vi.fn(),
          },
        },
        { provide: NotificationService, useValue: { showError: vi.fn() } },
        { provide: TranslateService, useValue: { instant: (k: string): string => k } },
        { provide: BackendTranslationService, useValue: {} },
        {
          provide: QuickRunService,
          useValue: {
            save,
            start,
            remove,
            stop,
            refresh,
            recoverPreview,
            quickRuns: quickRunList,
            refreshResyncTarget: vi.fn(),
          },
        },
        {
          provide: JobManagementService,
          useValue: {
            jobs,
            stopJob,
            getJobReport,
            startProfileBatch,
            getJobStats: vi.fn().mockResolvedValue(null),
          },
        },
        { provide: RemoteManagementService, useValue: { getAllRemoteConfigs, getLocalDrives } },
        { provide: RemoteDiskUsageService, useValue: { load: vi.fn() } },
        {
          provide: RemoteFileOperationsService,
          useValue: { getRemotePaths, getSize: vi.fn(), getDiskUsage, getStat },
        },
        { provide: RemotePresetsService, useValue: { resolvePresets: vi.fn(() => ({})) } },
        { provide: SystemInfoService, useValue: { getLocalDiskUsage, getLocalAddresses } },
        {
          provide: SystemHealthService,
          useValue: {
            mountPluginInstalled,
            mountPluginMissing: computed(() => mountPluginInstalled() === false),
            skipMountPluginCheck,
            showRepairSheet: vi.fn(),
          },
        },
        {
          provide: BackendService,
          useValue: { isLocalBackend, backends, activeBackend, loadBackends: vi.fn() },
        },
        {
          provide: AppSettingsService,
          useValue: {
            getSettingValue,
            saveSetting,
            getRemoteSettings,
            saveRemoteSettings,
          },
        },
        {
          provide: MountManagementService,
          useValue: {
            mountRemoteProfile,
            unmountRemote,
            getMountsForRemoteProfile: mountsOf,
            mountedRemotes,
          },
        },
        {
          provide: ServeManagementService,
          useValue: {
            startServeProfile,
            stopServe,
            getServesForRemoteProfile: servesOf,
            runningServes,
          },
        },
        {
          provide: PathService,
          useValue: {
            getParentPath: (p: string): string => p.slice(0, p.lastIndexOf('/')),
            splitLocalForStat: (p: string): { root: string; relative: string } => ({
              root: '/',
              relative: p.slice(1),
            }),
          },
        },
        {
          provide: PathInspectionService,
          useValue: { createRequiredDirectoriesForOperation: createDirs, resolveDefaultPath },
        },
        {
          provide: FileSystemService,
          useValue: { openInFiles, canSelectDriveLetter, selectFolder },
        },
        { provide: WindowsMountTargetService, useValue: { defaultDriveLetter } },
      ],
    });
    service = TestBed.inject(WizardService);
  });

  describe('loadEnvironment', () => {
    it('lists remotes with their types and finds the home folder', async () => {
      getSettingValue.mockResolvedValue(false);
      getLocalDiskUsage.mockResolvedValue({ free: 500, total: 1000, used: 500 });
      const env = await service.loadEnvironment();
      expect(env.remotes).toEqual([
        { name: 'drive', type: 'drive' },
        { name: 'box', type: '' },
      ]);
      expect(env.home).toBe('/home/me');
      // The drive list reports 0 for a folder that is not a mount point; rclone's answer wins.
      expect(env.homeFree).toBe(500);
      expect(getLocalDiskUsage).toHaveBeenCalledWith('/home/me');
      expect(env.canStartOnLogin).toBe(true);
      expect(env.startsOnLogin).toBe(false);
    });

    it('leaves the free space unknown when rclone cannot measure it', async () => {
      getSettingValue.mockResolvedValue(false);
      getLocalDiskUsage.mockRejectedValue(new Error('no du'));
      expect((await service.loadEnvironment()).homeFree).toBeUndefined();
    });

    it('treats a build without the setting as unable to start on login', async () => {
      getSettingValue.mockResolvedValue(undefined);
      expect((await service.loadEnvironment()).canStartOnLogin).toBe(false);
    });

    it('survives unknown drives', async () => {
      getLocalDrives.mockRejectedValue(new Error('no drives'));
      expect((await service.loadEnvironment()).home).toBeUndefined();
    });
  });

  describe('mount plugin', () => {
    it('is missing only once the check found it missing, not while it is unknown', () => {
      expect(service.mountPluginMissing()).toBe(false);
      mountPluginInstalled.set(null);
      expect(service.mountPluginMissing()).toBe(false);
      mountPluginInstalled.set(false);
      expect(service.mountPluginMissing()).toBe(true);
    });

    it('stops being missing when the plugin gets installed, without reloading the environment', () => {
      mountPluginInstalled.set(false);
      expect(service.mountPluginMissing()).toBe(true);
      mountPluginInstalled.set(true);
      expect(service.mountPluginMissing()).toBe(false);
    });

    it('is flagged as skipped when the check is turned off, and still missing', () => {
      mountPluginInstalled.set(false);
      skipMountPluginCheck.set(true);
      expect(service.mountPluginMissing()).toBe(true);
      expect(service.mountPluginCheckSkipped()).toBe(true);
    });
  });

  it('reads the free space like the file manager does, from rclone about', async () => {
    getDiskUsage.mockResolvedValue({ total: 100, used: 40, free: 60 });
    expect(await service.localFree('/home/me/Docs')).toBe(60);
    expect(getDiskUsage).toHaveBeenCalledWith('/', 'home/me/Docs', 'quickrun');
    expect(getLocalDiskUsage).not.toHaveBeenCalled();
  });

  it('falls back to core/du when about fails', async () => {
    getLocalDiskUsage.mockResolvedValue({ free: 7, total: 10, used: 3 });
    expect(await service.localFree('/home/me')).toBe(7);
  });

  it('ignores an answer without a number', async () => {
    getDiskUsage.mockResolvedValue({});
    getLocalDiskUsage.mockResolvedValue({});
    expect(await service.localFree('/home/me')).toBeUndefined();
  });

  it('walks up to the closest folder that exists to read the free space', async () => {
    getLocalDiskUsage.mockImplementation(async (dir: string) => {
      if (dir === '/home/me') return { free: 42, total: 100, used: 58 };
      throw new Error('missing');
    });
    expect(await service.localFree('/home/me/New/Folder')).toBe(42);
    getLocalDiskUsage.mockRejectedValue(new Error('missing'));
    expect(await service.localFree('/x')).toBeUndefined();
  });

  it('lists visible folders only, sorted, and an empty list on errors', async () => {
    getRemotePaths.mockResolvedValue({
      list: [
        { Name: 'b', IsDir: true },
        { Name: '.hidden', IsDir: true },
        { Name: 'file.txt', IsDir: false },
        { Name: 'a', IsDir: true },
      ],
    });
    expect(await service.localFolders('/home/me')).toEqual(['a', 'b']);
    expect(getRemotePaths).toHaveBeenCalledWith(
      '/',
      'home/me',
      { noModTime: true, noMimeType: true, dirsOnly: true },
      'quickrun'
    );
    getRemotePaths.mockRejectedValue(new Error('offline'));
    expect(await service.localFolders('/home/me')).toEqual([]);
  });

  it('verifies both replacement bisync paths and allows missing folders', async () => {
    getStat.mockResolvedValueOnce({ item: { IsDir: true } }).mockResolvedValueOnce({ item: null });
    await expect(service.verifyBisyncPaths('drive', '/local', '/cloud')).resolves.toBe(true);
    expect(getStat).toHaveBeenCalledTimes(2);
    expect(getStat).toHaveBeenLastCalledWith('drive:', 'cloud', expect.anything(), 'quickrun');

    getStat.mockResolvedValue({ item: { IsDir: false } });
    await expect(service.verifyBisyncPaths('drive', '/local', '/cloud')).resolves.toBe(false);
    getStat.mockRejectedValueOnce(new Error('cloud unavailable'));
    await expect(service.verifyBisyncPaths('drive', '/local', '/cloud')).rejects.toThrow(
      'cloud unavailable'
    );
  });

  it('checks whether a local folder already exists for initial bisync preview', async () => {
    getStat.mockReset();
    expect(await service.localFolderExists('   ')).toBe(false);
    expect(getStat).not.toHaveBeenCalled();

    getStat.mockResolvedValueOnce({ item: { IsDir: true } });
    expect(await service.localFolderExists('/home/me/Notes')).toBe(true);
    expect(getStat).toHaveBeenLastCalledWith('/', 'home/me/Notes', expect.anything(), 'quickrun');

    getStat.mockResolvedValueOnce({ item: null });
    expect(await service.localFolderExists('/home/me/NewFolder')).toBe(false);

    getStat.mockResolvedValueOnce({ item: { IsDir: false } });
    expect(await service.localFolderExists('/home/me/file.txt')).toBeNull();

    getStat.mockRejectedValueOnce(new Error('permission denied'));
    expect(await service.localFolderExists('/root/secret')).toBeNull();
  });

  describe('preview', () => {
    const previewJob = {
      backendName: 'Local',
      jobId: 7,
      executeId: 'exec-1',
      waitForCompletion: true,
    };
    const preview = expect.objectContaining({
      backendName: 'Local',
      executeId: expect.any(String),
    });
    it('runs a hidden dry run, lists its files and removes it', async () => {
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1' });
      jobs.set([job(JOB_STATUS.Completed, { transfers: 4, bytes: 1024, deletes: 2 })]);
      getJobReport.mockResolvedValue({ combined: ['+ new.txt', '- gone.txt', '= same.txt'] });
      const onStarted = vi.fn();

      const result = await service.preview(
        { ...input(), operationType: 'sync' },
        'Drive backup (test)',
        onStarted
      );

      expect(save).toHaveBeenCalledWith(
        expect.objectContaining({
          name: 'Drive backup (test)',
          config: {
            app: { showOnTray: false },
            rclone: expect.objectContaining({ dry_run: true, combined: true }),
          },
        }),
        'Local',
        true,
        preview
      );
      expect(onStarted).toHaveBeenCalledWith('exec-1');
      expect(getJobReport).toHaveBeenCalledWith(7);
      expect(result?.counts).toEqual({ transfers: 4, bytes: 1024, deletes: 2, errors: 0 });
      expect(result?.matched).toBe(1);
      expect(result?.groups.map(g => [g.kind, g.files.map(f => f.path)])).toEqual([
        ['delete', ['gone.txt']],
        ['add', ['new.txt']],
      ]);
      expect(remove).toHaveBeenCalledWith('tmp', 'Local', preview);
    });

    it('reports a temporary Quick Run that could not be removed', async () => {
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
      jobs.set([job(JOB_STATUS.Completed)]);
      remove.mockResolvedValue(false);

      await expect(service.preview(input(), 'p')).rejects.toThrow(
        'modals.bisyncResync.previewCleanupFailed'
      );
      expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', preview);
    });

    it('skips starting a preview cancelled before the temporary Quick Run is saved', async () => {
      let resolveSave!: (run: QuickRun) => void;
      save.mockReturnValue(new Promise<QuickRun>(resolve => (resolveSave = resolve)));
      const abort = new AbortController();
      const pending = service.preview(input(), 'p', undefined, { signal: abort.signal });
      abort.abort();
      resolveSave({ ...input(), id: 'tmp' });

      await expect(pending).resolves.toBeNull();
      expect(start).not.toHaveBeenCalled();
      expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', preview);
    });

    it('stops and removes a preview cancelled while waiting for the job to appear', async () => {
      const abort = new AbortController();
      const onStarted = vi.fn();
      let finishStop!: (stopped: boolean) => void;
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
      stop.mockReturnValue(new Promise(resolve => (finishStop = resolve)));
      const pending = service.preview(input(), 'p', onStarted, { signal: abort.signal });

      await vi.waitFor(() => expect(onStarted).toHaveBeenCalledExactlyOnceWith('exec-1'));
      TestBed.tick();
      expect(jobs()).toEqual([]);
      abort.abort();

      expect(stop).toHaveBeenCalledExactlyOnceWith('tmp', previewJob);
      expect(remove).not.toHaveBeenCalled();
      finishStop(true);
      await expect(pending).resolves.toBeNull();
      expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', preview);
    });

    it('cleans up when a delayed start is confirmed rejected after cancellation', async () => {
      const abort = new AbortController();
      let finishStart!: (execution: null) => void;
      save.mockResolvedValue({ id: 'tmp' });
      start.mockReturnValue(new Promise(resolve => (finishStart = resolve)));
      const pending = service.preview(input(), 'p', undefined, { signal: abort.signal });

      await vi.waitFor(() =>
        expect(start).toHaveBeenCalledExactlyOnceWith('tmp', undefined, preview)
      );
      abort.abort();
      finishStart(null);

      await expect(pending).resolves.toBeNull();
      expect(stop).not.toHaveBeenCalled();
      expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', preview);
    });

    it('keeps an unknown preview until its backend confirms recovery with an empty job cache', async () => {
      let rejectStart!: (error: Error) => void;
      save.mockResolvedValue({ id: 'tmp' });
      start.mockReturnValue(new Promise((_, reject) => (rejectStart = reject)));
      recoverPreview.mockResolvedValueOnce(false);
      const pending = service.preview(input(), 'p').catch(error => error);
      await vi.waitFor(() =>
        expect(start).toHaveBeenCalledExactlyOnceWith('tmp', undefined, preview)
      );
      rejectStart(new Error('connection lost'));

      const error = await pending;
      expect(error).toBeInstanceOf(WizardPreviewError);
      expect(error).toMatchObject({
        message: 'modals.bisyncResync.previewCancelFailed',
        awaitingStop: true,
      });
      expect(remove).not.toHaveBeenCalled();
      await expect(error.recover()).rejects.toMatchObject({ awaitingStop: true });
      expect(remove).not.toHaveBeenCalled();
      await expect(error.recover()).resolves.toBeUndefined();
      expect(recoverPreview.mock.calls).toEqual([
        ['tmp', start.mock.calls[0][2]],
        ['tmp', start.mock.calls[0][2]],
      ]);
      expect(stop).not.toHaveBeenCalled();
      expect(remove).not.toHaveBeenCalled();
    });

    it.each([true, false])(
      'stops a late start and awaits its execution (stop succeeded: %s)',
      async ok => {
        let resolveStart!: (execution: { executeId: string; jobId: number }) => void;
        const abort = new AbortController();
        const onStarted = vi.fn();
        let finishStop!: (stopped: boolean) => void;
        const request = {
          backendName: 'Local',
          backendRevision: 'revision',
          path1: '/a',
          path2: 'drive:a',
          dryRun: false,
          mode: 'path2',
        } as const;
        const bisync: QuickRunInput = {
          ...input(),
          operationType: 'bisync',
          config: { app: {}, rclone: { path1: '/a', path2: 'drive:a' } },
        };
        save.mockResolvedValue({ ...bisync, id: 'tmp' });
        start.mockReturnValue(new Promise(resolve => (resolveStart = resolve)));
        stop
          .mockReturnValueOnce(new Promise(resolve => (finishStop = resolve)))
          .mockResolvedValue(true);
        const pending = service.preview(bisync, 'p', onStarted, {
          signal: abort.signal,
          resync: request,
        });
        const finished = ok
          ? expect(pending).resolves.toBeNull()
          : expect(pending).rejects.toThrow('modals.bisyncResync.previewCancelFailed');

        await vi.waitFor(() =>
          expect(start).toHaveBeenCalledExactlyOnceWith(
            'tmp',
            { ...request, dryRun: true },
            preview
          )
        );
        expect(save).toHaveBeenCalledWith(
          expect.anything(),
          'Local',
          true,
          preview,
          request.backendRevision
        );
        abort.abort();
        resolveStart({ executeId: 'exec-1', jobId: 7 });

        await vi.waitFor(() => expect(stop).toHaveBeenCalledExactlyOnceWith('tmp', previewJob));
        expect(remove).not.toHaveBeenCalled();
        expect(onStarted).not.toHaveBeenCalled();
        expect(save.mock.calls[0][0].config.rclone).toEqual({
          path1: '/a',
          path2: 'drive:a',
          dry_run: true,
        });
        jobs.set([job(JOB_STATUS.Failed, { lastError: 'context canceled' })]);
        finishStop(ok);
        await finished;
        if (!ok) {
          expect(remove).not.toHaveBeenCalled();
          const error = await pending.catch(error => error);
          await error.recover();
          expect(recoverPreview).toHaveBeenCalledExactlyOnceWith('tmp', start.mock.calls[0][2]);
          expect(remove).not.toHaveBeenCalled();
        } else {
          expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', preview);
        }
      }
    );

    it('removes the preview on its original backend even after the selection changes', async () => {
      const abort = new AbortController();
      let finishSave!: (run: QuickRun) => void;
      save.mockReturnValue(new Promise(resolve => (finishSave = resolve)));
      const pending = service.preview(input(), 'p', undefined, { signal: abort.signal });
      activeBackend.set('NAS');
      abort.abort();
      finishSave({ ...input(), id: 'tmp' });

      await expect(pending).resolves.toBeNull();
      expect(start).not.toHaveBeenCalled();
      expect(remove).toHaveBeenCalledExactlyOnceWith('tmp', 'Local', save.mock.calls[0][3]);
    });

    it('reads no report for an operation that keeps none and survives a missing one', async () => {
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1' });
      jobs.set([job(JOB_STATUS.Completed, { transfers: 2 })]);

      const check = await service.preview({ ...input(), operationType: 'check' }, 'p');
      expect(getJobReport).not.toHaveBeenCalled();
      expect(check?.fileLevel).toBe(false);

      getJobReport.mockRejectedValue(new Error('gone'));
      const copy = await service.preview(input(), 'p', undefined, {
        resync: {
          backendName: 'Local',
          backendRevision: 'revision',
          path1: '/a',
          path2: 'drive:a',
          dryRun: true,
        },
      });
      expect(copy?.counts.transfers).toBe(2);
      expect(start.mock.calls).toEqual([
        ['tmp', undefined, preview],
        ['tmp', undefined, preview],
      ]);
    });

    it('waits for the job to stop running', async () => {
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1' });
      jobs.set([job(JOB_STATUS.Running)]);
      const pending = service.preview(input(), 'p');
      await Promise.resolve();
      TestBed.tick();
      jobs.set([job(JOB_STATUS.Completed, { transfers: 1 })]);
      TestBed.tick();
      expect((await pending)?.counts.transfers).toBe(1);
    });

    it('removes the dry run when it fails', async () => {
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
      jobs.set([job(JOB_STATUS.Failed, { lastError: 'denied' })]);
      stop.mockResolvedValue(true);
      await expect(service.preview(input(), 'p')).rejects.toThrow('denied');
      expect(stop).toHaveBeenCalledExactlyOnceWith('tmp', previewJob);
      expect(remove).toHaveBeenCalledWith('tmp', 'Local', preview);
    });

    it.each([
      'never appears',
      'leaves the list',
      'stops updating',
      'loses backend monitoring',
    ] as const)(
      'recovers a preview whose job %s by confirming that the exact job stopped',
      async loss => {
        vi.useFakeTimers();
        try {
          save.mockResolvedValue({ id: 'tmp' });
          start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
          stop.mockResolvedValueOnce(false);
          recoverPreview.mockResolvedValueOnce(false);
          if (loss !== 'never appears') jobs.set([job(JOB_STATUS.Running)]);

          const pending = service.preview(input(), 'p').catch(error => error);
          await vi.advanceTimersByTimeAsync(1);
          TestBed.tick();
          if (loss === 'leaves the list' || loss === 'loses backend monitoring') {
            jobs.set(
              loss === 'leaves the list'
                ? []
                : [
                    {
                      ...job(JOB_STATUS.Failed),
                      error: JSON.stringify({
                        key: 'backendErrors.job.monitoringFailed',
                        params: { error: 'connection lost' },
                      }),
                    },
                  ]
            );
            TestBed.tick();
            await vi.advanceTimersByTimeAsync(1);
            expect(stop).toHaveBeenCalledExactlyOnceWith('tmp', previewJob);
          }
          await vi.advanceTimersByTimeAsync(31_000);

          const error = await pending;
          expect(error).toMatchObject({
            message: 'modals.bisyncResync.previewCancelFailed',
            awaitingStop: true,
          });
          expect(stop).toHaveBeenCalledExactlyOnceWith('tmp', previewJob);
          expect(remove).not.toHaveBeenCalled();
          await expect(error.recover()).rejects.toMatchObject({ awaitingStop: true });
          expect(remove).not.toHaveBeenCalled();
          await error.recover();
          expect(recoverPreview.mock.calls).toEqual([
            ['tmp', start.mock.calls[0][2]],
            ['tmp', start.mock.calls[0][2]],
          ]);
          expect(remove).not.toHaveBeenCalled();
        } finally {
          vi.useRealTimers();
        }
      }
    );

    it('cleans up after a confirmed start rejection and skips start when saving fails', async () => {
      save.mockResolvedValue(null);
      expect(await service.preview(input(), 'p')).toBeNull();
      expect(start).not.toHaveBeenCalled();
      expect(remove).not.toHaveBeenCalled();
      save.mockResolvedValue({ id: 'tmp' });
      start.mockResolvedValue(null);
      expect(await service.preview(input(), 'p')).toBeNull();
      expect(remove).toHaveBeenCalledWith('tmp', 'Local', preview);
    });

    it('cleans up an unconfirmed preview creation by executeId without starting and retries cleanup safely', async () => {
      save.mockRejectedValueOnce(new Error('response lost'));
      remove.mockResolvedValueOnce(true);

      expect(await service.preview(input(), 'p')).toBeNull();
      expect(start).not.toHaveBeenCalled();
      expect(remove).toHaveBeenCalledExactlyOnceWith('', 'Local', preview);

      save.mockRejectedValueOnce(new Error('response lost'));
      remove.mockResolvedValueOnce(false).mockResolvedValueOnce(true);

      let error: unknown;
      try {
        await service.preview(input(), 'p');
      } catch (caught) {
        error = caught;
      }
      expect(start).not.toHaveBeenCalled();
      expect(error).toBeInstanceOf(WizardPreviewError);
      if (!(error instanceof WizardPreviewError) || !error.recover) {
        throw new Error('expected retryable cleanup error');
      }
      expect(error.message).toBe('modals.bisyncResync.previewCleanupFailed');
      await error.recover();
      expect(remove.mock.calls.slice(1)).toEqual([
        ['', 'Local', save.mock.calls[1][3]],
        ['', 'Local', save.mock.calls[1][3]],
      ]);
    });
  });

  describe('apply', () => {
    const saved = (rclone: Record<string, unknown>): QuickRun =>
      ({ ...input(rclone), id: 'qr-1' }) as QuickRun;

    it('saves and starts a one-way operation without waiting', async () => {
      const plan = resolvePlan('backup', { deleted: 'keep' });
      if (!plan) throw new Error('no plan');
      save.mockResolvedValue(saved({}));
      start.mockResolvedValue({ executeId: 'exec-1' });

      const result = await service.apply(input(), plan);

      expect(createDirs).toHaveBeenCalledWith('copy', expect.any(Object), 'Local');
      expect(result?.quickRun?.id).toBe('qr-1');
      expect(result).toMatchObject({ destination: 'quick_run', name: 'Drive backup' });
      expect(save).toHaveBeenCalledTimes(1);
      expect(saveSetting).not.toHaveBeenCalled();
    });

    const resync = {
      backendName: 'Local',
      backendRevision: 'revision',
      path1: '/a',
      path2: 'drive:a',
      dryRun: false,
      mode: 'newer',
    } as const;
    const bisync: QuickRunInput = {
      ...input(),
      operationType: 'bisync',
      config: { app: {}, rclone: { path1: '/a', path2: 'drive:a' } },
    };

    it('forwards the profile preview snapshot through the save and first Resync requests', async () => {
      const plan = resolvePlan('devices', {});
      if (!plan) throw new Error('no plan');
      save.mockResolvedValueOnce({ ...bisync, id: 'temp-preview' });
      start.mockResolvedValueOnce({ executeId: 'exec-1', jobId: 7, profileSnapshotId: 'snapshot' });
      jobs.set([job(JOB_STATUS.Completed)]);
      const preview = await service.preview(bisync, 'Preview', undefined, {
        destination: 'profile',
        resync,
      });
      expect(start).toHaveBeenCalledExactlyOnceWith(
        'temp-preview',
        { ...resync, dryRun: true },
        expect.objectContaining({ profile: true })
      );
      expect(preview?.profileSnapshotId).toBe('snapshot');
      startProfileBatch.mockImplementationOnce(async (_op, { executeId }) => {
        jobs.set([{ ...job(JOB_STATUS.Completed), execute_id: executeId }]);
        return 7;
      });
      const result = await service.apply(bisync, plan, {
        destination: 'profile',
        resync,
        profileSnapshotId: preview?.profileSnapshotId,
      });
      expect(saveRemoteSettings).toHaveBeenCalledExactlyOnceWith(
        'drive',
        { bisyncConfigs: { [bisync.name]: bisync.config } },
        'Local',
        true,
        'revision',
        expect.objectContaining({ profileSnapshotId: 'snapshot' })
      );
      expect(startProfileBatch).toHaveBeenCalledExactlyOnceWith(
        'Bisync',
        expect.objectContaining({ resync, profileSnapshotId: 'snapshot' })
      );
      expect(result?.firstRunDone).toBe(true);
    });

    it.each([JOB_STATUS.Completed, JOB_STATUS.Failed, JOB_STATUS.Stopped])(
      'saves once and sends resync only to start, with job status %s',
      async status => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const quickRun = { ...bisync, id: 'qr-1' };
        save.mockResolvedValue(quickRun);
        start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
        jobs.set([job(status)]);

        const result = await service.apply(bisync, plan, { resync });

        expect(save).toHaveBeenCalledExactlyOnceWith(
          bisync,
          'Local',
          true,
          undefined,
          resync.backendRevision,
          expect.stringMatching(/^wizard-save-/)
        );
        expect(start).toHaveBeenCalledExactlyOnceWith(
          'qr-1',
          resync,
          undefined,
          expect.any(String)
        );
        expect(result).toMatchObject({ quickRun, firstRunDone: status === JOB_STATUS.Completed });
      }
    );

    it.each(['profile', 'quick_run'] as const)(
      'recovers a committed %s after the save response is lost',
      async destination => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const saveAttempt = { id: 'wizard-save-attempt' };
        const options = { destination, resync, saveAttempt };
        const scheduled = {
          ...bisync,
          config: {
            ...bisync.config,
            app: { watchEnabled: true, cronEnabled: true, cronExpression: '0 * * * *' },
          },
        };
        const lostResponse = new Error('Lost save response', {
          cause: new HttpErrorResponse({ status: 504 }),
        });
        const records = new Map<string, QuickRun>();
        const profiles: Record<string, unknown> = {};
        save.mockImplementation(async (input, _backend, _report, _preview, _revision, id) => {
          const existing = records.get(id);
          if (existing) return existing;
          records.set(id, { ...input, id });
          throw lostResponse;
        });
        getRemoteSettings.mockImplementation(async () => ({ drive: { bisyncConfigs: profiles } }));
        saveRemoteSettings.mockImplementation(
          async (_remote, settings, _backend, _report, _revision, create) => {
            if (profiles[create.name])
              return { profileName: create.name, automationError: null, recovered: true };
            profiles[create.name] = settings.bisyncConfigs[create.name];
            throw lostResponse;
          }
        );

        await expect(service.apply(scheduled, plan, options)).rejects.toBe(lostResponse);
        expect(start).not.toHaveBeenCalled();
        expect(startProfileBatch).not.toHaveBeenCalled();

        const result = await service.apply(scheduled, plan, options);
        expect(result).toMatchObject({ destination, name: bisync.name, firstRunDone: false });
        expect(
          destination === 'profile'
            ? Object.values(profiles)
            : [...records.values()].map(qr => qr.config)
        ).toEqual([scheduled.config]);
        expect(start).not.toHaveBeenCalled();
        expect(startProfileBatch).not.toHaveBeenCalled();
      }
    );

    it.each([false, true])(
      'recovers the actual profile after a lost response and a concurrent edit (renamed=%s)',
      async renamed => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const saveAttempt: WizardSaveAttempt = { id: 'wizard-save-edited' };
        const options = { destination: 'profile' as const, resync, saveAttempt };
        const lost = new Error('Lost save response', {
          cause: new HttpErrorResponse({ status: 504 }),
        });
        const profileName = renamed ? 'Updated backup' : bisync.name;
        saveRemoteSettings.mockRejectedValueOnce(lost).mockResolvedValueOnce({
          profileName,
          automationError: null,
          recovered: true,
        });

        await expect(service.apply(bisync, plan, options)).rejects.toBe(lost);
        const edited = {
          app: { wizardSaveId: saveAttempt.id, autoStart: true },
          rclone: { path1: '/edited', path2: 'drive:a' },
        };
        getRemoteSettings.mockResolvedValue({
          drive: { bisyncConfigs: { [profileName]: edited } },
        });
        const result = await service.apply(bisync, plan, options);

        expect(result).toMatchObject({
          destination: 'profile',
          name: profileName,
          firstRunDone: false,
          execution: null,
        });
        expect(saveRemoteSettings).toHaveBeenCalledTimes(2);
        expect(saveRemoteSettings.mock.calls[1][5]).toEqual({
          name: bisync.name,
          saveId: saveAttempt.id,
        });
        expect(startProfileBatch).not.toHaveBeenCalled();
      }
    );

    it('releases a lost profile save attempt only when the backend confirms the profile is absent', async () => {
      const plan = resolvePlan('devices', {});
      if (!plan) throw new Error('no plan');
      const saveAttempt: WizardSaveAttempt = { id: 'wizard-save-attempt' };
      const options = {
        destination: 'profile' as const,
        resync,
        saveAttempt,
        profileSnapshotId: 'stale',
      };
      const key = 'backendErrors.operations.bisyncTargetChanged';
      const unconfirmed = new Error('Lost save response', {
        cause: new HttpErrorResponse({ status: 504 }),
      });
      const rejection = JSON.stringify({ key, params: { wizardProfileMissing: 'true' } });
      saveRemoteSettings
        .mockRejectedValueOnce(unconfirmed)
        .mockRejectedValueOnce(
          new Error(key, {
            cause: new HttpErrorResponse({ status: 500, error: { success: false, error: key } }),
          })
        )
        .mockRejectedValueOnce(
          new Error(rejection, {
            cause: new HttpErrorResponse({
              status: 500,
              error: { success: false, error: rejection },
            }),
          })
        );
      await expect(service.apply(bisync, plan, options)).rejects.toBe(unconfirmed);
      expect(saveAttempt.unconfirmed).toBe(true);
      await expect(service.apply(bisync, plan, options)).rejects.toThrow(key);
      expect(saveAttempt.unconfirmed).toBe(true);
      expect(saveAttempt.profile?.name).toBe(bisync.name);
      await expect(service.apply(bisync, plan, options)).rejects.toThrow(key);
      expect(saveAttempt.unconfirmed).toBe(false);
      expect(saveAttempt.profile).toBeUndefined();
      expect(startProfileBatch).not.toHaveBeenCalled();
      expect(saveRemoteSettings).toHaveBeenLastCalledWith(
        'drive',
        expect.anything(),
        'Local',
        true,
        'revision',
        { name: bisync.name, saveId: saveAttempt.id, profileSnapshotId: 'stale' }
      );

      startProfileBatch.mockImplementationOnce(async (_op, { executeId }) => {
        jobs.set([{ ...job(JOB_STATUS.Completed), execute_id: executeId }]);
        return 7;
      });
      const result = await service.apply(bisync, plan, {
        destination: 'profile',
        resync,
        profileSnapshotId: 'fresh',
      });
      expect(result).toMatchObject({
        destination: 'profile',
        name: bisync.name,
        firstRunDone: true,
      });
      expect(saveRemoteSettings).toHaveBeenLastCalledWith(
        'drive',
        { bisyncConfigs: { [bisync.name]: bisync.config } },
        'Local',
        true,
        'revision',
        {
          name: bisync.name,
          saveId: expect.stringMatching(/^wizard-save-/),
          profileSnapshotId: 'fresh',
        }
      );
      expect(startProfileBatch).toHaveBeenCalledOnce();
    });

    it('uses the confirmed backend even if directory preparation switches backends', async () => {
      const plan = resolvePlan('devices', {});
      if (!plan) throw new Error('no plan');
      createDirs.mockImplementationOnce(async () => activeBackend.set('NAS'));
      save.mockResolvedValue(null);

      await expect(service.apply(bisync, plan, { resync })).resolves.toBeNull();
      expect(activeBackend()).toBe('NAS');
      expect(createDirs).toHaveBeenCalledExactlyOnceWith(
        'bisync',
        bisync.config.rclone,
        'Local',
        resync.backendRevision
      );
      expect(save).toHaveBeenCalledExactlyOnceWith(
        bisync,
        'Local',
        true,
        undefined,
        resync.backendRevision,
        expect.stringMatching(/^wizard-save-/)
      );
      expect(start).not.toHaveBeenCalled();
    });

    it.each(['quick_run', 'profile'] as const)(
      'leaves the %s unsaved when folder preparation rejects the confirmed revision',
      async destination => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const changed = new Error('backendErrors.operations.bisyncTargetChanged');
        createDirs.mockRejectedValueOnce(changed);

        await expect(service.apply(bisync, plan, { destination, resync })).rejects.toBe(changed);
        expect(activeBackend()).toBe('Local');
        expect(createDirs).toHaveBeenCalledExactlyOnceWith(
          'bisync',
          bisync.config.rclone,
          'Local',
          resync.backendRevision
        );
        expect(save).not.toHaveBeenCalled();
        expect(saveRemoteSettings).not.toHaveBeenCalled();
        expect(start).not.toHaveBeenCalled();
        expect(startProfileBatch).not.toHaveBeenCalled();
      }
    );

    it.each(['quick_run', 'profile'] as const)(
      'keeps the saved %s when refreshing automations fails after the write',
      async destination => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const quickRun = { ...bisync, id: 'qr-1' };
        const automationError = 'backendErrors.automation.executionFailed';
        save.mockResolvedValue({ ...quickRun, automationError });
        saveRemoteSettings.mockResolvedValue({
          profileName: bisync.name,
          automationError,
          recovered: false,
        });

        const result = await service.apply(bisync, plan, { destination, resync });

        expect(result).toEqual({
          backendName: 'Local',
          backendRevision: resync.backendRevision,
          destination,
          name: bisync.name,
          ...(destination === 'quick_run' ? { quickRun } : {}),
          execution: null,
          firstRunDone: false,
        });
        expect(save).toHaveBeenCalledTimes(destination === 'quick_run' ? 1 : 0);
        expect(saveRemoteSettings).toHaveBeenCalledTimes(destination === 'profile' ? 1 : 0);
        expect(start).not.toHaveBeenCalled();
        expect(startProfileBatch).not.toHaveBeenCalled();
      }
    );

    it('keeps the saved Quick Run when the first start fails', async () => {
      const plan = resolvePlan('devices', {});
      if (!plan) throw new Error('no plan');
      save.mockResolvedValue({ ...bisync, id: 'qr-1' });
      start.mockResolvedValue(null);

      const result = await service.apply(bisync, plan, { resync });

      expect(result).toMatchObject({ quickRun: { id: 'qr-1' }, firstRunDone: false });
      expect(save).toHaveBeenCalledTimes(1);
    });

    it.each(['profile', 'quick_run'] as const)(
      'keeps the saved %s until the backend confirms that an unacknowledged Resync stopped',
      async destination => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        save.mockResolvedValue({ ...bisync, id: 'qr-1' });
        const lost = new Error('response lost');
        start.mockRejectedValue(lost);
        startProfileBatch.mockRejectedValue(lost);
        const result = await service.apply(bisync, plan, { destination, resync });
        const executeId =
          destination === 'profile'
            ? startProfileBatch.mock.calls[0][1].executeId
            : start.mock.calls[0][3];
        expect(executeId).toEqual(expect.any(String));
        expect(result).toMatchObject({
          execution: { executeId, startUnconfirmed: true },
          firstRunDone: false,
        });
        if (!result) throw new Error('no saved setup');
        expect(jobs()).toEqual([]);

        invoke.mockRejectedValueOnce(new Error('stop failed'));
        await expect(service.undo(result, 'drive', 'bisync')).rejects.toThrow('stop failed');
        expect(stop).not.toHaveBeenCalled();
        expect(remove).not.toHaveBeenCalled();
        expect(saveRemoteSettings).toHaveBeenCalledTimes(destination === 'profile' ? 1 : 0);

        invoke.mockResolvedValueOnce(undefined);
        await service.undo(result, 'drive', 'bisync');
        expect(invoke).toHaveBeenLastCalledWith('stop_resync_execution', {
          backendName: 'Local',
          backendRevision: resync.backendRevision,
          executeId,
          remoteName: 'drive',
          starter:
            destination === 'profile'
              ? { kind: 'profile', name: result.name }
              : { kind: 'quick_run', id: 'qr-1', name: result.name },
          startConfirmed: false,
        });
        if (destination === 'profile') {
          expect(saveRemoteSettings).toHaveBeenLastCalledWith(
            'drive',
            { bisyncConfigs: {} },
            'Local',
            false,
            resync.backendRevision
          );
        } else {
          expect(stop).toHaveBeenCalledExactlyOnceWith('qr-1', {
            backendName: 'Local',
            backendRevision: resync.backendRevision,
            throwOnError: true,
          });
          expect(remove).toHaveBeenCalledExactlyOnceWith(
            'qr-1',
            'Local',
            undefined,
            resync.backendRevision
          );
        }
      }
    );

    it('keeps the saved Quick Run when the first execution cannot be observed', async () => {
      vi.useFakeTimers();
      try {
        save.mockResolvedValue({ ...bisync, id: 'qr-1' });
        start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });

        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const pending = service.apply(bisync, plan, { resync });
        await vi.advanceTimersByTimeAsync(31_000);

        expect(await pending).toMatchObject({ quickRun: { id: 'qr-1' }, firstRunDone: false });
        expect(save).toHaveBeenCalledTimes(1);
        expect(start).toHaveBeenCalledExactlyOnceWith(
          'qr-1',
          resync,
          undefined,
          expect.any(String)
        );
        expect(stop).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });

    it.each(['quick_run', 'profile'] as const)(
      'keeps the saved %s when the first Resync stops sending updates',
      async destination => {
        vi.useFakeTimers();
        try {
          const plan = resolvePlan('devices', {});
          if (!plan) throw new Error('no plan');
          save.mockResolvedValue({ ...bisync, id: 'qr-1' });
          start.mockResolvedValue({ executeId: 'exec-1', jobId: 7 });
          const running = job(JOB_STATUS.Running);
          startProfileBatch.mockImplementationOnce(async (_operation, { executeId }) => {
            jobs.set([
              {
                ...running,
                execute_id: executeId,
                starter: { kind: 'profile', name: bisync.name },
              },
            ]);
            return 7;
          });
          if (destination === 'quick_run') jobs.set([running]);
          const onStarted = vi.fn();

          const pending = service.apply(bisync, plan, { destination, resync, onStarted });
          await vi.advanceTimersByTimeAsync(1);
          TestBed.tick();
          await vi.advanceTimersByTimeAsync(31_000);

          const executeId =
            destination === 'profile' ? startProfileBatch.mock.calls[0][1].executeId : 'exec-1';
          expect(onStarted).toHaveBeenCalledExactlyOnceWith(executeId);
          expect(await pending).toMatchObject({
            destination,
            name: bisync.name,
            execution: { executeId },
            firstRunDone: false,
          });
          expect(save).toHaveBeenCalledTimes(destination === 'quick_run' ? 1 : 0);
          expect(start).toHaveBeenCalledTimes(destination === 'quick_run' ? 1 : 0);
          expect(saveRemoteSettings).toHaveBeenCalledTimes(destination === 'profile' ? 1 : 0);
          expect(startProfileBatch).toHaveBeenCalledTimes(destination === 'profile' ? 1 : 0);
          expect(stop).not.toHaveBeenCalled();
          expect(stopJob).not.toHaveBeenCalled();
        } finally {
          vi.useRealTimers();
        }
      }
    );

    it.each(['quick_run', 'profile'] as const)(
      'keeps Copy on Review when refreshing automations for %s fails',
      async destination => {
        const plan = resolvePlan('backup', { deleted: 'keep' });
        if (!plan) throw new Error('no plan');
        const error = new Error('backendErrors.automation.executionFailed');
        if (destination === 'quick_run') {
          save.mockResolvedValue(null);
          await expect(service.apply(input(), plan, { destination })).resolves.toBeNull();
          expect(save).toHaveBeenCalledExactlyOnceWith(input(), 'Local');
        } else {
          saveRemoteSettings.mockRejectedValue(error);
          await expect(service.apply(input(), plan, { destination })).rejects.toBe(error);
          expect(saveRemoteSettings).toHaveBeenCalledExactlyOnceWith(
            'drive',
            expect.any(Object),
            'Local'
          );
        }
        expect(start).not.toHaveBeenCalled();
        expect(startProfileBatch).not.toHaveBeenCalled();
      }
    );

    it('turns on start with the system when asked', async () => {
      const plan = resolvePlan('access', {});
      if (!plan) throw new Error('no plan');
      save.mockResolvedValue(saved({}));
      start.mockResolvedValue({ executeId: 'exec-1', mountPoint: '/home/me/drive' });

      await service.apply(input(), plan, {
        startOnLogin: true,
        resync: {
          backendName: 'Local',
          backendRevision: 'revision',
          path1: '/a',
          path2: 'drive:a',
          dryRun: false,
        },
      });

      expect(start).toHaveBeenCalledExactlyOnceWith('qr-1');
      expect(saveSetting).toHaveBeenCalledWith('general', 'start_on_startup', true);
    });

    it('returns null when the Quick Run cannot be saved', async () => {
      const plan = resolvePlan('download', {});
      if (!plan) throw new Error('no plan');
      save.mockResolvedValue(null);
      expect(await service.apply(input(), plan)).toBeNull();
      expect(start).not.toHaveBeenCalled();
    });
    describe('as a profile of the remote', () => {
      const profileJob = (status: JobInfo['status'], name = 'Drive backup'): JobInfo =>
        ({ ...job(status), starter: { kind: 'profile', name } }) as JobInfo;

      it('saves a profile next to the existing ones and starts it', async () => {
        const plan = resolvePlan('backup', { deleted: 'keep' });
        if (!plan) throw new Error('no plan');
        getRemoteSettings.mockResolvedValue({
          drive: { copyConfigs: { Default: { rclone: { srcFs: '/x' } } } },
        });
        jobs.set([profileJob(JOB_STATUS.Running)]);
        const started = vi.fn();

        const result = await service.apply(input(), plan, {
          destination: 'profile',
          onStarted: started,
        });

        expect(save).not.toHaveBeenCalled();
        expect(saveRemoteSettings).toHaveBeenCalledWith(
          'drive',
          {
            copyConfigs: {
              Default: { rclone: { srcFs: '/x' } },
              'Drive backup': {
                app: { watchEnabled: true },
                rclone: { srcFs: '/a', dstFs: 'drive:a' },
              },
            },
          },
          'Local'
        );
        expect(startProfileBatch).toHaveBeenCalledWith('Copy', {
          remoteName: 'drive',
          profileName: 'Drive backup',
          source: 'dashboard',
          backendName: 'Local',
        });
        expect(started).toHaveBeenCalledWith('exec-1');
        expect(result).toEqual({
          backendName: 'Local',
          destination: 'profile',
          name: 'Drive backup',
          execution: { executeId: 'exec-1' },
        });
      });

      it('never replaces a profile that has the name', async () => {
        const plan = resolvePlan('backup', { deleted: 'keep' });
        if (!plan) throw new Error('no plan');
        getRemoteSettings.mockResolvedValue({
          drive: { copyConfigs: { 'Drive backup': { rclone: {} } } },
        });
        jobs.set([profileJob(JOB_STATUS.Running, 'Drive backup-2')]);

        const result = await service.apply(input(), plan, { destination: 'profile' });

        expect(result?.name).toBe('Drive backup-2');
        const saved = saveRemoteSettings.mock.calls[0][1].copyConfigs;
        expect(Object.keys(saved)).toEqual(['Drive backup', 'Drive backup-2']);
      });

      it('mounts the profile and keeps the VFS options in a VFS profile', async () => {
        const plan = resolvePlan('access', {});
        if (!plan) throw new Error('no plan');
        const mount: QuickRunInput = {
          name: 'Drive mount',
          operationType: 'mount',
          remoteName: 'drive',
          config: {
            app: { showOnTray: true },
            rclone: { fs: 'drive:', mountPoint: '/m', vfs: { vfs_cache_mode: 'full' } },
          },
        };

        const result = await service.apply(mount, plan, { destination: 'profile' });

        expect(saveRemoteSettings).toHaveBeenCalledWith(
          'drive',
          {
            vfsConfigs: { 'Drive mount': { vfs_cache_mode: 'full' } },
            mountConfigs: {
              'Drive mount': {
                app: { vfsProfile: 'Drive mount' },
                rclone: { fs: 'drive:', mountPoint: '/m' },
              },
            },
          },
          'Local'
        );
        expect(mountRemoteProfile).toHaveBeenCalledWith(
          'drive',
          'Drive mount',
          'dashboard',
          undefined,
          'Local'
        );
        expect(result).toMatchObject({ destination: 'profile', execution: {} });
      });

      it('reports the address a served profile listens on', async () => {
        const plan = resolvePlan('share', { device: 'folder' });
        if (!plan) throw new Error('no plan');
        startServeProfile.mockResolvedValue({ id: 'webdav-1', addr: '[::]:8082' });
        const serve: QuickRunInput = {
          name: 'Drive sharing',
          operationType: 'serve',
          remoteName: 'drive',
          config: { app: {}, rclone: { fs: 'drive:', type: 'webdav', addr: ':8082' } },
        };

        const result = await service.apply(serve, plan, { destination: 'profile' });

        expect(startServeProfile).toHaveBeenCalledWith('drive', 'Drive sharing', 'Local');
        expect(result?.execution).toEqual({ serveAddr: '[::]:8082' });
      });

      it('observes only the job started by first-time setup and saves a plain profile', async () => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        startProfileBatch.mockImplementationOnce(async (_operation, { executeId }) => {
          const current = { ...profileJob(JOB_STATUS.Completed), execute_id: executeId };
          jobs.set([{ ...current, jobid: 12, status: JOB_STATUS.Failed }, current]);
          return 7;
        });
        const onStarted = vi.fn();

        const result = await service.apply(bisync, plan, {
          destination: 'profile',
          resync,
          onStarted,
        });

        expect(result?.firstRunDone).toBe(true);
        const { executeId } = startProfileBatch.mock.calls[0][1];
        expect(onStarted).toHaveBeenCalledExactlyOnceWith(executeId);
        expect(saveRemoteSettings).toHaveBeenCalledExactlyOnceWith(
          'drive',
          {
            bisyncConfigs: { 'Drive backup': bisync.config },
          },
          'Local',
          true,
          resync.backendRevision,
          { name: 'Drive backup', saveId: expect.stringMatching(/^wizard-save-/) }
        );
        expect(startProfileBatch).toHaveBeenCalledExactlyOnceWith('Bisync', {
          remoteName: 'drive',
          profileName: 'Drive backup',
          source: 'dashboard',
          backendName: 'Local',
          resync,
          executeId,
        });
      });

      it('rejects Undo after the backend switches before the first profile start replies', async () => {
        vi.useFakeTimers();
        try {
          const plan = resolvePlan('devices', {});
          if (!plan) throw new Error('no plan');
          let finishStart!: (jobId: number) => void;
          startProfileBatch.mockReturnValue(new Promise(resolve => (finishStart = resolve)));

          const pending = service.apply(bisync, plan, { destination: 'profile', resync });
          await vi.advanceTimersByTimeAsync(1);
          expect(saveRemoteSettings).toHaveBeenCalledExactlyOnceWith(
            'drive',
            { bisyncConfigs: { 'Drive backup': bisync.config } },
            'Local',
            true,
            resync.backendRevision,
            { name: 'Drive backup', saveId: expect.stringMatching(/^wizard-save-/) }
          );
          activeBackend.set('NAS');
          getRemoteSettings.mockResolvedValue({
            drive: { bisyncConfigs: { 'Drive backup': bisync.config } },
          });
          jobs.set([{ ...profileJob(JOB_STATUS.Completed), backend_name: 'NAS' }]);
          finishStart(7);
          await vi.advanceTimersByTimeAsync(31_000);

          const result = await pending;
          expect(result).toMatchObject({ backendName: 'Local', firstRunDone: false });
          if (!result) throw new Error('no saved profile');
          await expect(service.undo(result, 'drive', 'bisync')).rejects.toThrow(
            'backendErrors.operations.bisyncTargetChanged'
          );
          expect(getRemoteSettings).toHaveBeenCalledExactlyOnceWith('Local');
          expect(saveRemoteSettings).toHaveBeenCalledTimes(1);
          expect(stopJob).not.toHaveBeenCalled();
        } finally {
          vi.useRealTimers();
        }
      });

      it('distinguishes a failed save from a failed first start', async () => {
        const plan = resolvePlan('devices', {});
        if (!plan) throw new Error('no plan');
        const options = { destination: 'profile' as const, resync };
        saveRemoteSettings.mockRejectedValueOnce(new Error('save failed'));
        await expect(service.apply(bisync, plan, options)).rejects.toThrow('save failed');
        expect(startProfileBatch).not.toHaveBeenCalled();

        startProfileBatch.mockRejectedValueOnce(new Error('start failed'));
        await expect(service.apply(bisync, plan, options)).resolves.toMatchObject({
          name: 'Drive backup',
          destination: 'profile',
          firstRunDone: false,
        });
      });

      it('turns on start with the system for a profile too', async () => {
        const plan = resolvePlan('backup', { deleted: 'keep' });
        if (!plan) throw new Error('no plan');
        jobs.set([profileJob(JOB_STATUS.Running)]);
        await service.apply(input(), plan, { destination: 'profile', startOnLogin: true });
        expect(saveSetting).toHaveBeenCalledWith('general', 'start_on_startup', true);
      });
    });
  });

  describe('settings', () => {
    const answer = (values: Record<string, unknown>): void => {
      getSettingValue.mockImplementation(async (key: string) => values[key]);
    };

    it('follows the startup view when the destination is automatic', async () => {
      answer({ 'wizard.destination': 'auto', 'general.default_view': 'flow' });
      expect(await service.settings()).toEqual({
        afterRemote: true,
        setting: 'auto',
        destination: 'quick_run',
        showMascot: false,
      });
      answer({ 'wizard.destination': 'auto', 'general.default_view': 'main_menu' });
      expect((await service.settings()).destination).toBe('profile');
    });

    it('uses the destination the setting names and reads whether the wizard follows a new cloud', async () => {
      answer({
        'wizard.after_remote': false,
        'wizard.destination': 'quick_run',
        'general.default_view': 'main_menu',
      });
      expect(await service.settings()).toEqual({
        afterRemote: false,
        setting: 'quick_run',
        destination: 'quick_run',
        showMascot: false,
      });
    });

    it('shows the mascot only when the setting is on', async () => {
      answer({ 'wizard.show_mascot': true });
      expect((await service.settings()).showMascot).toBe(true);
      answer({ 'wizard.show_mascot': 'yes' });
      expect((await service.settings()).showMascot).toBe(false);
    });

    it('falls back to the defaults when the settings cannot be read', async () => {
      getSettingValue.mockRejectedValue(new Error('no settings'));
      expect(await service.settings()).toEqual({
        afterRemote: true,
        setting: 'auto',
        destination: 'profile',
        showMascot: false,
      });
    });

    it('saves each choice in the wizard category and resolves automatic', async () => {
      await service.saveAfterRemote(false);
      await service.saveDestination('profile');
      expect(saveSetting).toHaveBeenCalledWith('wizard', 'after_remote', false);
      expect(saveSetting).toHaveBeenCalledWith('wizard', 'destination', 'profile');
      await service.saveShowMascot(true);
      expect(saveSetting).toHaveBeenCalledWith('wizard', 'show_mascot', true);

      getSettingValue.mockResolvedValue('nautilus');
      expect(await service.resolveDestination('auto')).toBe('quick_run');
      expect(await service.resolveDestination('profile')).toBe('profile');
    });
  });

  it('opens a folder through the file system service the whole app uses', async () => {
    openInFiles.mockResolvedValue(undefined);
    await service.openFolder('/home/me/drive');
    expect(openInFiles).toHaveBeenCalledWith('/home/me/drive');
  });

  describe('where a mount goes by default', () => {
    beforeEach(() => {
      defaultDriveLetter.mockReset().mockResolvedValue(null);
      resolveDefaultPath.mockReset().mockResolvedValue('/home/me/drive');
    });

    it('is a free drive letter on Windows', async () => {
      defaultDriveLetter.mockResolvedValue('Z:');
      expect(await service.defaultLocalPath('drive', 'mount')).toBe('Z:');
      expect(defaultDriveLetter).toHaveBeenCalledWith('drive');
      expect(resolveDefaultPath).not.toHaveBeenCalled();
    });

    it('is the folder of the settings where no letter can be chosen or none is left', async () => {
      expect(await service.defaultLocalPath('drive', 'mount')).toBe('/home/me/drive');
      expect(resolveDefaultPath).toHaveBeenCalledWith('drive', 'mount');
    });

    it('is always a folder for a two-way copy', async () => {
      defaultDriveLetter.mockResolvedValue('Z:');
      expect(await service.defaultLocalPath('drive', 'bisync')).toBe('/home/me/drive');
      expect(defaultDriveLetter).not.toHaveBeenCalled();
    });

    it('is empty when nothing can be worked out', async () => {
      resolveDefaultPath.mockRejectedValue(new Error('offline'));
      expect(await service.defaultLocalPath('drive', 'mount')).toBe('');
    });
  });

  describe('the profile it would save', () => {
    it('is planned against the profiles the remote has, so its name is free, and saves nothing', async () => {
      getRemoteSettings.mockResolvedValue({
        drive: { copyConfigs: { 'Drive backup': { app: {}, rclone: {} } } },
      });
      const input = {
        name: 'Drive backup',
        operationType: 'copy',
        remoteName: 'drive',
        config: { app: {}, rclone: { srcFs: '/a', dstFs: 'drive:a' } },
      } as never;
      const plan = await service.planProfile(input);
      expect(plan?.name).toBe('Drive backup-2');
      expect(Object.keys(plan?.settings['copyConfigs'] ?? {})).toEqual([
        'Drive backup',
        'Drive backup-2',
      ]);
      expect(saveRemoteSettings).not.toHaveBeenCalled();
    });

    it('is nothing for an operation without profiles', async () => {
      getRemoteSettings.mockResolvedValue({});
      expect(
        await service.planProfile({
          name: 'n',
          operationType: 'nothing',
          remoteName: 'drive',
          config: { app: {}, rclone: {} },
        } as never)
      ).toBeNull();
    });
  });

  it('says whether a mount can go to a drive letter', async () => {
    getSettingValue.mockResolvedValue(false);
    canSelectDriveLetter.mockReturnValue(true);
    expect((await service.loadEnvironment()).canUseDriveLetter).toBe(true);
    canSelectDriveLetter.mockReturnValue(false);
    expect((await service.loadEnvironment()).canUseDriveLetter).toBe(false);
  });

  describe('ports', () => {
    it('asks the backend whether a port is free', async () => {
      invoke.mockResolvedValue(false);
      expect(await service.portFree(8080)).toBe(false);
      expect(invoke).toHaveBeenCalledWith('check_port_available', { port: 8080 });
      invoke.mockResolvedValue(true);
      expect(await service.portFree(8081)).toBe(true);
    });

    it('does not know when the backend has no such check or rclone runs elsewhere', async () => {
      invoke.mockRejectedValue(new Error('unknown command'));
      expect(await service.portFree(8080)).toBeNull();
      expect(await service.nextFreePort(8080)).toBeNull();
      isLocalBackend.set(false);
      invoke.mockClear();
      expect(await service.portFree(8080)).toBeNull();
      expect(await service.nextFreePort(8080)).toBeNull();
      expect(invoke).not.toHaveBeenCalled();
    });

    it('finds the next free port', async () => {
      invoke.mockResolvedValue(8082);
      expect(await service.nextFreePort(8081)).toBe(8082);
      expect(invoke).toHaveBeenCalledWith('find_available_port', { startPort: 8081 });
    });
  });

  describe('network', () => {
    it('gives the host name and addresses of this machine', async () => {
      getLocalAddresses.mockResolvedValue({ hostName: 'my-pc', addresses: ['192.168.1.20'] });
      expect(await service.network()).toEqual({ hostName: 'my-pc', addresses: ['192.168.1.20'] });
    });

    it('gives the address the app connects to for a remote backend, not this machine’s', async () => {
      isLocalBackend.set(false);
      activeBackend.set('NAS');
      backends.set([
        { name: 'Local', host: 'localhost' },
        { name: 'NAS', host: '192.168.1.50' },
      ]);
      expect(await service.network()).toEqual({ addresses: ['192.168.1.50'], viaBackend: true });
      expect(getLocalAddresses).not.toHaveBeenCalled();
    });

    it('gives nothing for a remote backend reached through localhost', async () => {
      isLocalBackend.set(false);
      activeBackend.set('Tunnel');
      backends.set([{ name: 'Tunnel', host: 'localhost' }]);
      expect(await service.network()).toBeNull();
      expect(getLocalAddresses).not.toHaveBeenCalled();
    });

    it('gives nothing for a remote backend that is not in the list', async () => {
      isLocalBackend.set(false);
      expect(await service.network()).toBeNull();
    });

    it('gives nothing when the addresses cannot be read', async () => {
      getLocalAddresses.mockRejectedValue(new Error('unsupported'));
      expect(await service.network()).toBeNull();
    });
  });

  describe('undo', () => {
    const quickRun = { id: 'qr-1', name: 'Drive backup' } as QuickRun;

    it('stops a Quick Run and deletes it', async () => {
      quickRunList.set([{ id: 'qr-1' }]);
      remove.mockResolvedValue(true);
      await service.undo(
        {
          backendName: 'Local',
          destination: 'quick_run',
          name: quickRun.name,
          quickRun,
          execution: null,
        },
        'drive',
        'copy'
      );
      expect(stop).toHaveBeenCalledWith('qr-1', { backendName: 'Local', throwOnError: true });
      expect(remove).toHaveBeenCalledWith('qr-1', 'Local');
    });

    it('preserves a Quick Run if its stop command fails', async () => {
      stop.mockRejectedValue(new Error('stop failed'));
      await expect(
        service.undo({ backendName: 'Local', name: quickRun.name, quickRun }, 'drive', 'copy')
      ).rejects.toThrow('stop failed');
      expect(remove).not.toHaveBeenCalled();
    });

    it('stops a follow-up bisync Quick Run before deletion and preserves it on stop failure', async () => {
      const setup = {
        backendName: 'Local',
        backendRevision: 'revision',
        destination: 'quick_run' as const,
        name: quickRun.name,
        quickRun,
        execution: { executeId: 'exec-1', jobId: 7 },
      };
      const order: string[] = [];
      invoke.mockImplementation(async (command: string) => {
        order.push(command);
      });
      stop.mockRejectedValueOnce(new Error('follow-up stop failed'));

      await expect(service.undo(setup, 'drive', 'bisync')).rejects.toThrow('follow-up stop failed');
      expect(stop).toHaveBeenCalledExactlyOnceWith('qr-1', {
        backendName: 'Local',
        backendRevision: 'revision',
        throwOnError: true,
      });
      expect(remove).not.toHaveBeenCalled();

      order.length = 0;
      stop.mockImplementationOnce(async () => {
        order.push('stop_quick_run');
      });
      remove.mockImplementationOnce(async () => {
        order.push('delete_quick_run');
        return true;
      });

      await service.undo(setup, 'drive', 'bisync');
      expect(order).toEqual(['stop_resync_execution', 'stop_quick_run', 'delete_quick_run']);
      expect(stop).toHaveBeenLastCalledWith('qr-1', {
        backendName: 'Local',
        backendRevision: 'revision',
        throwOnError: true,
      });
      expect(remove).toHaveBeenCalledExactlyOnceWith('qr-1', 'Local', undefined, 'revision');

      activeBackend.set('NAS');
      invoke.mockClear();
      stop.mockClear();
      remove.mockClear();
      await expect(service.undo(setup, 'drive', 'bisync')).rejects.toThrow(
        'backendErrors.operations.bisyncTargetChanged'
      );
      expect(invoke).not.toHaveBeenCalled();
      expect(stop).not.toHaveBeenCalled();
      expect(remove).not.toHaveBeenCalled();
    });

    it('fails when the guarded Quick Run deletion is rejected', async () => {
      remove.mockResolvedValue(false);
      await expect(
        service.undo(
          {
            backendName: 'Local',
            destination: 'quick_run',
            name: quickRun.name,
            quickRun,
            execution: null,
          },
          'drive',
          'copy'
        )
      ).rejects.toThrow();
    });

    it('does not stop or delete a copied Quick Run on the selected backend', async () => {
      activeBackend.set('NAS');
      await expect(
        service.undo(
          {
            backendName: 'Local',
            destination: 'quick_run',
            name: quickRun.name,
            quickRun,
          },
          'drive',
          'bisync'
        )
      ).rejects.toThrow('backendErrors.operations.bisyncTargetChanged');
      expect(stop).not.toHaveBeenCalled();
      expect(remove).not.toHaveBeenCalled();
    });

    it('stops what runs from a profile and deletes only that profile', async () => {
      getRemoteSettings.mockResolvedValue({
        drive: {
          mountConfigs: {
            Default: { rclone: { mountPoint: '/m' } },
            'Drive folder': { rclone: { mountPoint: '/x' } },
          },
        },
      });
      mountsOf.mockReturnValue([{ mount_point: '/x' }]);
      servesOf.mockReturnValue([{ id: 'serve-1' }]);
      jobs.set([job(JOB_STATUS.Running)]);

      await service.undo(
        {
          backendName: 'Local',
          destination: 'profile',
          name: 'Drive folder',
          execution: { executeId: 'exec-1' },
        },
        'drive',
        'mount'
      );

      expect(mountsOf).toHaveBeenCalledWith('drive', 'Drive folder');
      expect(unmountRemote).toHaveBeenCalledWith('/x', 'drive', 'Local');
      expect(stopServe).toHaveBeenCalledWith('serve-1', 'drive', 'Local');
      expect(stopJob).toHaveBeenCalledWith(7, 'Local');
      expect(saveRemoteSettings).toHaveBeenCalledWith(
        'drive',
        {
          mountConfigs: { Default: { rclone: { mountPoint: '/m' } } },
        },
        'Local'
      );
    });

    it('copes with a remote that has no profiles of that kind', async () => {
      await service.undo(
        { backendName: 'Local', destination: 'profile', name: 'Drive folder', execution: {} },
        'drive',
        'copy'
      );
      expect(saveRemoteSettings).toHaveBeenCalledWith('drive', { copyConfigs: {} }, 'Local');
    });
  });

  describe('setups', () => {
    const qr = (id: string, rclone: Record<string, unknown>, op = 'copy'): unknown => ({
      id,
      name: `Setup ${id}`,
      operationType: op,
      remoteName: 'drive',
      config: { app: {}, rclone },
    });

    it('lists the Quick Runs and profiles it can describe', async () => {
      quickRunList.set([
        qr('a', { srcFs: '/home/me/Docs', dstFs: 'drive:Docs' }),
        qr('b', { srcFs: '/one', dstFs: '/two' }, 'sync'),
        qr('c', { srcFs: 'drive:x', dstFs: '/local' }, 'sync'),
      ] as never);
      remoteSettings.mockReturnValue({
        drive: {
          mountConfigs: {
            Folder: { rclone: { fs: 'drive:', mountPoint: '/mnt/drive' } },
            Empty: { rclone: {} },
          },
          copyConfigs: { Default: {} },
        },
      });

      const setups = await service.loadSetups(['drive', 'box']);

      expect(refresh).toHaveBeenCalled();
      expect(setups.map(s => s.key)).toEqual([
        'quick_run:a',
        'quick_run:c',
        'profile:drive:mount:Folder',
      ]);
    });
  });

  it('stops only a running job', async () => {
    jobs.set([job(JOB_STATUS.Running)]);
    await service.cancel('exec-1', 'Local');
    expect(stopJob).toHaveBeenCalledWith(7, 'Local');
    stopJob.mockReset();
    jobs.set([job(JOB_STATUS.Completed)]);
    await service.cancel('exec-1', 'Local');
    expect(stopJob).not.toHaveBeenCalled();
  });
});
