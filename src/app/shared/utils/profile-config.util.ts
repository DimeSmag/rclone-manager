import { APP_CONFIG_DEFAULTS, AppConfig, ProfileConfig } from '../types/remote-config';

export type RcloneSubConfig = NonNullable<ProfileConfig['rclone']>;

export interface ConfigWithSubConfigs {
  app?: AppConfig;
  rclone?: Record<string, unknown>;
}

function pickSubConfig<T>(config: unknown, key: 'app' | 'rclone'): T | null {
  if (!config || typeof config !== 'object' || Array.isArray(config)) return null;
  const value = (config as ConfigWithSubConfigs)[key];
  return value && typeof value === 'object' && !Array.isArray(value) ? (value as T) : null;
}

export function getAppCfg(config: unknown): AppConfig | null {
  return pickSubConfig<AppConfig>(config, 'app');
}

export function getRcloneCfg(config: unknown): RcloneSubConfig | null {
  return pickSubConfig<RcloneSubConfig>(config, 'rclone');
}

/** Resolve only application fields, preserving explicit false and zero overrides. */
export function getAppConfigValues(
  config: Partial<Record<keyof AppConfig, unknown>>
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(APP_CONFIG_DEFAULTS).map(([key, defaultValue]) => {
      const value = config[key as keyof AppConfig];
      return [key, value === '' ? defaultValue : (value ?? defaultValue)];
    })
  );
}

/** Normalize legacy flat runtime options into the same remote-scoped map as saved profiles. */
export function getRuntimeRemoteProfiles(
  config: Record<string, unknown>,
  remoteName: string
): Record<string, Record<string, unknown>> {
  const scoped = Object.values(config).every(
    value => value && typeof value === 'object' && !Array.isArray(value)
  );
  return scoped ? (config as Record<string, Record<string, unknown>>) : { [remoteName]: config };
}

export function parseTypedValue(val: string): unknown {
  const trimmed = val.trim();
  if (trimmed === 'true') return true;
  if (trimmed === 'false') return false;
  if (/^-?\d+$/.test(trimmed)) return parseInt(trimmed, 10);
  if (/^-?\d+\.\d+$/.test(trimmed)) return parseFloat(trimmed);
  try {
    if (
      (trimmed.startsWith('{') && trimmed.endsWith('}')) ||
      (trimmed.startsWith('[') && trimmed.endsWith(']'))
    ) {
      return JSON.parse(trimmed);
    }
  } catch {
    // fall through to plain string
  }
  return trimmed;
}

export function formatValueDisplay(val: unknown): string {
  if (typeof val === 'boolean') return val ? 'true' : 'false';
  if (typeof val === 'object') return JSON.stringify(val);
  return String(val);
}

/**
 * Safely extracts the primary source path from an rclone config object.
 * Checks `srcFs`, `path1`, `fs`, `source`, and `url`.
 */
export function extractProfileSource(rclone: Record<string, unknown> | null | undefined): unknown {
  if (!rclone || typeof rclone !== 'object') return undefined;
  return rclone['srcFs'] ?? rclone['path1'] ?? rclone['fs'] ?? rclone['source'] ?? rclone['url'];
}

/**
 * Safely extracts the primary destination/target path from an rclone config object.
 * Checks `mountPoint`, `dstFs`, `path2`, and `dest`.
 */
export function extractProfileDest(rclone: Record<string, unknown> | null | undefined): unknown {
  if (!rclone || typeof rclone !== 'object') return undefined;
  return rclone['mountPoint'] ?? rclone['dstFs'] ?? rclone['path2'] ?? rclone['dest'];
}

const BISYNC_SOURCE_KEYS = ['source', 'srcFs', 'path1', 'fs', 'url'] as const;
const BISYNC_DEST_KEYS = ['dest', 'dstFs', 'path2', 'mountPoint'] as const;

function pathsAt(rclone: Record<string, unknown>, key: string): string[] {
  const value = rclone[key];
  if (typeof value === 'string') return value ? [value] : [];
  if (Array.isArray(value)) {
    return value.filter((item): item is string => typeof item === 'string' && item.length > 0);
  }
  return [];
}

/**
 * Extracts a single-source bisync `(path1, path2)` pair using the same key precedence
 * and string/array path rules as backend `source_paths` / `dest_path`.
 */
export function extractBisyncPaths(
  rclone: Record<string, unknown> | null | undefined
): { path1: string; path2: string } | null {
  if (!rclone || typeof rclone !== 'object') return null;
  let sources: string[] = [];
  for (const key of BISYNC_SOURCE_KEYS) {
    const found = pathsAt(rclone, key);
    if (found.length > 0) {
      sources = found;
      break;
    }
  }
  if (sources.length !== 1 || !sources[0].trim()) return null;

  let dest: string | undefined;
  for (const key of BISYNC_DEST_KEYS) {
    const found = pathsAt(rclone, key);
    if (found.length > 0) {
      dest = found[0];
      break;
    }
  }
  if (!dest || !dest.trim()) return null;
  return { path1: sources[0], path2: dest };
}
