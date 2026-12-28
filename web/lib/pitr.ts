import type { PitrRetentionTier } from "northstack";
import { formatBytes, formatDuration } from "./format";

const FULL_WINDOW_SECS = 5 * 60;
const ONE_MINUTE_SECS = 60;
const ONE_HOUR_SECS = 3600;
const ONE_DAY_SECS = 24 * 3600;

/** Mirrors `TieredRetention::for_window` for live preview of an unsaved policy window. */
export function previewTiersForHours(hours: number): PitrRetentionTier[] {
  if (!Number.isFinite(hours) || hours <= 0) return [];
  const maxAgeSecs = Math.round(hours * ONE_HOUR_SECS);
  if (maxAgeSecs <= 0) return [];
  if (maxAgeSecs <= FULL_WINDOW_SECS) {
    return [{ maxAgeSecs, intervalSecs: 0 }];
  }
  if (maxAgeSecs <= ONE_DAY_SECS) {
    return [
      { maxAgeSecs: FULL_WINDOW_SECS, intervalSecs: 0 },
      { maxAgeSecs, intervalSecs: ONE_MINUTE_SECS },
    ];
  }
  return [
    { maxAgeSecs: FULL_WINDOW_SECS, intervalSecs: 0 },
    { maxAgeSecs: ONE_DAY_SECS, intervalSecs: ONE_MINUTE_SECS },
    { maxAgeSecs, intervalSecs: ONE_HOUR_SECS },
  ];
}

/** Human label for one tier's target recovery-point spacing. */
export function formatTierInterval(intervalSecs: number): string {
  if (intervalSecs <= 0) return "Every commit";
  if (intervalSecs === ONE_MINUTE_SECS) return "1 min";
  if (intervalSecs === ONE_HOUR_SECS) return "1 hr";
  return formatDuration(intervalSecs);
}

/** Human label for a tier's upper age bound, keeping `24h` consistent with policy presets. */
export function formatTierWindow(maxAgeSecs: number): string {
  if (maxAgeSecs === ONE_DAY_SECS) return "24h";
  return formatDuration(maxAgeSecs);
}

/** Compact pill label, e.g. `Every commit · 5m`, `1 min · 24h`, `1 hr · 7d`. */
export function formatTierPill(tier: PitrRetentionTier): string {
  return `${formatTierInterval(tier.intervalSecs)} · ${formatTierWindow(tier.maxAgeSecs)}`;
}

/** The resolution tier covering a point `ageSecs` in the past. */
export function tierForAge(
  tiers: ReadonlyArray<PitrRetentionTier>,
  ageSecs: number,
): PitrRetentionTier | undefined {
  if (tiers.length === 0) return undefined;
  const age = Math.max(0, ageSecs);
  return tiers.find((tier) => age <= tier.maxAgeSecs) ?? tiers[tiers.length - 1];
}

/** Concise label for the preserved-commits note beside the resolution tiers. */
export function formatPreservedNote(preserveDdl: boolean, preserveSnapshots: boolean): string | null {
  if (preserveDdl && preserveSnapshots) return "DDL & snapshots kept";
  if (preserveDdl) return "DDL kept";
  if (preserveSnapshots) return "Snapshots kept";
  return null;
}

/** Total store disk usage summary from data file and WAL bytes. */
export function formatStoreStorage(dataFileBytes: number, walFileBytes: number): string {
  const total = dataFileBytes + walFileBytes;
  if (walFileBytes > 0) {
    return `${formatBytes(total)} on disk (${formatBytes(walFileBytes)} WAL)`;
  }
  return `${formatBytes(total)} on disk`;
}
