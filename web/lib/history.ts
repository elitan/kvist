import type { HistoryBucket, HistoryHeadOutput } from "northstack";
import { formatDuration, plural } from "./format";

/** A part of a branch's history, as the server takes it. */
export type HistoryRange = {
  branchId: string;
  beforeCommit?: number;
  before?: string;
  since?: string;
};

function clock(at: Date, timeZone: string, options: Intl.DateTimeFormatOptions = {}): string {
  return at.toLocaleTimeString(undefined, {
    timeZone,
    hour: "2-digit",
    minute: "2-digit",
    ...options,
  });
}

/** `14:03:12.345`. On a busy branch many commits share a second. */
export function commitClock(iso: string, zone: string): string {
  return clock(new Date(iso), zone, { second: "2-digit", fractionalSecondDigits: 3 });
}

/** `14:03` for a minute, `14:00 – 15:00` for an hour. */
export function groupClock(start: string, bucket: HistoryBucket, zone: string): string {
  const from = new Date(start);
  if (bucket === "minute") return clock(from, zone);
  return `${clock(from, zone)} – ${clock(new Date(from.getTime() + 3_600_000), zone)}`;
}

/** `Sun, Dec 27`, with the year when it isn't this one. */
export function dayLabel(iso: string, zone: string): string {
  const at = new Date(iso);
  const year = (date: Date) => date.toLocaleDateString("en-US", { timeZone: zone, year: "numeric" });
  return at.toLocaleDateString(undefined, {
    timeZone: zone,
    weekday: "short",
    month: "short",
    day: "numeric",
    year: year(at) === year(new Date()) ? undefined : "numeric",
  });
}

/**
 * What happened on a branch since the list on screen was read, or null if nothing did. `top` is
 * the commit that the list starts with.
 */
export function newsSince(
  top: number,
  head: Pick<HistoryHeadOutput, "commit" | "newer">,
): string | null {
  if (head.commit === top) return null;
  // The branch went back to an older commit, or to one of another branch.
  return head.newer === 0 ? "The branch was reset" : plural(head.newer, "new commit");
}

/** How far a saved point is from the time that was asked for: `exactly then`, `3m earlier`. */
export function distanceTo(point: string, wanted: string): string {
  const ms = Date.parse(wanted) - Date.parse(point);
  if (ms <= 0) return "exactly then";
  return ms < 1_000 ? `${ms} ms earlier` : `${formatDuration(ms / 1_000)} earlier`;
}
