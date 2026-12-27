import { useEffect, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { call, type RecoveryPointOutput, type RpcClientError } from "northstack";
import { formatMoment } from "@/lib/format";
import { distanceTo } from "@/lib/history";
import { cn } from "@/lib/utils";
import { useTimeZone } from "./use-time-zone";

/** Dragging a slider passes hundreds of times on its way. */
const PAUSE_MS = 150;

function usePaused(value: string): string {
  const [paused, setPaused] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setPaused(value), PAUSE_MS);
    return () => clearTimeout(timer);
  }, [value]);
  return paused;
}

/** What recovering a branch to `at` really gives: the newest commit from then or before. */
export function NearestPoint({
  branchId,
  at,
  className,
}: {
  branchId: string;
  at: string;
  className?: string;
}) {
  const paused = usePaused(at);
  const input = { branchId, at: paused };
  // Doesn't suspend: the last answer stays on screen, dimmed, while the time changes.
  const { data, error, isPlaceholderData } = useQuery<RecoveryPointOutput, RpcClientError>({
    queryKey: ["branches", "recoveryPoint", input],
    queryFn: ({ signal }) => call("branches.recoveryPoint", input, { signal }),
    placeholderData: keepPreviousData,
  });
  const isLate = paused !== at || isPlaceholderData;
  return (
    <p
      aria-live="polite"
      aria-busy={isLate}
      className={cn("text-xs text-muted-foreground tabular-nums", isLate && "opacity-60", className)}
    >
      {data ? (
        <PointText answer={data} wanted={paused} />
      ) : error ? (
        <span className="text-destructive">{error.message}</span>
      ) : (
        "Looking for the nearest saved point…"
      )}
    </p>
  );
}

function PointText({ answer, wanted }: { answer: RecoveryPointOutput; wanted: string }) {
  const { zone } = useTimeZone();
  const { point, earliestAt } = answer;
  if (!point) return <span className="text-warn">{nothingThatOld(earliestAt, zone)}</span>;
  return (
    <>
      Nearest saved point:{" "}
      <time dateTime={point.at} className="font-medium text-foreground">
        {formatMoment(point.at, zone)}
      </time>{" "}
      ({distanceTo(point.at, wanted)}), commit <span className="font-mono">#{point.id}</span>
    </>
  );
}

export function nothingThatOld(earliestAt: string | null, zone: string): string {
  return earliestAt
    ? `Nothing is saved from that far back. The history starts at ${formatMoment(earliestAt, zone)}.`
    : "Nothing is saved from that far back.";
}
