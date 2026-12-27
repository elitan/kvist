import { useState, type FormEvent, type ReactNode } from "react";
import { HistoryIcon } from "lucide-react";
import { useMutation } from "@tanstack/react-query";
import {
  api,
  call,
  type BranchView,
  type HistoryCommit,
  type RecoveryPointOutput,
  type RpcClientError,
} from "northstack";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover";
import { formatMoment, plural } from "@/lib/format";
import { groupClock } from "@/lib/history";
import { fromWallInput, toWallInput, zoneName } from "@/lib/timezone";
import { cn } from "@/lib/utils";
import { ClocksWentBack, twinOf } from "./clocks-went-back";
import { nothingThatOld } from "./nearest-point";
import { PanelBoundary, SkeletonRows } from "./panel-boundary";
import { useTimeZone } from "./use-time-zone";

const PRESETS = [
  { label: "−5m", title: "5 minutes ago", secs: 300 },
  { label: "−1h", title: "An hour ago", secs: 3_600 },
  { label: "−1d", title: "A day ago", secs: 86_400 },
];

/**
 * Picks the time that queries read the data at. Every choice ends at a saved point, and the button
 * shows the time of that, not the one that was asked for.
 */
export function TimeTravelPicker({
  branch,
  value,
  onChange,
}: {
  branch: BranchView["branch"];
  value: HistoryCommit | undefined;
  onChange: (point: HistoryCommit | undefined) => void;
}) {
  const { zone } = useTimeZone();
  const [isOpen, setIsOpen] = useState(false);

  function choose(point: HistoryCommit | undefined) {
    setIsOpen(false);
    onChange(point);
  }
  return (
    <Popover open={isOpen} onOpenChange={setIsOpen}>
      <PopoverTrigger asChild>
        <Button
          variant="outline"
          size="sm"
          title={value ? `Queries read commit #${value.id}` : "Queries read the latest data"}
          className={cn(
            "text-xs tabular-nums",
            value && "border-amber-500/50 text-amber-600 dark:text-amber-400",
          )}
        >
          <HistoryIcon className="size-3.5" />
          {value ? `As of ${formatMoment(value.at, zone)}` : "Latest"}
        </Button>
      </PopoverTrigger>
      <PopoverContent
        align="start"
        aria-label="Time to read the data at"
        className="flex max-h-(--radix-popover-content-available-height) w-80 max-w-[calc(100vw-2rem)] flex-col gap-4 overflow-y-auto p-3"
      >
        <TimeForm branchId={branch.id} value={value} zone={zone} onChoose={choose} />
        <PanelBoundary fallback={null} className="p-0">
          <Snapshots branchId={branch.id} value={value} zone={zone} onChoose={choose} />
        </PanelBoundary>
        <PanelBoundary fallback={<SkeletonRows rows={3} className="p-0" />} className="p-0">
          <RecentPoints branchId={branch.id} value={value} zone={zone} onChoose={choose} />
        </PanelBoundary>
      </PopoverContent>
    </Popover>
  );
}

type PartProps = {
  branchId: string;
  value: HistoryCommit | undefined;
  zone: string;
  onChoose: (point: HistoryCommit | undefined) => void;
};

function TimeForm({ branchId, value, zone, onChoose }: PartProps) {
  const [text, setText] = useState(() =>
    toWallInput(Math.floor((value ? Date.parse(value.at) : Date.now()) / 1000), zone),
  );
  const [wantsTwin, setWantsTwin] = useState(false);
  const typed = fromWallInput(text, zone);
  const twin = twinOf(typed, zone);
  const secs = wantsTwin ? (twin ?? typed) : typed;
  const find = useMutation<RecoveryPointOutput, RpcClientError, number>({
    mutationFn: (secs) =>
      call("branches.recoveryPoint", { branchId, at: new Date(secs * 1000).toISOString() }),
  });

  function goTo(secs: number) {
    // Not on the mutation itself: after two quick clicks, only the last one counts.
    find.mutate(secs, { onSuccess: ({ point }) => point && onChoose(point) });
  }
  function submit(event: FormEvent) {
    event.preventDefault();
    if (!Number.isNaN(secs)) goTo(secs);
  }
  return (
    <div className="flex flex-col gap-3">
      <div role="group" aria-label="Quick picks" className="flex gap-1.5">
        <Button
          variant="outline"
          size="xs"
          aria-pressed={value === undefined}
          className="aria-pressed:bg-accent dark:aria-pressed:bg-accent"
          onClick={() => onChoose(undefined)}
        >
          Latest
        </Button>
        {PRESETS.map(({ label, title, secs }) => (
          <Button
            key={label}
            variant="outline"
            size="xs"
            title={title}
            aria-label={title}
            className="tabular-nums"
            onClick={() => goTo(Date.now() / 1000 - secs)}
          >
            {label}
          </Button>
        ))}
      </div>
      <form onSubmit={submit} className="flex flex-col gap-1.5">
        <Label htmlFor="time-travel-at" className="text-xs font-normal text-muted-foreground">
          Time in {zoneName(zone)}
        </Label>
        <div className="flex gap-2">
          <Input
            id="time-travel-at"
            type="datetime-local"
            step={1}
            value={text}
            onChange={(event) => {
              setText(event.target.value);
              setWantsTwin(false);
            }}
            className="h-8 font-mono text-xs md:text-xs"
          />
          <Button type="submit" size="sm" disabled={Number.isNaN(secs) || find.isPending}>
            Go
          </Button>
        </div>
        <ClocksWentBack
          secs={secs}
          twin={wantsTwin ? typed : twin}
          zone={zone}
          onUse={() => setWantsTwin(!wantsTwin)}
        />
      </form>
      <p role="status" className="text-xs text-muted-foreground tabular-nums">
        {find.isPending ? (
          "Looking for the nearest saved point…"
        ) : find.error ? (
          <span className="text-destructive">{find.error.message}</span>
        ) : find.data && !find.data.point ? (
          <span className="text-warn">{nothingThatOld(find.data.earliestAt, zone)}</span>
        ) : (
          "Reads the nearest saved point from that time or before."
        )}
      </p>
    </div>
  );
}

function Snapshots({ branchId, value, zone, onChoose }: PartProps) {
  const { commits } = api.branches.history.useQuery({ branchId, snapshotsOnly: true, limit: 20 });
  if (commits.length === 0) return null;
  return (
    <Points title="Snapshots">
      {commits.map((commit) => (
        <Point
          key={commit.id}
          label={commit.snapshots.join(", ")}
          detail={formatMoment(commit.at, zone)}
          isChosen={commit.id === value?.id}
          onClick={() => onChoose(commit)}
        />
      ))}
    </Points>
  );
}

/** The last point of each recent minute. A list of commits would all be from the last second. */
function RecentPoints({ branchId, value, zone, onChoose }: PartProps) {
  const { groups } = api.branches.historyGroups.useQuery({ branchId, bucket: "minute", limit: 8 });
  return (
    <Points title="Recent saved points">
      {groups.map(({ start, commits, newest }) => (
        <Point
          key={newest.id}
          label={formatMoment(newest.at, zone)}
          detail={
            commits === 1
              ? newest.message || "Commit"
              : `last of ${plural(commits, "commit")} at ${groupClock(start, "minute", zone)}`
          }
          isChosen={newest.id === value?.id}
          onClick={() => onChoose(newest)}
        />
      ))}
    </Points>
  );
}

function Points({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section>
      <h3 className="mb-1 text-xs text-muted-foreground">{title}</h3>
      <div className="-mx-1 flex flex-col">{children}</div>
    </section>
  );
}

function Point({
  label,
  detail,
  isChosen,
  onClick,
}: {
  label: string;
  detail: string;
  isChosen: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      aria-pressed={isChosen}
      onClick={onClick}
      className="flex items-baseline justify-between gap-3 rounded-sm px-2 py-1.5 text-left text-xs tabular-nums outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring aria-pressed:bg-accent"
    >
      <span className="min-w-0 truncate font-medium">{label}</span>
      <span className="min-w-0 shrink-0 truncate text-muted-foreground">{detail}</span>
    </button>
  );
}
