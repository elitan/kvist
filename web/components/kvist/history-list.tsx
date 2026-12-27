import { useState, type ReactNode } from "react";
import { CameraIcon, ChevronRightIcon } from "lucide-react";
import {
  api,
  type HistoryBucket,
  type HistoryCommit,
  type HistoryGroup,
  type HistoryGroupsOutput,
} from "northstack";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { plural } from "@/lib/format";
import { commitClock, dayLabel, groupClock, type HistoryRange } from "@/lib/history";
import { cn } from "@/lib/utils";
import { PanelBoundary, SkeletonRows } from "./panel-boundary";
import { useTimeZone } from "./use-time-zone";

type Selection = { selectedId: number; onSelect: (commit: HistoryCommit) => void };

type GroupsProps = Selection & {
  range: HistoryRange;
  bucket: HistoryBucket;
  /** The day of the row above, which doesn't need a heading again. */
  day?: string;
};

/** Commits by minute or hour, newest first. Quiet times have no row, and a lone commit is one. */
export function GroupList({ page, ...props }: GroupsProps & { page: HistoryGroupsOutput }) {
  const { range, bucket, day, ...selection } = props;
  const { zone } = useTimeZone();
  const days = page.groups.map((group) => dayLabel(group.start, zone));
  return (
    <div className="min-w-0">
      <ol aria-label="Saved points, newest first">
        {page.groups.map((group, i) => (
          <li key={group.newest.id}>
            {days[i] === (i === 0 ? day : days[i - 1]) ? null : (
              <h3 className="border-b bg-muted/30 px-4 py-1.5 text-xs font-medium text-muted-foreground">
                {days[i]}
              </h3>
            )}
            {group.commits === 1 ? (
              <CommitRow commit={group.newest} {...selection} />
            ) : (
              <Group group={group} range={range} bucket={bucket} day={days[i]} {...selection} />
            )}
          </li>
        ))}
      </ol>
      <Older next={page.next}>
        {(next) => <GroupPage {...props} range={{ ...range, beforeCommit: next }} day={days.at(-1)} />}
      </Older>
    </div>
  );
}

function GroupPage(props: GroupsProps) {
  const page = api.branches.historyGroups.useQuery({ ...props.range, bucket: props.bucket });
  return <GroupList page={page} {...props} />;
}

/** `14:03 · 142 commits`. Closed, it still shows the commits that somebody may look for. */
function Group({
  group,
  range,
  bucket,
  day,
  ...selection
}: GroupsProps & { group: HistoryGroup }) {
  const { zone } = useTimeZone();
  const [isOpen, setIsOpen] = useState(false);
  const inside: HistoryRange = {
    branchId: range.branchId,
    beforeCommit: group.newest.id + 1,
    since: group.start,
  };
  return (
    <>
      <button
        type="button"
        aria-expanded={isOpen}
        onClick={() => setIsOpen(!isOpen)}
        className="flex h-10 w-full items-center gap-2 px-4 text-left text-xs outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
      >
        <ChevronRightIcon
          aria-hidden="true"
          className={cn("size-3.5 text-muted-foreground transition-transform", isOpen && "rotate-90")}
        />
        <span className="font-medium tabular-nums">{groupClock(group.start, bucket, zone)}</span>
        <span className="text-muted-foreground tabular-nums">
          · {plural(group.commits, "commit")}
        </span>
      </button>
      {isOpen ? (
        <div className="ml-5 border-l">
          <PanelBoundary fallback={<SkeletonRows rows={3} />}>
            {bucket === "hour" ? (
              <GroupPage range={inside} bucket="minute" day={day} {...selection} />
            ) : (
              <CommitPage range={inside} {...selection} />
            )}
          </PanelBoundary>
        </div>
      ) : group.highlights.length > 0 ? (
        <ul aria-label="Of note" className="ml-5 border-l">
          {group.highlights.map((commit) => (
            <li key={commit.id}>
              <CommitRow commit={commit} {...selection} />
            </li>
          ))}
        </ul>
      ) : null}
    </>
  );
}

function CommitPage({ range, ...selection }: Selection & { range: HistoryRange }) {
  const { commits, next } = api.branches.history.useQuery(range);
  return (
    <>
      <ol>
        {commits.map((commit) => (
          <li key={commit.id}>
            <CommitRow commit={commit} {...selection} />
          </li>
        ))}
      </ol>
      <Older next={next}>
        {(next) => <CommitPage range={{ ...range, beforeCommit: next }} {...selection} />}
      </Older>
    </>
  );
}

/** Takes over from the button that was pressed, so the next Tab goes to the first new row. */
const focus = (page: HTMLElement | null) => page?.focus({ preventScroll: true });

/** Each page renders the one after it, so the ones on screen stay as they are. */
function Older({ next, children }: { next: number | null; children: (next: number) => ReactNode }) {
  const [isOpen, setIsOpen] = useState(false);
  if (next === null) return null;
  if (isOpen) {
    return (
      <div ref={focus} tabIndex={-1} className="outline-none">
        <PanelBoundary fallback={<SkeletonRows rows={3} />}>{children(next)}</PanelBoundary>
      </div>
    );
  }
  return (
    <div className="px-3 py-1.5">
      <Button variant="ghost" size="sm" onClick={() => setIsOpen(true)}>
        Load older
      </Button>
    </div>
  );
}

function CommitRow({ commit, selectedId, onSelect }: Selection & { commit: HistoryCommit }) {
  const { zone } = useTimeZone();
  return (
    <button
      type="button"
      aria-pressed={commit.id === selectedId}
      onClick={() => onSelect(commit)}
      className="flex h-9 w-full items-center gap-3 px-4 text-left text-xs outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset aria-pressed:bg-accent"
    >
      <time dateTime={commit.at} className="shrink-0 tabular-nums">
        {commitClock(commit.at, zone)}
      </time>
      <span className="min-w-0 truncate font-mono text-muted-foreground">
        {commit.message || "Commit"}
      </span>
      <CommitBadges commit={commit} />
      <span className="ml-auto shrink-0 font-mono text-muted-foreground tabular-nums">
        #{commit.id}
      </span>
    </button>
  );
}

export function CommitBadges({ commit: { kind, snapshots } }: { commit: HistoryCommit }) {
  return (
    <>
      {kind === "write" ? null : (
        <Badge variant="outline">{kind === "schema" ? "Schema" : "Restore"}</Badge>
      )}
      {snapshots.map((name, i) => (
        // Two snapshots can have the same name.
        <Badge key={i} variant="secondary" className="max-w-40 shrink" title={`Snapshot ${name}`}>
          <CameraIcon aria-hidden="true" />
          <span className="truncate">{name}</span>
        </Badge>
      ))}
    </>
  );
}
