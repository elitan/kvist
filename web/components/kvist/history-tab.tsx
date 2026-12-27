import { useState, useTransition, type FormEvent } from "react";
import { ArchiveRestoreIcon, ClockIcon, RefreshCwIcon } from "lucide-react";
import { useSuspenseQuery } from "@tanstack/react-query";
import {
  api,
  call,
  type BranchView,
  type HistoryBucket,
  type HistoryCommit,
  type HistoryHeadOutput,
  type RpcClientError,
} from "northstack";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { newsSince } from "@/lib/history";
import { fromWallInput, toWallInput } from "@/lib/timezone";
import { cn } from "@/lib/utils";
import { ClocksWentBack, twinOf } from "./clocks-went-back";
import { CommitDetail } from "./commit-detail";
import { useOpenDialog } from "./dialogs";
import { GroupList } from "./history-list";
import { NearestPoint } from "./nearest-point";
import { PanelBoundary, SkeletonRows } from "./panel-boundary";
import { Section } from "./section";
import { Segmented } from "./segmented";
import { projectHref } from "./use-active-project";
import { useHistorySync, useIsNativeEngine } from "./use-native-engine";
import { useTimeZone } from "./use-time-zone";

const BUCKETS: ReadonlyArray<{ value: HistoryBucket; label: string }> = [
  { value: "minute", label: "By minute" },
  { value: "hour", label: "By hour" },
];

/** The saved points of a branch by time, and the ways back to one. */
export function HistoryTab({ view }: { view: BranchView }) {
  const isNative = useIsNativeEngine();
  if (!isNative) {
    return (
      <Section>
        <div className="flex flex-col items-start gap-3 p-6">
          <div>
            <h2 className="text-sm font-medium">History needs the KvistDB engine</h2>
            <p className="mt-1 max-w-prose text-sm text-muted-foreground">
              This server does not record commits. You can still go back to a snapshot.
            </p>
          </div>
          <Button variant="outline" size="sm" asChild>
            <a href="?tab=snapshots">Open snapshots</a>
          </Button>
        </div>
      </Section>
    );
  }
  return <History key={view.branch.id} view={view} />;
}

/** One look at the history: of what was saved up to a time, in Unix seconds, or of the newest. */
type Look = { id: number; upTo: number | null };

let looks = 0;
const lookAt = (upTo: number | null): Look => ({ id: ++looks, upTo });

function History({ view }: { view: BranchView }) {
  const { branch } = view;
  const [bucket, setBucket] = useState<HistoryBucket>("minute");
  // Kept outside of what suspends, or loading would start over with another look.
  const [look, setLook] = useState(() => lookAt(null));
  // Keeps the list on screen while the next one loads.
  const [isLoading, startTransition] = useTransition();

  return (
    <Section
      title="History"
      description={`The points ${branch.slug} was saved at. Branch from one, or read the data as it was then.`}
      actions={
        <PanelBoundary fallback={null} className="p-0">
          <TimeActions view={view} />
        </PanelBoundary>
      }
    >
      <div className="flex flex-wrap items-end justify-between gap-x-6 gap-y-3 border-b px-4 py-3">
        <JumpForm onJump={(secs) => startTransition(() => setLook(lookAt(secs)))} />
        <Segmented
          aria-label="Group commits"
          value={bucket}
          options={BUCKETS}
          onChange={(next) => startTransition(() => setBucket(next))}
        />
      </div>
      <div aria-busy={isLoading} className={cn("transition-opacity", isLoading && "opacity-60")}>
        <PanelBoundary fallback={<SkeletonRows rows={6} />}>
          <PinnedHistory
            key={look.id}
            view={view}
            bucket={bucket}
            look={look}
            onLatest={() => startTransition(() => setLook(lookAt(null)))}
          />
        </PanelBoundary>
      </div>
    </Section>
  );
}

function JumpForm({ onJump }: { onJump: (secs: number) => void }) {
  const { zone } = useTimeZone();
  const [text, setText] = useState(() => toWallInput(Math.floor(Date.now() / 1000), zone));
  const [wantsTwin, setWantsTwin] = useState(false);
  const typed = fromWallInput(text, zone);
  const twin = twinOf(typed, zone);
  const secs = wantsTwin ? (twin ?? typed) : typed;

  function submit(event: FormEvent) {
    event.preventDefault();
    if (!Number.isNaN(secs)) onJump(secs);
  }
  return (
    <form onSubmit={submit} className="flex flex-col gap-1.5">
      <Label htmlFor="history-jump" className="text-xs font-normal text-muted-foreground">
        Go to a time
      </Label>
      <div className="flex gap-2">
        <Input
          id="history-jump"
          type="datetime-local"
          step={1}
          value={text}
          onChange={(event) => {
            setText(event.target.value);
            setWantsTwin(false);
          }}
          className="h-8 w-56 font-mono text-xs md:text-xs"
        />
        <Button type="submit" variant="outline" size="sm" disabled={Number.isNaN(secs)}>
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
  );
}

/** Where the branch is. Every look asks for itself, so none starts out with an old answer. */
function useNewestCommit(branchId: string, look: Look): number {
  const input = { branchId };
  const { data } = useSuspenseQuery<HistoryHeadOutput, RpcClientError>({
    queryKey: ["branches", "historyHead", input, look.id],
    queryFn: ({ signal }) => call("branches.historyHead", input, { signal }),
  });
  return data.commit;
}

/**
 * The list starts at one commit and stays there, so nothing moves under the reader however fast
 * the branch is written to. Newer commits are counted, and join the list when asked for.
 */
function PinnedHistory({
  view,
  bucket,
  look,
  onLatest,
}: {
  view: BranchView;
  bucket: HistoryBucket;
  look: Look;
  onLatest: () => void;
}) {
  const { branch } = view;
  const { upTo } = look;
  const newest = useNewestCommit(branch.id, look);
  useHistorySync({ projectId: branch.projectId, slug: branch.slug });
  const [top, setTop] = useState(newest);
  const [isRefreshing, startRefresh] = useTransition();
  // The commit itself, not its place in the list, so it stays whatever the list shows.
  const [selected, setSelected] = useState<HistoryCommit>();

  const range = {
    branchId: branch.id,
    beforeCommit: top + 1,
    // Up to and including that moment, as when recovering to it.
    before: upTo === null ? undefined : new Date(upTo * 1000 + 1).toISOString(),
  };
  const page = api.branches.historyGroups.useQuery({ ...range, bucket });
  const shown = selected ?? page.groups[0]?.newest;

  return (
    <>
      <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-4 gap-y-1 border-b bg-muted/30 px-4 py-1.5 text-xs text-muted-foreground tabular-nums">
        {upTo === null ? (
          <PanelBoundary fallback={null} className="p-0">
            <News
              view={view}
              top={top}
              isPending={isRefreshing}
              onRefresh={(commit) => startRefresh(() => setTop(commit))}
            />
          </PanelBoundary>
        ) : (
          <>
            <NearestPoint branchId={branch.id} at={new Date(upTo * 1000).toISOString()} />
            <Button variant="outline" size="xs" onClick={onLatest}>
              Back to the newest
            </Button>
          </>
        )}
      </div>
      {shown ? (
        <div className="grid lg:grid-cols-[minmax(0,1fr)_20rem]">
          <GroupList
            // Open groups and older pages belong to one list.
            key={`${top} ${bucket}`}
            page={page}
            range={range}
            bucket={bucket}
            selectedId={shown.id}
            onSelect={setSelected}
          />
          <CommitDetail
            key={shown.id}
            commit={shown}
            isNewest={shown.id === newest}
            view={view}
          />
        </div>
      ) : (
        <p className="px-4 py-6 text-sm text-muted-foreground">Nothing was saved before then.</p>
      )}
    </>
  );
}

/** Says when there is more than the list shows. Changing the list is up to the reader. */
function News({
  view: { branch },
  top,
  isPending,
  onRefresh,
}: {
  view: BranchView;
  top: number;
  isPending: boolean;
  onRefresh: (commit: number) => void;
}) {
  const head = api.branches.historyHead.useQuery({ branchId: branch.id, sinceCommit: top });
  const news = newsSince(top, head);
  return (
    <>
      <p role="status" className={cn(news && "font-medium text-foreground")}>
        {news ?? "Up to date"}
      </p>
      {news ? (
        <Button
          variant="outline"
          size="xs"
          disabled={isPending}
          onClick={() => onRefresh(head.commit)}
        >
          <RefreshCwIcon />
          Refresh
        </Button>
      ) : null}
    </>
  );
}

/** Going to a time needs the recovery window, which a project can turn off. */
function TimeActions({ view: { branch } }: { view: BranchView }) {
  const { pitrEnabled } = api.backups.status.useQuery({ projectId: branch.projectId });
  const openDialog = useOpenDialog();
  const recoveryHref = projectHref("/backups", branch.projectId);

  if (!pitrEnabled) {
    return (
      <Button variant="outline" size="sm" asChild>
        <a href={recoveryHref}>Turn on point-in-time recovery</a>
      </Button>
    );
  }
  return (
    <div className="flex flex-wrap gap-2">
      {branch.isRoot ? (
        <Button variant="outline" size="sm" asChild>
          <a href={recoveryHref}>
            <ArchiveRestoreIcon />
            Restore to a time
          </a>
        </Button>
      ) : null}
      <Button
        variant="outline"
        size="sm"
        onClick={() =>
          openDialog({
            kind: "create-branch",
            projectId: branch.projectId,
            parentId: branch.id,
            fromPast: true,
          })
        }
      >
        <ClockIcon />
        Branch from a time
      </Button>
    </div>
  );
}
