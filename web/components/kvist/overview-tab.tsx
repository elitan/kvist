import { api, type BranchView } from "northstack";
import { Button } from "@/components/ui/button";
import { changedObjects } from "@/lib/branch-diff";
import { formatBranchDelta, formatBytes, formatCount, plural, strategyLabel } from "@/lib/format";
import { ConnectCard } from "./connect-card";
import { ChangeCounts } from "./data-diff";
import { CliCard } from "./cli-card";
import { MicroBar, Ms } from "./latency";
import { PanelBoundary } from "./panel-boundary";
import { ResetButton } from "./reset-button";
import { Section, Stat } from "./section";
import { TimeAgo } from "./time";
import { useDiffSync } from "./use-native-engine";

export function OverviewTab({ view }: { view: BranchView }) {
  const { branch } = view;
  return (
    <div className="flex flex-col gap-6">
      <ConnectCard key={`${branch.id}:${view.connection.passwordVersion}`} view={view} />
      <CliCard view={view} />
      {branch.parentBranchId && view.parentSlug ? (
        <PanelBoundary fallback={null} className="rounded-lg border">
          <ChangesSummary view={view} parentId={branch.parentBranchId} parentSlug={view.parentSlug} />
        </PanelBoundary>
      ) : null}
      <dl className="grid grid-cols-2 gap-px overflow-hidden rounded-lg border bg-border md:grid-cols-3 xl:grid-cols-6">
        <Stat label="Created in" detail={strategyLabel(branch.cloneStrategy)}>
          <Ms value={branch.lastCreateMs} />
        </Stat>
        <Stat
          label="Last wake"
          detail={
            branch.lastWakeMs === null ? "Instant CoW pointer" : <MicroBar value={branch.lastWakeMs} />
          }
        >
          <Ms value={branch.lastWakeMs} />
        </Stat>
        <Stat label="Connections" detail={`${formatCount(view.totalConnections)} since start`}>
          <span className="tabular-nums">{view.activeConnections} active</span>
        </Stat>
        <Stat label="Wakes" detail="Since Kvist started">
          <span className="tabular-nums">{formatCount(view.wakeCount)}</span>
        </Stat>
        <Stat
          label="Logical size"
          detail={
            view.cowDeltaBytes !== null
              ? formatBranchDelta(view.cowDeltaBytes, view.maxBranchBytes)
              : "Shared CoW pages included"
          }
        >
          <span className="font-mono tabular-nums">
            {branch.logicalBytes > 0 ? formatBytes(branch.logicalBytes) : "–"}
          </span>
        </Stat>
        <Stat label="Last active" detail={plural(view.snapshotCount, "snapshot")}>
          <TimeAgo iso={branch.lastActiveAt} />
        </Stat>
      </dl>
    </div>
  );
}

function ChangesSummary({
  view,
  parentId,
  parentSlug,
}: {
  view: BranchView;
  parentId: string;
  parentSlug: string;
}) {
  const { branch } = view;
  const diff = api.branches.diff.useQuery({ branchId: branch.id, baseBranchId: parentId });
  useDiffSync(branch.projectId, branch, { id: parentId, slug: parentSlug });
  const objects = changedObjects(diff);
  return (
    <Section
      title={`Compared with ${parentSlug}`}
      description={
        diff.identical ? "Same schema, same rows." : `${plural(objects.length, "difference")}.`
      }
      actions={
        <div className="flex flex-wrap gap-2">
          {diff.identical ? null : <ResetButton view={view} />}
          <Button variant="outline" size="sm" asChild>
            <a href="?tab=diff">{diff.identical ? "Open diff" : "Review changes"}</a>
          </Button>
        </div>
      }
    >
      {objects.length > 0 ? (
        <ul className="flex flex-wrap gap-x-6 gap-y-2 px-4 py-3">
          {objects.slice(0, 8).map(({ key, name, definition, rows }) => (
            <li key={key} className="flex items-center gap-2">
              <span className="font-mono text-xs">{name}</span>
              {rows ? <ChangeCounts {...rows} /> : null}
              {definition ? (
                <span className="text-xs text-muted-foreground">{definition}</span>
              ) : null}
            </li>
          ))}
          {objects.length > 8 ? (
            <li className="text-xs text-muted-foreground">and {objects.length - 8} more</li>
          ) : null}
        </ul>
      ) : null}
    </Section>
  );
}
