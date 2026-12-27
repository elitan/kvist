import { GitBranchPlusIcon, HistoryIcon, SquareTerminalIcon } from "lucide-react";
import { api, navigate, type BranchView, type HistoryCommit } from "northstack";
import { Button } from "@/components/ui/button";
import { formatMoment } from "@/lib/format";
import { quoteIdent } from "@/lib/sql";
import { CopyButton } from "./copy-button";
import { useOpenDialog } from "./dialogs";
import { CommitBadges } from "./history-list";
import { PanelBoundary } from "./panel-boundary";
import { draftSql } from "./sql-session";
import { TimeAgo } from "./time";
import { useTimeZone } from "./use-time-zone";

/** The table a commit names, as in `INSERT INTO orders`. */
function tableIn(message: string): string | undefined {
  return message.match(/\b(?:INTO|FROM|UPDATE|TABLE)\s+([\w.]+)/i)?.[1];
}

/** What can be done with one saved point. */
export function CommitDetail({
  commit,
  isNewest,
  view: { branch },
}: {
  commit: HistoryCommit;
  isNewest: boolean;
  view: BranchView;
}) {
  const openDialog = useOpenDialog();
  const { zone } = useTimeZone();
  const table = tableIn(commit.message);
  const query = `SELECT *\nFROM ${table?.split(".").map(quoteIdent).join(".") ?? "your_table"}\nLIMIT 100;`;
  // Not `AS OF` its time: on a busy branch the next commit can be from the same millisecond.
  const sql = `SET kvist.as_of_commit = ${commit.id};\n${query}`;
  return (
    <aside
      aria-label={`Commit ${commit.id}`}
      className="border-t p-4 text-xs lg:border-t-0 lg:border-l"
    >
      <div className="flex flex-col gap-4 lg:sticky lg:top-16">
        <div>
          <h3 className="text-sm font-medium tabular-nums">
            <time dateTime={commit.at}>{formatMoment(commit.at, zone)}</time>
          </h3>
          <p className="mt-1 font-mono break-words text-muted-foreground">
            {commit.message || "Commit"}
          </p>
          <div className="mt-2 flex flex-wrap gap-1.5 empty:hidden">
            <CommitBadges commit={commit} />
          </div>
        </div>
        <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-1.5 text-muted-foreground [&_dd]:text-foreground">
          <dt>Saved</dt>
          <dd className="tabular-nums">
            <TimeAgo iso={commit.at} />
          </dd>
          <dt>Commit</dt>
          <dd className="font-mono">#{commit.id}</dd>
          <dt>{commit.kind === "restore" ? "Restored" : "After"}</dt>
          <dd className="font-mono">
            {commit.parent === null ? "Nothing, this is the first" : `#${commit.parent}`}
          </dd>
        </dl>
        <div className="flex flex-wrap gap-2">
          <Button
            size="sm"
            onClick={() =>
              openDialog({
                kind: "create-branch",
                projectId: branch.projectId,
                parentId: branch.id,
                commit,
              })
            }
          >
            <GitBranchPlusIcon />
            Branch from here
          </Button>
          {/* Point-in-time recovery follows the root branch. At the newest commit it is already. */}
          {branch.isRoot && !isNewest ? (
            <PanelBoundary fallback={null} className="p-0">
              <RestoreButton commit={commit} branch={branch} />
            </PanelBoundary>
          ) : null}
        </div>
        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between">
            <h4 className="text-muted-foreground">Read the data as it was here</h4>
            <CopyButton value={sql} label="query" className="size-6" />
          </div>
          <pre className="rounded-md border bg-background px-3 py-2 font-mono leading-relaxed break-words whitespace-pre-wrap">
            {sql}
          </pre>
          <Button
            variant="outline"
            size="sm"
            className="self-start"
            onClick={() => {
              draftSql(branch.id, query, { asOf: commit });
              navigate("?tab=sql");
            }}
          >
            <SquareTerminalIcon />
            Open in SQL editor
          </Button>
        </div>
      </div>
    </aside>
  );
}

/** Restoring takes a time, so it is only offered when that time leads to exactly this commit. */
function RestoreButton({
  commit,
  branch,
}: {
  commit: HistoryCommit;
  branch: BranchView["branch"];
}) {
  const openDialog = useOpenDialog();
  const { pitrEnabled, pitrEarliestAt } = api.backups.status.useQuery({
    projectId: branch.projectId,
  });
  const { point } = api.branches.recoveryPoint.useQuery({ branchId: branch.id, at: commit.at });
  const canRestore =
    pitrEnabled &&
    pitrEarliestAt !== null &&
    Date.parse(commit.at) >= Date.parse(pitrEarliestAt) &&
    point?.id === commit.id;
  if (!canRestore) return null;
  return (
    <Button
      variant="outline"
      size="sm"
      onClick={() =>
        openDialog({
          kind: "restore-in-place",
          source: {
            kind: "pitr",
            projectId: branch.projectId,
            targetTime: commit.at,
            commitId: commit.id,
          },
        })
      }
    >
      <HistoryIcon />
      Restore {branch.slug}
    </Button>
  );
}
