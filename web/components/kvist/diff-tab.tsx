import type { ReactNode } from "react";
import { ArrowLeftRightIcon } from "lucide-react";
import { api, navigate, type BranchDiff, type BranchListItem, type BranchView } from "northstack";
import { Button } from "@/components/ui/button";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import type { Counts } from "@/lib/branch-diff";
import { plural } from "@/lib/format";
import { ChangeCounts, TableDiffs } from "./data-diff";
import { PanelBoundary, SkeletonRows } from "./panel-boundary";
import { ResetButton } from "./reset-button";
import { SchemaDiff } from "./schema-diff";
import { Section } from "./section";
import { StatusDot } from "./status";
import { useAllBranches } from "./use-active-project";
import { useDiffSync } from "./use-native-engine";

function diffSearch(base: string): string {
  return `?${new URLSearchParams({ tab: "diff", base })}`;
}

/** What this branch changed next to another one: `+` is new here, `-` is only in the other. */
export function DiffTab({ view, baseId }: { view: BranchView; baseId?: string }) {
  const { branch } = view;
  const others = useAllBranches().filter(
    (b) => b.branch.projectId === branch.projectId && b.branch.id !== branch.id,
  );
  const base =
    others.find((b) => b.branch.id === baseId) ??
    others.find((b) => b.branch.id === branch.parentBranchId) ??
    others.find((b) => b.branch.isRoot) ??
    others[0];

  if (!base) {
    return (
      <Section>
        <div className="p-6">
          <h2 className="text-sm font-medium">Nothing to compare with yet</h2>
          <p className="mt-1 max-w-prose text-sm text-muted-foreground">
            {branch.slug} is the only branch in this project. Branch from it, change something, and
            see the difference here.
          </p>
        </div>
      </Section>
    );
  }

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2 text-sm">
          <span className="truncate font-medium">{branch.name}</span>
          <span className="text-muted-foreground">compared with</span>
          <Select
            value={base.branch.id}
            onValueChange={(id) => navigate(diffSearch(id), { replace: true })}
          >
            <SelectTrigger size="sm" aria-label="Compare with" className="max-w-64 min-w-40">
              <SelectValue />
            </SelectTrigger>
            <SelectContent position="popper">
              {others.map((other) => (
                <SelectItem key={other.branch.id} value={other.branch.id}>
                  <StatusDot status={other.branch.status} />
                  {other.branch.name}
                  {other.branch.id === branch.parentBranchId ? (
                    <span className="text-xs text-muted-foreground">parent</span>
                  ) : null}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <Button variant="ghost" size="icon-sm" className="text-muted-foreground" asChild>
            <a
              href={`/branches/${base.branch.id}${diffSearch(branch.id)}`}
              aria-label={`Swap sides: compare ${base.branch.name} with ${branch.name}`}
              title="Swap sides"
            >
              <ArrowLeftRightIcon />
            </a>
          </Button>
        </div>
        {base.branch.id === branch.parentBranchId ? <ResetButton view={view} /> : null}
      </div>

      <PanelBoundary
        key={`${base.branch.id}-${branch.id}`}
        fallback={
          <Section>
            <SkeletonRows rows={10} />
          </Section>
        }
        className="rounded-lg border"
      >
        <Changes view={view} base={base} />
      </PanelBoundary>
    </div>
  );
}

function Changes({ view, base }: { view: BranchView; base: BranchListItem }) {
  // Writes from any client change the diff.
  useDiffSync(view.branch.projectId, view.branch, base.branch);
  const diff = api.branches.diff.useQuery({
    branchId: view.branch.id,
    baseBranchId: base.branch.id,
  });
  return (
    <>
      <DiffPart title="Schema">
        <SchemaDiff diff={diff} />
      </DiffPart>
      <DiffPart title="Data">
        <Section>
          <DataChanges diff={diff} />
        </Section>
      </DiffPart>
    </>
  );
}

function DiffPart({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="flex min-w-0 flex-col gap-2">
      <h2 className="flex min-h-8 items-center text-sm font-medium">{title}</h2>
      {children}
    </section>
  );
}

function DataChanges({ diff: { branch, base, tables } }: { diff: BranchDiff }) {
  if (tables.length === 0) {
    return (
      <div className="px-4 py-10 text-center">
        <h3 className="text-sm font-medium">No data differences</h3>
        <p className="mt-1 text-sm text-muted-foreground">
          {branch} and {base} hold the same rows.
        </p>
      </div>
    );
  }
  const sum = (kind: keyof Counts) => tables.reduce((total, table) => total + table[kind], 0);
  return (
    <>
      <p className="flex flex-wrap items-center gap-x-3 border-b px-4 py-3 text-sm">
        Rows of {plural(tables.length, "table")} differ
        <ChangeCounts added={sum("added")} removed={sum("removed")} modified={sum("modified")} />
      </p>
      <TableDiffs tables={tables} />
    </>
  );
}
