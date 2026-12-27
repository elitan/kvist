import { useState } from "react";
import { ChevronRightIcon } from "lucide-react";
import type { Change, RowSample, TableDiff } from "northstack";
import { cellsOf, changedRows, placeOf, type Cell, type Counts } from "@/lib/branch-diff";
import { formatCount, plural } from "@/lib/format";
import { cn } from "@/lib/utils";
import { NullValue } from "./result-grid";

const SIGN = { added: "+", removed: "−", modified: "~" } as const;
const SIGN_LABEL = { added: "Added", removed: "Removed", modified: "Changed" } as const;
const SIGN_TONE = { added: "text-live", removed: "text-destructive", modified: "text-warn" } as const;
const ROW_TONE = { added: "bg-live/[0.07]", removed: "bg-destructive/[0.07]", modified: "" } as const;

/** `+1 −1 ~2`. Zero counts are left out. */
export function ChangeCounts({ added, removed, modified }: Counts) {
  const counts = { added, removed, modified };
  if (added + removed + modified === 0) return null;
  return (
    <span className="inline-flex gap-2 font-mono text-xs tabular-nums">
      {(["added", "removed", "modified"] as const).map((kind) =>
        counts[kind] > 0 ? (
          <span key={kind} className={SIGN_TONE[kind]} title={`${SIGN_LABEL[kind]} rows`}>
            <span className="sr-only">{SIGN_LABEL[kind]} </span>
            <span aria-hidden="true">{SIGN[kind]}</span>
            {formatCount(counts[kind])}
          </span>
        ) : null,
      )}
    </span>
  );
}

export function TableDiffs({ tables }: { tables: TableDiff[] }) {
  return (
    <div className="divide-y">
      {tables.map((table) => (
        <TableChanges key={`${table.database}/${table.name}`} table={table} />
      ))}
    </div>
  );
}

function TableChanges({ table }: { table: TableDiff }) {
  const [open, setOpen] = useState(true);
  const unseen = changedRows(table) - table.samples.length;
  return (
    <section>
      <h3>
        <button
          type="button"
          aria-expanded={open}
          onClick={() => setOpen(!open)}
          className="flex min-h-10 w-full flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2 text-left outline-none hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
        >
          <ChevronRightIcon
            aria-hidden="true"
            className={cn("size-3.5 text-muted-foreground transition-transform", open && "rotate-90")}
          />
          <span className="font-mono text-[0.8125rem] font-medium break-all">
            {table.name}
            {placeOf(table.database)}
          </span>
          <ChangeCounts {...table} />
          {table.truncated ? <span className="text-xs text-warn">and more, not counted</span> : null}
        </button>
      </h3>
      {open ? (
        <div className="pb-3">
          {table.notCompared.length > 0 ? (
            <p className="px-4 pb-1.5 pl-11 text-xs text-muted-foreground">
              New columns with a default like now() are not compared:{" "}
              <span className="font-mono">{table.notCompared.join(", ")}</span>
            </p>
          ) : null}
          <ul className="font-mono text-xs leading-5">
            {table.samples.map((row, i) => (
              <RowLine key={i} row={row} />
            ))}
          </ul>
          {unseen > 0 ? (
            <p className="px-4 pt-1.5 pl-11 text-xs text-muted-foreground">
              and {plural(unseen, "more row", "more rows")}
            </p>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}

function RowLine({ row }: { row: RowSample }) {
  return (
    <li className={cn("flex gap-3 px-4 py-1", ROW_TONE[row.change])}>
      <span className={cn("w-4 shrink-0 text-center select-none", SIGN_TONE[row.change])}>
        <span className="sr-only">{SIGN_LABEL[row.change]}</span>
        <span aria-hidden="true">{SIGN[row.change]}</span>
      </span>
      <span className="flex min-w-0 flex-wrap gap-x-4">
        {cellsOf(row).map((cell) => (
          <Field key={cell.name} cell={cell} change={row.change} />
        ))}
      </span>
    </li>
  );
}

function Field({ cell: { name, before, after }, change }: { cell: Cell; change: Change }) {
  const isChanged = change === "modified" && before !== after;
  return (
    <span className="min-w-0 break-words">
      <span className="text-muted-foreground">{name} </span>
      {isChanged ? (
        <>
          <span className="text-destructive">
            <Value value={before} />
          </span>
          <span className="text-muted-foreground">
            <span className="sr-only"> became </span>
            <span aria-hidden="true"> → </span>
          </span>
          <span className="text-live">
            <Value value={after} />
          </span>
        </>
      ) : (
        <Value value={after === undefined ? before : after} />
      )}
    </span>
  );
}

function Value({ value }: { value: string | null | undefined }) {
  // The column is new or gone.
  if (value === undefined) return <span className="opacity-60">nothing</span>;
  if (value === null) return <NullValue />;
  if (value === "") return <span className="opacity-60">''</span>;
  return value;
}
