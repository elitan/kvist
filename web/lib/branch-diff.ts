import type { BranchDiff, RowSample, SchemaChange } from "northstack";

/** The base is the other branch, and the target the one whose changes these are. */
export type DiffLine = {
  kind: "context" | "added" | "removed";
  content: string;
  baseLine: number | null;
  targetLine: number | null;
};
export type Hunk = { header: string; lines: DiffLine[] };
export type HunkedDiff = { hunks: Hunk[]; added: number; removed: number };

/** Unchanged lines shown around each change, like git. */
const CONTEXT = 3;

/** ` in shop`, unless it is the database that everyone has. */
export function placeOf(database: string): string {
  return database === "postgres" ? "" : ` in ${database}`;
}

function linesOf({ diff }: SchemaChange): DiffLine[] {
  let base = 0;
  let target = 0;
  return diff.split("\n").map((line) => {
    const content = line.slice(1);
    if (line[0] === "-") {
      return { kind: "removed", content, baseLine: ++base, targetLine: null };
    }
    if (line[0] === "+") {
      return { kind: "added", content, baseLine: null, targetLine: ++target };
    }
    return { kind: "context", content, baseLine: ++base, targetLine: ++target };
  });
}

/** Cuts definitions down to the parts that changed. */
export function toHunks(changes: SchemaChange[]): HunkedDiff {
  const diff: HunkedDiff = { hunks: [], added: 0, removed: 0 };
  for (const change of changes) {
    const lines = linesOf(change);
    const ranges: Array<{ from: number; to: number }> = [];
    lines.forEach(({ kind }, i) => {
      if (kind === "context") return;
      diff[kind] += 1;
      const from = Math.max(0, i - CONTEXT);
      const to = Math.min(lines.length, i + CONTEXT + 1);
      const last = ranges.at(-1);
      if (last && from <= last.to) last.to = to;
      else ranges.push({ from, to });
    });
    const title = `${change.kind} ${change.name}${placeOf(change.database)}`;
    for (const { from, to } of ranges) {
      const part = lines.slice(from, to);
      const position = `@@ -${span(part, "baseLine")} +${span(part, "targetLine")} @@`;
      diff.hunks.push({ header: `${position} ${title}`, lines: part });
    }
  }
  return diff;
}

/** `12,7`: the first line and how many. */
function span(lines: DiffLine[], side: "baseLine" | "targetLine"): string {
  const inside = lines.flatMap((line) => line[side] ?? []);
  return `${inside[0] ?? 0},${inside.length}`;
}

/** One row of a side-by-side diff. A side is null where only the other one has a line. */
export type SplitRow = { base: DiffLine | null; target: DiffLine | null };

/** What a line of SQL is about: `users` for `CREATE TABLE users (`, `email` for `email text`. */
function subject(line: DiffLine): string | undefined {
  return line.content.match(/^\s*(?:[A-Z]+\s+)*([\w".]+)/)?.[1];
}

/** Puts removed lines next to the added ones that took their place, matched by name first. */
export function toSplitRows(lines: DiffLine[]): SplitRow[] {
  const rows: SplitRow[] = [];
  let removed: DiffLine[] = [];
  let added: DiffLine[] = [];
  function pairUp(base: DiffLine[], target: DiffLine[]) {
    for (let i = 0; i < Math.max(base.length, target.length); i++) {
      rows.push({ base: base[i] ?? null, target: target[i] ?? null });
    }
  }
  function flush() {
    // Lines without a match so far start here.
    let base = 0;
    let target = 0;
    removed.forEach((line, i) => {
      const name = subject(line);
      const match =
        name === undefined ? -1 : added.findIndex((a, j) => j >= target && subject(a) === name);
      if (match === -1) return;
      pairUp(removed.slice(base, i), added.slice(target, match));
      rows.push({ base: line, target: added[match] ?? null });
      base = i + 1;
      target = match + 1;
    });
    pairUp(removed.slice(base), added.slice(target));
    removed = [];
    added = [];
  }
  for (const line of lines) {
    if (line.kind === "removed") removed.push(line);
    else if (line.kind === "added") added.push(line);
    else {
      flush();
      rows.push({ base: line, target: line });
    }
  }
  flush();
  return rows;
}

const PREFIX = { added: "+", removed: "-", context: " " };

export function linePrefix(line: DiffLine): string {
  return PREFIX[line.kind];
}

/** Plain text, ready to paste into a pull request. */
export function diffText({ base, branch }: BranchDiff, hunks: Hunk[]): string {
  return [
    `--- ${base}`,
    `+++ ${branch}`,
    ...hunks.flatMap(({ header, lines }) => [
      header,
      ...lines.map((line) => linePrefix(line) + line.content),
    ]),
    "",
  ].join("\n");
}

export type Counts = { added: number; removed: number; modified: number };

export function changedRows({ added, removed, modified }: Counts): number {
  return added + removed + modified;
}

/** A value of a changed row. `null` is NULL, and `undefined` a column that is not there. */
export type Cell = { name: string; before?: string | null; after?: string | null };

export function cellsOf({ before, after }: RowSample): Cell[] {
  const [old, now] = [new Map(Object.entries(before ?? {})), new Map(Object.entries(after ?? {}))];
  const names = new Set([...old.keys(), ...now.keys()]);
  return [...names].map((name) => ({ name, before: old.get(name), after: now.get(name) }));
}

export type ChangedObject = {
  key: string;
  name: string;
  /** What happened to its definition, if anything. */
  definition?: string;
  rows?: Counts;
};

const DEFINITION = { added: "new", removed: "dropped", modified: "changed" } as const;

/** Everything that differs, with the rows of a table next to its definition. */
export function changedObjects({ schema, tables }: BranchDiff): ChangedObject[] {
  const objects = new Map<string, ChangedObject>();
  for (const { database, kind, name, change } of schema) {
    const key = JSON.stringify([database, kind, name]);
    objects.set(key, {
      key,
      name: name + placeOf(database),
      definition: `${DEFINITION[change]} ${kind}`,
    });
  }
  for (const table of tables) {
    const key = JSON.stringify([table.database, "table", table.name]);
    const name = table.name + placeOf(table.database);
    objects.set(key, { ...(objects.get(key) ?? { key, name }), rows: table });
  }
  return [...objects.values()];
}
