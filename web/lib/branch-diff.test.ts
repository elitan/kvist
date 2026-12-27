import { expect, test } from "bun:test";
import type { BranchDiff, SchemaChange } from "northstack";
import { cellsOf, changedObjects, diffText, toHunks, toSplitRows, type DiffLine } from "./branch-diff";

const change = (name: string, diff: string[], database = "postgres"): SchemaChange => ({
  database,
  kind: "table",
  name,
  change: "modified",
  diff: diff.join("\n"),
});
const diffOf = (schema: SchemaChange[], tables: BranchDiff["tables"] = []): BranchDiff => ({
  branch: "dev",
  base: "main",
  branchCommit: 2,
  baseCommit: 1,
  identical: false,
  truncated: false,
  schema,
  tables,
});

test("a schema diff shows only what changed", () => {
  expect(toHunks([])).toEqual({ hunks: [], added: 0, removed: 0 });
  const lines = Array.from({ length: 30 }, (_, i) => ` line ${i + 1}`);
  lines[14] = "-old";
  const { hunks, added, removed } = toHunks([change("t", lines), change("u", ["+a", "+"], "shop")]);
  expect([added, removed]).toEqual([2, 1]);
  expect(hunks.map((hunk) => hunk.header)).toEqual([
    "@@ -12,7 +12,6 @@ table t",
    "@@ -0,0 +1,2 @@ table u in shop",
  ]);
  expect(hunks[0]!.lines.map((line) => line.targetLine)).toEqual([12, 13, 14, null, 15, 16, 17]);
  expect(diffText(diffOf([]), hunks.slice(1))).toBe(
    "--- main\n+++ dev\n@@ -0,0 +1,2 @@ table u in shop\n+a\n+\n",
  );
});

test("a side-by-side diff lines up what replaced what", () => {
  const line = (kind: string, content: string) => ({ kind, content }) as DiffLine;
  const lines = [
    line("context", "a"),
    line("removed", "b"),
    line("removed", "c"),
    line("added", "B"),
    line("context", "d"),
    line("added", "e"),
  ];
  const rows = toSplitRows(lines).map((r) => [r.base?.content ?? null, r.target?.content ?? null]);
  expect(rows).toEqual([
    ["a", "a"],
    ["b", "B"],
    ["c", null],
    ["d", "d"],
    [null, "e"],
  ]);
  // A new table above a changed one must not take its place.
  const moved = toSplitRows([
    line("removed", "users(id:int4)"),
    line("added", "CREATE TABLE orders(id:int4);"),
    line("added", "users(id:int8)"),
  ]);
  expect(moved.map((r) => [r.base?.content ?? null, r.target?.content ?? null])).toEqual([
    [null, "CREATE TABLE orders(id:int4);"],
    ["users(id:int4)", "users(id:int8)"],
  ]);
  expect(toSplitRows([])).toEqual([]);
});

test("the cells of a row tell NULL from a column that is not there", () => {
  const row = { change: "modified" as const, before: { id: "1", v: null }, after: { id: "1", w: "x" } };
  expect(cellsOf(row)).toEqual([
    { name: "id", before: "1", after: "1" },
    { name: "v", before: null, after: undefined },
    { name: "w", before: undefined, after: "x" },
  ]);
  const odd = JSON.parse('{"__proto__":"p","constructor":"c"}') as Record<string, string>;
  expect(cellsOf({ change: "added", before: null, after: odd }).map((cell) => cell.after)).toEqual([
    "p",
    "c",
  ]);
});

test("the rows of a table are listed with its definition", () => {
  const rows = { added: 1, removed: 0, modified: 0, truncated: false, notCompared: [], samples: [] };
  const objects = changedObjects(
    diffOf(
      [change("t", ["+a"])],
      [
        { database: "postgres", name: "t", ...rows },
        { database: "shop", name: "t", ...rows },
      ],
    ),
  );
  expect(objects.map(({ name, definition, rows }) => [name, definition, rows?.added])).toEqual([
    ["t", "changed table", 1],
    ["t in shop", undefined, 1],
  ]);
});
