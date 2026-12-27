import { expect, test } from "bun:test";
import type { BranchView } from "northstack";
import { flattenTree, withAncestors } from "./tree";

const branch = (id: string, parentBranchId: string | null) =>
  ({ branch: { id, parentBranchId } }) as BranchView;

test("the branch tree keeps branches whose parent is gone", () => {
  const branches = [branch("main", null), branch("a", "main"), branch("b", "a"), branch("lost", "gone")];
  const rows = flattenTree(branches).map((row) => [row.view.branch.id, row.depth, row.isLast]);
  expect(rows).toEqual([
    ["main", 0, false],
    ["a", 1, true],
    ["b", 2, true],
    ["lost", 0, true],
  ]);
  expect(flattenTree([])).toEqual([]);
});

test("a search keeps the way to each match", () => {
  const branches = [branch("main", null), branch("a", "main"), branch("b", "a"), branch("c", "main")];
  const found = withAncestors(branches, (view) => view.branch.id === "b");
  expect(found.branches.map((view) => view.branch.id)).toEqual(["main", "a", "b"]);
  expect([...found.matchIds]).toEqual(["b"]);
  // Branches that name each other as parent must not loop.
  const loop = [branch("x", "y"), branch("y", "x")];
  expect(withAncestors(loop, () => true).branches).toHaveLength(2);
});
