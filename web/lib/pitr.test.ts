import { describe, expect, test } from "bun:test";
import {
  formatPreservedNote,
  formatStoreStorage,
  formatTierPill,
  previewTiersForHours,
  tierForAge,
} from "./pitr";

describe("previewTiersForHours", () => {
  test("returns empty for off or invalid windows", () => {
    expect(previewTiersForHours(0)).toEqual([]);
    expect(previewTiersForHours(0.0001)).toEqual([]);
    expect(previewTiersForHours(-1)).toEqual([]);
    expect(previewTiersForHours(Number.NaN)).toEqual([]);
  });

  test("scales tiers cleanly for 1h, 24h, 7d, and 30d windows", () => {
    expect(previewTiersForHours(1).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 1h",
    ]);
    expect(previewTiersForHours(24).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 24h",
    ]);
    expect(previewTiersForHours(168).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 24h",
      "1 hr · 7d",
    ]);
    expect(previewTiersForHours(720).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 24h",
      "1 hr · 30d",
    ]);
  });

  test("handles custom non-preset windows honestly", () => {
    expect(previewTiersForHours(6).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 6h",
    ]);
    expect(previewTiersForHours(48).map(formatTierPill)).toEqual([
      "Every commit · 5m",
      "1 min · 24h",
      "1 hr · 2d",
    ]);
  });
});

describe("tierForAge", () => {
  const tiers = previewTiersForHours(168);

  test("picks the matching resolution tier for an age", () => {
    expect(tierForAge([], 60)).toBeUndefined();
    expect(formatTierPill(tierForAge(tiers, 0)!)).toBe("Every commit · 5m");
    expect(formatTierPill(tierForAge(tiers, 300)!)).toBe("Every commit · 5m");
    expect(formatTierPill(tierForAge(tiers, 301)!)).toBe("1 min · 24h");
    expect(formatTierPill(tierForAge(tiers, 86_400)!)).toBe("1 min · 24h");
    expect(formatTierPill(tierForAge(tiers, 86_401)!)).toBe("1 hr · 7d");
  });
});

test("formats preserved note and storage summary", () => {
  expect(formatPreservedNote(true, true)).toBe("DDL & snapshots kept");
  expect(formatPreservedNote(true, false)).toBe("DDL kept");
  expect(formatPreservedNote(false, true)).toBe("Snapshots kept");
  expect(formatPreservedNote(false, false)).toBeNull();
  expect(formatStoreStorage(65_536, 0)).toBe("64 kB on disk");
  expect(formatStoreStorage(65_536, 4096)).toBe("68 kB on disk (4.0 kB WAL)");
});
