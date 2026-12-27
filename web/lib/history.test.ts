import { afterEach, expect, setSystemTime, test } from "bun:test";
import { commitClock, dayLabel, distanceTo, groupClock, newsSince } from "./history";

afterEach(() => setSystemTime());

const digits = (text: string) => text.match(/\d+/g)?.map(Number);

test("a list is up to date until the branch moves", () => {
  expect(newsSince(7, { commit: 7, newer: 0 })).toBeNull();
  expect(newsSince(7, { commit: 8, newer: 1 })).toBe("1 new commit");
  expect(newsSince(7, { commit: 60_007, newer: 60_000 })).toBe("60,000 new commits");
  // Commit ids are shared by all branches, so the count is not the difference between them.
  expect(newsSince(7, { commit: 90, newer: 2 })).toBe("2 new commits");
  expect(newsSince(7, { commit: 3, newer: 0 })).toBe("The branch was reset");
});

test("the distance to a saved point says when it is not the time that was asked for", () => {
  const at = "2026-12-27T14:03:12.345Z";
  expect(distanceTo(at, at)).toBe("exactly then");
  expect(distanceTo(at, "2026-12-27T14:03:12.350Z")).toBe("5 ms earlier");
  expect(distanceTo(at, "2026-12-27T14:03:14.345Z")).toBe("2s earlier");
  expect(distanceTo(at, "2026-12-27T15:23:12.345Z")).toBe("1h 20m earlier");
});

test("times are on the clock of the chosen zone", () => {
  const at = "2026-12-27T23:03:12.045Z";
  expect(digits(commitClock(at, "UTC"))?.slice(1)).toEqual([3, 12, 45]);
  expect(groupClock(at, "minute", "UTC")).not.toContain("–");
  // An hour that starts at the half hour there.
  const [from, to] = groupClock("2026-12-27T23:00:00Z", "hour", "Asia/Kolkata").split(" – ");
  expect([digits(from ?? "")?.[1], digits(to ?? "")?.[1]]).toEqual([30, 30]);
  expect(dayLabel(at, "UTC")).toContain("27");
  expect(dayLabel(at, "Asia/Tokyo")).toContain("28");
});

test("a day in another year has the year", () => {
  setSystemTime(new Date("2027-01-02T00:00:00Z"));
  expect(dayLabel("2026-12-31T12:00:00Z", "UTC")).toContain("2026");
  expect(dayLabel("2027-01-01T12:00:00Z", "UTC")).not.toContain("2027");
});
