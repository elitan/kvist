import { momentsAt, offsetLabel, toWall } from "@/lib/timezone";
import { cn } from "@/lib/utils";

/** The other moment when the clock in `zone` shows the same as at `secs`, if there is one. */
export function twinOf(secs: number, zone: string): number | undefined {
  return Number.isNaN(secs) ? undefined : momentsAt(toWall(secs, zone), zone).find((t) => t !== secs);
}

/** When clocks go back, one hour happens twice. Offers the one that isn't in use. */
export function ClocksWentBack({
  secs,
  twin,
  zone,
  onUse,
  className,
}: {
  secs: number;
  twin: number | undefined;
  zone: string;
  onUse: (twin: number) => void;
  className?: string;
}) {
  if (twin === undefined) return null;
  return (
    <p className={cn("text-xs text-warn", className)}>
      Clocks went back, so this time happened twice.{" "}
      <button
        type="button"
        className="rounded-sm underline underline-offset-4 outline-none focus-visible:ring-[3px] focus-visible:ring-ring/50"
        onClick={() => onUse(twin)}
      >
        Use the {twin < secs ? "first" : "second"} one ({offsetLabel(twin, zone)})
      </button>
    </p>
  );
}
