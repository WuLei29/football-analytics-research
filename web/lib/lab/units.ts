/**
 * units.ts — how a lab metric is printed: its value and a difference of two.
 *
 * Out of `components/lab/LabParts.tsx` (29 Dec 2026) so the landing, a server
 * component, prints the lab's figures exactly as the lab does.
 */

import { dec, num, pct, signed } from "@/lib/format";

import type { Unit } from "./metrics";

export function fmt(unit: Unit, v: number | null): string {
  if (v === null || !Number.isFinite(v)) return "—";
  switch (unit) {
    case "dec1": return dec(v, 1);
    case "dec2": return dec(v, 2);
    case "sdec2": return signed(v, 2);
    case "pct": return pct(v, 1);
    case "sec": return `${dec(v, 1)} s`;
    case "m": return `${dec(v, 1)} m`;
    case "ms": return `${dec(v, 2)} m/s`;
    case "int": return num(v);
  }
}

export function fmtDelta(unit: Unit, d: number): string {
  const places = unit === "dec2" || unit === "sdec2" || unit === "ms" ? 2 : 1;
  const tail = unit === "pct" ? " pp" : unit === "sec" ? " s" : unit === "m" ? " m" : "";
  return `${signed(d, places)}${tail}`;
}
