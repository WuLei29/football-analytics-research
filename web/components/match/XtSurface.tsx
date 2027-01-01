"use client";

/**
 * XtSurface — screen 02's xT surface, for Espanyol or for the rival.
 *
 * Renders: the heading (its definition opens from it), the `SideSwitch`, the 30-zone heat map
 * and its ramp.
 * Props: `team`, `rival` (each side's zones), `names`, `headingId`.
 * Data:  `matches/{match_id}.json` -> `xt_zones` and `rival.xt_zones`
 *        (md/WEB_DATA.md §7.1).
 *
 * One scale for both sides (the busiest zone of either), or the same shade
 * would mean a different amount on each side of the switch.
 */

import { useState } from "react";

import type { MatchXtZones } from "@/lib/data/types";
import { matchPage as copy, viz } from "@/lib/labels";
import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { ZoneHeatmap } from "@/components/viz/ZoneHeatmap";

import { RivalInk, SideSwitch, type SideNames } from "./SideSwitch";

export function XtSurface({ team, rival, names, headingId }: {
  team: MatchXtZones;
  rival: MatchXtZones;
  names: SideNames;
  headingId: string;
}) {
  const [showRival, setShowRival] = useState(false);
  const name = showRival ? names.rival : names.team;
  const max = Math.max(0, ...team.cells.map((c) => c.value), ...rival.cells.map((c) => c.value));

  return (
    <>
      <h2 id={headingId} className="text-[22px] font-semibold tracking-[-0.02em]">
        <DefinedTerm label={copy.xtHeading}>{copy.xtCaption(name)}</DefinedTerm>
      </h2>
      <div className="mt-4">
        <SideSwitch rival={showRival} onChange={setShowRival} names={names} label={copy.xtHeading} />
      </div>
      <RivalInk on={showRival} className="mx-auto my-auto w-full max-w-[320px] pt-5 lg:max-w-none">
        <ZoneHeatmap
          cells={(showRival ? rival : team).cells}
          max={max}
          orientation="vertical"
          title={`${copy.xtHeading}: ${name}`}
          showGrid
        />
        <div className="mt-4 flex items-center gap-3 text-[13px] text-slate" aria-hidden="true">
          <span>{viz.legend.low}</span>
          <span className="h-1.5 flex-1 rounded-full bg-[linear-gradient(90deg,var(--color-panel-deep),var(--color-team))]" />
          <span>{viz.legend.high}</span>
        </div>
      </RivalInk>
    </>
  );
}
