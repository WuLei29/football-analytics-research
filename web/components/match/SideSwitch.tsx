"use client";

/**
 * SideSwitch — Espanyol / rival, over a chart that draws one team.
 *
 * Renders: two pills, the pressed one team-filled (MatchMap's type pills);
 * `RivalInk` recolours what it wraps: every `--color-team` mark inside turns
 * the opponent's colour, which the page root sets from its club.
 * Props: `rival` (which side is shown), `onChange`, `names`, `label`.
 * Data:  none; the caller holds both teams' blocks (WEB_DATA §7.1, `rival`).
 *
 * The rival is drawn in its OWN attacking frame, so on both sides of the
 * switch the team shown attacks up; the captions say so.
 */

import type { CSSProperties, ReactNode } from "react";

import { matchPage as copy } from "@/lib/labels";

export interface SideNames {
  team: string;
  rival: string;
}

export function SideSwitch({ rival, onChange, names, label }: {
  rival: boolean;
  onChange: (rival: boolean) => void;
  names: SideNames;
  label: string;
}) {
  return (
    <div role="group" aria-label={copy.sideLabel(label)} className="flex flex-wrap gap-1.5">
      {[false, true].map((r) => (
        <button
          key={String(r)}
          type="button"
          aria-pressed={rival === r}
          onClick={() => onChange(r)}
          className={`rounded-full px-3 py-1.5 text-[13px] font-medium transition-colors ${
            rival === r ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"
          }`}
        >
          {r ? names.rival : names.team}
        </button>
      ))}
    </div>
  );
}

export function RivalInk({ on, className, children }: { on: boolean; className?: string; children: ReactNode }) {
  return (
    <div className={className} style={on ? ({ "--color-team": "var(--color-rival)" } as CSSProperties) : undefined}>
      {children}
    </div>
  );
}
