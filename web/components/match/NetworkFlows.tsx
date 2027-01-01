"use client";

/**
 * NetworkFlows — screen 02's passing block: the pass network or the passing
 * flows, on the same vertical pitch, behind one two-pill switch.
 *
 * Renders: the block heading and its definition (they change with the mode), the
 * switch, then `PassNetwork` (who combines with whom) or `PassFlows` (where
 * the ball goes between zones, whoever passes it). The flows' definition also
 * says how many open-play passes there are and how many stayed in their zone. An empty flow set still draws the pitch, with `flowsEmpty`.
 * A second switch, Espanyol / rival (29 Dec 2026), holds for both modes, with
 * one scale for the two teams.
 * Props: `team`, `rival` (each side's `network` and `flows`), `names`,
 *        `headingId`.
 * Data:  `matches/{match_id}.json` -> `network`, `flows`, `rival.network`,
 *        `rival.flows` (WEB_DATA §7.1).
 *
 * One switch rather than a second panel: the two answer the same question
 * (how does the team circulate the ball) from two sides, and the comparison
 * only works if they sit in the same box at the same size. The pills are
 * MatchMap's type pills, the panel's existing control.
 */

import { useState } from "react";

import type { MatchFlows, MatchNetwork } from "@/lib/data/types";
import { matchPage as copy } from "@/lib/labels";
import { DefinedTerm } from "@/components/viz/DefinedTerm";
import { PassFlows } from "@/components/viz/PassFlows";
import { PassNetwork } from "@/components/viz/PassNetwork";

import { RivalInk, SideSwitch, type SideNames } from "./SideSwitch";

type Mode = "network" | "flows";

interface Side {
  network: MatchNetwork;
  flows: MatchFlows;
}

export function NetworkFlows({
  team,
  rival,
  names,
  headingId,
}: {
  team: Side;
  rival: Side;
  names: SideNames;
  headingId: string;
}) {
  const [mode, setMode] = useState<Mode>("network");
  const [showRival, setShowRival] = useState(false);
  const { network, flows } = showRival ? rival : team;
  const name = showRival ? names.rival : names.team;
  const both = [team, rival];
  const maxFlow = Math.max(flows.min_passes, ...both.flatMap((s) => s.flows.edges.map((e) => e.n)));
  const maxPair = Math.max(0, ...both.flatMap((s) => s.network.edges.map((e) => e.passes)));
  const maxTouches = Math.max(0, ...both.flatMap((s) => s.network.nodes.map((n) => n.touches)));
  const heading = mode === "network" ? copy.networkHeading : copy.flowsHeading;

  return (
    <>
      <h2 id={headingId} className="text-[22px] font-semibold tracking-[-0.02em]">
        <DefinedTerm label={heading}>
          {mode === "network" ? (
            copy.networkCaption(network.min_combinations, name)
          ) : (
            <>
              <span>{copy.flowsCaption(flows.min_passes, name)}</span>
              <span>{copy.flowsNote(flows.open_play_passes, flows.same_zone)}</span>
            </>
          )}
        </DefinedTerm>
      </h2>
      <div role="group" aria-label={copy.networkModesLabel} className="mt-4 flex flex-wrap gap-1.5">
        {(["network", "flows"] as const).map((m) => (
          <button
            key={m}
            type="button"
            aria-pressed={mode === m}
            onClick={() => setMode(m)}
            className={`rounded-full px-3 py-1.5 text-[13px] font-medium transition-colors ${
              mode === m ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"
            }`}
          >
            {copy.networkModes[m]}
          </button>
        ))}
      </div>
      <div className="mt-2">
        <SideSwitch rival={showRival} onChange={setShowRival} names={names} label={heading} />
      </div>
      <RivalInk on={showRival} className="mx-auto my-auto w-full max-w-[320px] pt-5">
        {mode === "network" ? (
          <PassNetwork
            key={String(showRival)}
            nodes={network.nodes}
            edges={network.edges}
            maxTouches={maxTouches}
            maxPasses={maxPair}
            title={`${heading}: ${name}`}
          />
        ) : (
          <PassFlows
            key={String(showRival)}
            edges={flows.edges}
            origins={flows.origins}
            minPasses={flows.min_passes}
            maxPasses={maxFlow}
            arrow={showRival ? "viz-arrow-flow-rival" : undefined}
            title={`${heading}: ${name}`}
          />
        )}
      </RivalInk>
      {mode === "flows" && flows.edges.length === 0 && (
        <p className="mt-3 text-[13px] text-slate">{copy.flowsEmpty(flows.min_passes)}</p>
      )}
    </>
  );
}
