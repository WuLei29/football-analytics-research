"use client";

/**
 * NetworkFlows — screen 02's passing block: the pass network or the passing
 * flows, on the same vertical pitch, behind one two-pill switch.
 *
 * Renders: the block heading and caption (they change with the mode), the
 * switch, then `PassNetwork` (who combines with whom) or `PassFlows` (where
 * the ball goes between zones, whoever passes it). Flows add a note under the
 * pitch: how many open-play passes, how many stayed in their zone, what was
 * left out. An empty flow set still draws the pitch, with `flowsEmpty`.
 * Props: `network`, `flows` (the match file's blocks), `headingId`.
 * Data:  `matches/{match_id}.json` -> `network` and `flows` (WEB_DATA §7.1).
 *
 * One switch rather than a second panel: the two answer the same question
 * (how does the team circulate the ball) from two sides, and the comparison
 * only works if they sit in the same box at the same size. The pills are
 * MatchMap's type pills, the panel's existing control.
 */

import { useState } from "react";

import type { MatchFlows, MatchNetwork } from "@/lib/data/types";
import { matchPage as copy } from "@/lib/labels";
import { PassFlows } from "@/components/viz/PassFlows";
import { PassNetwork } from "@/components/viz/PassNetwork";

type Mode = "network" | "flows";

export function NetworkFlows({
  network,
  flows,
  headingId,
}: {
  network: MatchNetwork;
  flows: MatchFlows;
  headingId: string;
}) {
  const [mode, setMode] = useState<Mode>("network");
  const heading = mode === "network" ? copy.networkHeading : copy.flowsHeading;

  return (
    <>
      <h2 id={headingId} className="text-[22px] font-semibold tracking-[-0.02em]">
        {heading}
      </h2>
      <p className="mt-1 text-[14px] text-slate">
        {mode === "network" ? copy.networkCaption(network.min_combinations) : copy.flowsCaption(flows.min_passes)}
      </p>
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
      <div className="mx-auto mt-5 max-w-[320px]">
        {mode === "network" ? (
          <PassNetwork nodes={network.nodes} edges={network.edges} title={heading} />
        ) : (
          <PassFlows edges={flows.edges} origins={flows.origins} minPasses={flows.min_passes} title={heading} />
        )}
      </div>
      {mode === "flows" && (
        <p className="mt-3 text-[13px] text-slate">
          {flows.edges.length === 0
            ? copy.flowsEmpty(flows.min_passes)
            : copy.flowsNote(flows.open_play_passes, flows.same_zone)}
        </p>
      )}
    </>
  );
}
