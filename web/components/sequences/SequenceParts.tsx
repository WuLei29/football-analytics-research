"use client";

/**
 * SequenceParts — the two halves of a Pizarra sequence block, shared by the
 * match page (`components/match/MatchSequences`) and the player page
 * (`components/player/PlayerSequences`).
 *
 * Renders: `ChainCard`, one chain on a white card: its name, when it began
 * and how it ended, `SequenceDetail` large, the marks key, five light
 * numbers and its actions in words; `SequenceList`, the chains as a
 * scrolling column of buttons, the selected one on spot in team ink, each
 * row with its clock (and its match on the player page) and the value of
 * the metric it is sorted by. `MetricSwitch`, the xT / Peligro pills.
 * Props: a `SequenceEntry` (`lib/data/sequences.ts`) per chain; the player
 *        page adds `focusPlayerId` / `focusName` so his nodes are drawn in
 *        spot-line light blue and named in the key.
 *        An entry with `danger_pct` (the player page) also says how much of
 *        La Liga's plays its danger beats, whichever way the list is sorted.
 * Data:  `matches/{match_id}.json` -> `sequences[]` (md/WEB_DATA.md §7.3).
 *
 * Pizarra (24 Oct 2026) redraw of the handoff's `SequenceBrowser` +
 * `SequenceLegend`: same layout (the chain large, the list on the right),
 * no mono labels, no ruled rows, no gold. Since 2 Nov 2026 (author's review)
 * `SequenceDetail` gets `describe`: every action shows a hover card (what,
 * when, who, outcome, metres gained, xG; how the chain began on the first and
 * how it ended on the last) and is a keyboard-reachable button. The actions
 * stay listed in words below too.
 *
 * Since 6 Dec 2026 the title is the tipo de jugada of the chain's PLAY
 * (`gold.plays.play_type`, md/GOLD_PLAYS.md), and a chain that continues a
 * play (a rebound, a second ball) says "Segunda jugada" in its meta line and
 * in its list row.
 */

import type { ReactNode, Ref } from "react";

import { dec, orEmpty, pct } from "@/lib/format";
import {
  matchExplorer as copy,
  metricDefinitions,
  player,
  sequenceActionType,
  sequenceEnding,
  sequenceHover,
  sequenceKind,
  sequencePhase,
  sequenceRival,
  sequenceTrigger,
  viz,
  type SequenceMetric,
} from "@/lib/labels";

import type { SequenceEntry } from "@/lib/data/sequences";
import { gapBefore } from "@/lib/viz/chain";
import { SequenceDetail, type ActionRole, type ActionTooltip, type SequenceAction } from "@/components/viz/SequenceDetail";

export const clockOf = (minute: number | null | undefined, second: number | null | undefined) =>
  minute == null ? null : `${minute}'${String(second ?? 0).padStart(2, "0")}"`;

export const chainName = (seq: SequenceEntry) => (seq.kind ? sequenceKind(seq.kind) : sequencePhase(seq.primary_phase));

/** A chain's figure: xT as it is, danger as the percentage it means. */
const metricValue = (metric: SequenceMetric, value: number | null) =>
  orEmpty(value, (v) => (metric === "xt" ? dec(v, 3) : pct(100 * v)));

/** "Más peligro que el 99% de las jugadas de LaLiga". Whole numbers, floored,
    until the top 1%, where the decimal is the news. */
const dangerLine = (seq: SequenceEntry): string | null =>
  seq.danger_pct == null ? null : player.dangerVersus(pct(seq.danger_pct >= 99 ? seq.danger_pct : Math.floor(seq.danger_pct), seq.danger_pct >= 99 ? 1 : 0));

/** The list's order: best first, a chain without the figure last. */
export const byMetric = (metric: SequenceMetric) => (a: SequenceEntry, b: SequenceEntry) =>
  (b[metric] ?? -Infinity) - (a[metric] ?? -Infinity) || 0;

/** The xT / Peligro pills, pressed one team-filled, in a spot-deep track. */
export function MetricSwitch({ value, onChange }: { value: SequenceMetric; onChange: (m: SequenceMetric) => void }) {
  return (
    <div role="group" aria-label={copy.sortLabel} className="flex gap-1 rounded-full bg-spot-deep/60 p-1">
      {(["danger", "xt"] as const).map((m) => (
        <button
          key={m}
          type="button"
          aria-pressed={value === m}
          title={metricDefinitions[m].short}
          onClick={() => onChange(m)}
          className={`rounded-full px-4 py-2 text-[14px] font-semibold transition-colors ${
            value === m ? "bg-team text-white" : "text-team hover:bg-spot-deep"
          }`}
        >
          {metricDefinitions[m].abbr}
        </button>
      ))}
    </div>
  );
}

export function ChainCard({
  chain,
  focusPlayerId,
  focusName,
  top,
}: {
  chain: SequenceEntry;
  focusPlayerId?: number;
  focusName?: string;
  /** Drawn above the heading: the player page's "opened from the map" bar. */
  top?: ReactNode;
}) {
  const panel = viz.sequencePanel;
  const meta = copy.chainMeta(clockOf(chain.start_minute, chain.start_second) ?? "", sequenceEnding(chain.outcome, chain.end_action));
  return (
    <div className="rounded-row bg-white p-4 sm:p-6">
      {top}
      <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{chainName(chain)}</h3>
      <p className="text-[14px] text-slate">
        {[chain.context, meta, chain.second_play ? copy.secondPlay : null].filter(Boolean).join(" · ")}
      </p>

      <div className="mt-4">
        <SequenceDetail
          key={chain.sequence_id}
          actions={chain.actions}
          title={copy.chainPitch}
          hint={sequenceHover.hint}
          describe={(a, role, i) => describeAction(chain, a, role, i)}
          focusPlayerId={focusPlayerId}
        />
      </div>

      <ChainKey chain={chain} focusName={focusName} />

      <dl className="mt-4 grid grid-cols-2 gap-x-4 gap-y-2 min-[420px]:grid-cols-3 sm:grid-cols-5">
        {[
          [panel.trigger, chain.start_kind ? sequenceTrigger(chain.start_kind) : "—"],
          [panel.duration, `${dec(chain.duration_s, 1)} s`],
          [panel.events, String(chain.event_count)],
          [panel.xt, metricValue("xt", chain.xt)],
          [panel.danger, metricValue("danger", chain.danger)],
        ].map(([k, v]) => (
          <div key={k} className="min-w-0">
            <dt className="text-[13px] text-slate">{k}</dt>
            <dd className="text-[20px] leading-tight font-light break-words tabular-nums">{v}</dd>
          </div>
        ))}
      </dl>
      {dangerLine(chain) && <p className="mt-2 text-[14px] text-slate">{dangerLine(chain)}</p>}

      <details className="mt-4">
        <summary className="cursor-pointer rounded-full text-[14px] font-semibold text-team">
          {copy.chainActions(chain.actions.length)}
        </summary>
        <ol className="mt-2 list-decimal space-y-0.5 pl-5 text-[14px] marker:text-slate">
          {chain.actions.map((a, i) => (
            <li key={i}>
              {[
                copy.chainActionLine(
                  clockOf(a.minute, a.second),
                  sequenceActionType(a.type),
                  a.surname ? (a.shirt_number !== null ? `${a.surname} (${a.shirt_number})` : a.surname) : null,
                ),
                ...actionNotes(chain, a, i),
              ].join(" · ")}
            </li>
          ))}
        </ol>
      </details>
    </div>
  );
}

/** Kinds whose line has a length worth stating. */
const TRAVEL_KINDS = new Set(["pass", "cross", "carry"]);
/** Kinds whose success or failure is the point of the action. */
const OUTCOME_KINDS = new Set(["pass", "cross", "carry", "take_on"]);

/** What explains an action from outside it: the offside, the opponent, the stretch before it. */
function actionNotes(chain: SequenceEntry, a: SequenceAction, i: number): string[] {
  const gap = gapBefore(chain.actions, i);
  return [
    ...(a.offside ? [sequenceHover.offside(a.offside)] : []),
    ...(a.rivals ?? []).map((rival) => sequenceRival(rival.type, rival.surname)),
    ...(gap ? [sequenceHover.gap(dec(gap.metres, 0), gap.loose)] : []),
  ];
}

/** One action's hover card on the chain pitch. */
function describeAction(chain: SequenceEntry, a: SequenceAction, role: ActionRole, i: number): ActionTooltip {
  const H = sequenceHover;
  const lines: string[] = [];
  if (a.surname) lines.push(a.shirt_number !== null ? `${a.surname} (${a.shirt_number})` : a.surname);
  const detail: string[] = [];
  if (OUTCOME_KINDS.has(a.kind) && !a.offside) detail.push(a.outcome === "success" ? H.success : H.fail);
  if (TRAVEL_KINDS.has(a.kind) && a.end_x != null && !a.offside) {
    const dx = a.end_x - a.x;
    if (Math.abs(dx) >= 1) detail.push(H.forward(dec(Math.abs(dx), 0), dx > 0));
  }
  if (a.kind === "shot" && a.xg != null) detail.push(H.xg(dec(a.xg, 2)));
  if (detail.length) lines.push(detail.join(" · "));
  lines.push(...actionNotes(chain, a, i));
  if (role === "start" && chain.start_kind) lines.push(H.start(sequenceTrigger(chain.start_kind)));
  if (role === "end" && !a.offside) lines.push(H.end(sequenceEnding(chain.outcome, chain.end_action)));
  lines.push(H.step(i + 1, chain.actions.length));
  return { title: H.title(sequenceActionType(a.type), clockOf(a.minute, a.second)), lines };
}

/**
 * The marks of `SequenceDetail`, in its Pizarra colours:
 * the handoff `SequenceLegend` vocabulary, drawn as real marks.
 */
function ChainKey({ chain, focusName }: { chain: SequenceEntry; focusName?: string }) {
  const L = viz.legend;
  const gaps = chain.actions.map((_, i) => gapBefore(chain.actions, i)).filter((g) => g !== null);
  const gapWords = [gaps.some((g) => g.loose) && L.looseBall, gaps.some((g) => !g.loose) && L.unlogged].filter(Boolean);
  const sw = (child: ReactNode, w = 14) => (
    <svg viewBox={`0 0 ${w} 12`} width={w} height="12" aria-hidden="true" className="mr-1.5 inline-block shrink-0">
      {child}
    </svg>
  );
  const line = (dash?: string, color = "var(--color-slate)") =>
    sw(<line x1="1" y1="6" x2="21" y2="6" stroke={color} strokeWidth="1.6" strokeLinecap="round" strokeDasharray={dash} />, 22);
  const items: [ReactNode, string][] = [
    ...(focusName
      ? [[sw(<circle cx="6" cy="6" r="4.5" fill="var(--color-spot-line)" stroke="var(--color-spot-line)" />), focusName] as [ReactNode, string]]
      : []),
    [sw(<circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--color-team)" strokeWidth="1.2" />), L.sequenceStart],
    [sw(<rect x="3" y="3" width="6" height="6" transform="rotate(45 6 6)" fill="var(--color-team)" />), L.sequenceRegain],
    [sw(<circle cx="6" cy="6" r="4.5" fill="var(--color-team)" />), L.finisher],
    [line(), L.pass],
    // As the pitch draws them: a carry in short dashes, a clearance in long ones.
    [line("2.4 3.8"), L.carry],
    [line("7 5.5"), L.clearance],
    [sw(<path d="M1 10 Q11 0 21 8" fill="none" stroke="var(--color-slate)" strokeWidth="1.6" strokeLinecap="round" />, 22), L.cross],
    [line(undefined, "var(--color-team)"), L.shot],
    // Only when this chain has one: most do not.
    ...(chain.actions.some((a) => a.type === "offside_pass")
      ? [[sw(<path d="M4 11 V1 L11 3.8 L4 6.6" fill="var(--color-team)" stroke="var(--color-team)" strokeWidth="1.2" strokeLinejoin="round" />), L.offside] as [ReactNode, string]]
      : []),
    ...(gapWords.length
      ? [[sw(<line x1="1.5" y1="6" x2="21" y2="6" stroke="var(--color-slate)" strokeOpacity="0.55" strokeWidth="2" strokeLinecap="round" strokeDasharray="0.1 6" />, 22), gapWords.join(" / ")] as [ReactNode, string]]
      : []),
  ];
  return (
    <ul className="mt-3 flex flex-wrap gap-x-4 gap-y-1 text-[13px] text-slate">
      {items.map(([mark, text]) => (
        <li key={text} className="flex items-center">
          {mark}
          {text}
        </li>
      ))}
    </ul>
  );
}

export interface ListRow {
  key: string;
  seq: SequenceEntry;
}

export function SequenceList({
  rows,
  selectedKey,
  onSelect,
  metric,
  count,
  listRef,
}: {
  rows: ListRow[];
  selectedKey: string | null;
  onSelect: (key: string) => void;
  metric: SequenceMetric;
  /** The number beside the heading, when it is not `rows.length`. */
  count?: number;
  listRef?: Ref<HTMLUListElement>;
}) {
  const M = metricDefinitions[metric].inText;
  return (
    <div className="flex min-h-0 flex-col rounded-row bg-white p-3 sm:p-4">
      <div className="flex items-baseline justify-between gap-2 px-2">
        <h3 className="text-[18px] font-semibold tracking-[-0.01em]">{copy.listHeading}</h3>
        <span className="text-[14px] text-slate">{viz.sequenceList.count(count ?? rows.length)}</span>
      </div>
      <ul ref={listRef} className="relative mt-2 flex max-h-[560px] flex-col gap-1 overflow-y-auto pr-1 lg:max-h-[640px]">
        {rows.map(({ key, seq }) => {
          const on = key === selectedKey;
          const clock = clockOf(seq.start_minute, seq.start_second);
          return (
            <li key={key}>
              <button
                type="button"
                aria-pressed={on}
                onClick={() => onSelect(key)}
                className={`grid w-full grid-cols-[minmax(0,1fr)_auto] items-baseline gap-x-3 rounded-[12px] px-3 py-2 text-left transition-colors ${
                  on ? "bg-spot" : "hover:bg-panel"
                }`}
              >
                <span className={`truncate text-[15px] font-semibold ${on ? "text-team" : ""}`}>{chainName(seq)}</span>
                <span className="text-[14px] whitespace-nowrap text-slate tabular-nums">
                  {seq.context ? `${seq.context} · ${clock}` : clock}
                </span>
                <span className="truncate text-[13px] text-slate">
                  {seq.second_play ? `${copy.secondPlay} · ` : ""}
                  {sequenceEnding(seq.outcome, seq.end_action)} ·{" "}
                  {viz.sequenceList.summary(String(seq.event_count), dec(seq.duration_s, 1))}
                </span>
                <span className="text-[13px] font-medium text-team tabular-nums">
                  {copy.rowValue(M, metricValue(metric, seq[metric]))}
                </span>
                {dangerLine(seq) && <span className="col-span-2 text-[13px] text-slate">{dangerLine(seq)}</span>}
              </button>
            </li>
          );
        })}
      </ul>
    </div>
  );
}
