"use client";

/**
 * GoalView — the goal, seen from the pitch: where a player's shots go, or
 * where the shots a goalkeeper faced came in.
 *
 * Renders: the kind pills (every shot, foot, head, first touch); the goal in
 * its real proportions (7.32 x 2.44 m), split into three equal thirds, with
 * one mark per shot; under each third the count ("3 de 8"), its percentage
 * and La Liga's; one line for the whole goal; a readout and the key.
 * Props: `marks` (no penalties, no blocked shots), `keeper`, `league`
 *        (La Liga's [goals, shots on target] per kind and third), `aside`
 *        (what is left out, in words), `at` (names the player's selection),
 *        `openedS` / `onOpen` as on the event map.
 * Data:  `players/{player_id}.json` -> `maps.shots`, `maps.goal` (WEB_DATA
 *        §9.y), Opta's goalmouth frame: posts at 45.2 and 54.8, bar at 38,
 *        high y the LEFT post for whoever shoots. This is the one place that
 *        turns it into metres.
 *
 * Built for few shots (30 Dec 2026, WEB_REVIEW_VF J2). No Espanyol player has
 * more than ten on target in one third, so a goal more or less moves a
 * percentage by ten points. Hence: three thirds and no high / low split
 * (across La Liga the sides go in twice as often as the centre; height adds
 * six points); the count before the percentage, no percentage under
 * MIN_FOR_SHARE shots, La Liga's beside it, and no verdict colour. The line
 * for the whole goal says how far above or below La Liga's rate in the same
 * thirds it is, in %, and only from SMALL shots (1 Jan 2027). That line is where a PS-xG figure goes when there is a model (J3).
 *
 * Marks follow the house grammar in one ink: filled when it came off. For a
 * shooter a goal is solid, a save half filled, the rest hollow, as on the
 * shot map; for a goalkeeper a save is solid and a goal conceded hollow. All
 * one size: xG says where the shot was taken, not where it went.
 */

import { useState, type ReactNode } from "react";

import { dec, num, pct } from "@/lib/format";
import { matchExplorer, player as copy, shotBodyPart, shotOutcome } from "@/lib/labels";
import type { FacedRow, GoalKind, GoalThirds, PlayerShot } from "@/lib/data/types";

import { HoverCard } from "../viz/HoverCard";
import { useMarkCursor } from "../viz/useMarkCursor";

export interface GoalMark {
  /** Opta's goalmouth pair. */
  y: number;
  z: number;
  result: "goal" | "saved" | "woodwork" | "off";
  /** 0 left, 1 centre, 2 right; null when not on target. */
  third: number | null;
  kind: "foot" | "first" | "head" | "other";
  title: string;
  line: string;
  s: number | null;
}

/** A player's shots as goal marks: no penalties, none of the blocked ones. */
export function shotMarks(
  shots: PlayerShot[],
  context: (s: PlayerShot) => string,
): { marks: GoalMark[]; aside: string[] } {
  const open = shots.filter((s) => s.play_pattern !== "penalty");
  const drawn = open.filter((s) => s.outcome !== "blocked" && s.goal_mouth_y !== null && s.goal_mouth_z !== null);
  const marks = drawn.map((s): GoalMark => {
    const foot = s.body_part === "right_foot" || s.body_part === "left_foot";
    const kind = s.body_part === "head" ? "head" : !foot ? "other" : s.first_time ? "first" : "foot";
    return {
      y: s.goal_mouth_y!,
      z: s.goal_mouth_z!,
      result: s.outcome === "goal" || s.outcome === "saved" || s.outcome === "woodwork" ? s.outcome : "off",
      third: s.third,
      kind,
      title: `${shotOutcome(s.outcome)} · ${dec(s.xg, 2)} xG`,
      line: [context(s), shotBodyPart(s.body_part).toLowerCase(), ...(kind === "first" ? [copy.goal.kinds.first.toLowerCase()] : [])].join(" · "),
      s: s.s,
    };
  });
  const penalties = shots.length - open.length;
  const blocked = open.length - drawn.length;
  const A = copy.goal.aside;
  return { marks, aside: [...(penalties ? [A.penalties(penalties)] : []), ...(blocked ? [A.blocked(blocked)] : [])] };
}

/**
 * What a goalkeeper faced. Opta logs a save now and then on a shot it calls
 * wide or blocked, so the drawn saves can fall short of the official total,
 * and an own goal is conceded without a shot: `aside` says how many.
 */
export function facedMarks(
  rows: FacedRow[],
  kinds: string[],
  official: { saves: number; conceded: number },
  context: (m: number, minute: number | null) => string,
): { marks: GoalMark[]; aside: string[] } {
  const G = copy.goal;
  const open = rows.filter((r) => kinds[r[4]] !== "penalty");
  const marks = open.map(([y, z, third, saved, k, m, minute, shooter]): GoalMark => {
    const kind = kinds[k] as GoalMark["kind"];
    return {
      y,
      z,
      third,
      kind,
      result: saved ? "saved" : "goal",
      title: G.faced(saved === 1),
      line: [context(m, minute), shooter, kind === "other" ? null : G.kinds[kind].toLowerCase()].filter(Boolean).join(" · "),
      s: null,
    };
  });
  const penalties = rows.length - open.length;
  const saves = official.saves - rows.filter((r) => r[3] === 1).length;
  const own = official.conceded - rows.filter((r) => r[3] === 0).length;
  return {
    marks,
    aside: [
      ...(penalties ? [G.aside.penalties(penalties)] : []),
      ...(own > 0 ? [G.aside.ownGoals(own)] : []),
      ...(saves > 0 ? [G.aside.saves(saves)] : []),
    ],
  };
}

const KINDS: GoalKind[] = ["all", "foot", "head", "first"];
const isKind = (m: GoalMark, k: GoalKind) =>
  k === "all" || m.kind === k || (k === "foot" && m.kind === "first");

/** Fewer shots than this in a third and a percentage says nothing. */
const MIN_FOR_SHARE = 5;
/** Under this many in all, the note about small numbers and no % against La Liga. */
const SMALL = 30;

/** The goal in metres, and Opta's units. */
const W = 7.32;
const H = 2.44;
const LEFT_POST = 54.8;
const M_PER_Y = W / (LEFT_POST - 45.2);
const M_PER_Z = H / 38;
const R = 0.09;

/** Metres outside the goal, shortened to fit the margin: half of it at 2 m.
    A shot 15 m wide keeps its place beyond one 5 m wide, and none pile up. */
const squash = (metres: number, margin: number) => ((margin - R * 1.6) * metres) / (metres + 2);

export function GoalView({
  marks,
  keeper,
  compact = false,
  league,
  aside,
  at,
  openedS = null,
  onOpen,
}: {
  marks: GoalMark[];
  keeper: boolean;
  /** On a phone the goal is a third of the size: bigger marks. */
  compact?: boolean;
  league: Record<GoalKind, GoalThirds>;
  aside: string[];
  at: string;
  openedS?: number | null;
  /** Absent where nothing can open (a goalkeeper, /demo). */
  onOpen?: (s: number) => void;
}) {
  const G = copy.goal;
  const [kind, setKind] = useState<GoalKind>("all");
  const shown = marks.filter((m) => isKind(m, kind));

  const { live, svgRef, handlers } = useMarkCursor({
    at: `${at}:${kind}`,
    count: shown.length,
    onOpen: (i) => {
      const s = shown[i]?.s ?? null;
      if (s !== null) onOpen?.(s);
    },
  });
  const hot = live.active !== null ? (shown[live.active] ?? null) : null;

  // The margin around the goal, in metres, for the wide shots; a goalkeeper has none.
  const SIDE = keeper ? 0.9 : 1.6;
  const r = compact ? 0.13 : R;
  const TOP = keeper ? 0.25 : 1.2;
  const box = { x: -SIDE, y: -TOP, w: W + 2 * SIDE, h: TOP + H + 0.35 };
  const place = (m: GoalMark) => {
    const x = (LEFT_POST - m.y) * M_PER_Y;
    const y = H - m.z * M_PER_Z;
    return {
      x: x < 0 ? -squash(-x, SIDE) : x > W ? W + squash(x - W, SIDE) : x,
      y: y < 0 ? -squash(-y, TOP) : y,
    };
  };

  // Goals for a shooter, saves for a goalkeeper, of the shots on target.
  const good = (m: GoalMark) => m.result === (keeper ? "saved" : "goal");
  const rate = ([goals, shots]: [number, number]) => (shots ? (keeper ? 1 - goals / shots : goals / shots) : 0);
  const thirds = [0, 1, 2].map((t) => {
    const rows = shown.filter((m) => m.third === t);
    return { n: rows.length, hits: rows.filter(good).length, league: rate(league[kind][t]) };
  });
  const total = thirds.reduce((a, t) => a + t.n, 0);
  const hits = thirds.reduce((a, t) => a + t.hits, 0);
  const expected = thirds.reduce((a, t) => a + t.n * t.league, 0);
  const summary = G.summary(keeper, hits, num(total), Math.round(100 * (hits / expected - 1)));
  const title = G.title(keeper);

  return (
    <>
      <div role="group" aria-label={G.kindLabel} className="mt-2 flex flex-wrap gap-1.5">
        {KINDS.map((k) => (
          <button
            key={k}
            type="button"
            aria-pressed={k === kind}
            onClick={() => setKind(k)}
            className={`rounded-full px-3 py-1.5 text-[13px] font-semibold transition-colors ${
              k === kind ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"
            }`}
          >
            {matchExplorer.filterType(G.kinds[k], marks.filter((m) => isKind(m, k)).length)}
          </button>
        ))}
      </div>

      <div className="mt-4 flex flex-1 flex-col justify-center">
        <div className="relative">
          <svg
            ref={svgRef}
            viewBox={`${box.x} ${box.y} ${box.w} ${box.h}`}
            width="100%"
            role="group"
            aria-label={G.mapLabel(title, shown.length)}
            className="block"
            {...handlers}
          >
            <Goal box={box} />
            {shown.map((m, i) => {
              const p = place(m);
              return (
                <g
                  key={i}
                  data-i={i}
                  role="button"
                  tabIndex={i === live.focus ? 0 : -1}
                  aria-label={matchExplorer.markLabel(m.title, m.line, m.s !== null)}
                  className={`outline-none ${m.s !== null ? "cursor-pointer" : ""}`}
                >
                  <circle cx={p.x} cy={p.y} r={2.8 * r} fill="transparent" />
                  <Dot x={p.x} y={p.y} r={r} result={m.result} keeper={keeper} />
                  {openedS !== null && m.s === openedS && (
                    <circle cx={p.x} cy={p.y} r={r + 0.1} fill="none" stroke="var(--color-ink)" strokeWidth={0.04} strokeDasharray="0.01 0.09" strokeLinecap="round" />
                  )}
                </g>
              );
            })}
            {hot && (
              <circle {...{ cx: place(hot).x, cy: place(hot).y }} r={r + 0.09} fill="none" stroke="var(--color-ink)" strokeWidth={live.keyboard ? 0.06 : 0.04} pointerEvents="none" />
            )}
          </svg>
          {hot && !live.keyboard && (
            <HoverCard
              x={(place(hot).x - box.x) / box.w}
              y={(place(hot).y - box.y) / box.h}
              title={hot.title}
              lines={[hot.line]}
              accent="var(--color-team)"
            />
          )}
        </div>

        {/* Under each third, at the width of the goal from sm up. */}
        <dl
          className="mt-2 grid grid-cols-3 text-center sm:px-[var(--goal-side)]"
          style={{ ["--goal-side" as string]: `${(100 * SIDE) / box.w}%` }}
        >
          {thirds.map((t, i) => (
            <div key={i}>
              <dt className="text-[13px] text-slate">{G.thirds[i]}</dt>
              <dd className="mt-0.5 text-[22px] leading-tight font-light tracking-[-0.02em] tabular-nums">
                {t.n === 0 ? <span className="text-[14px] tracking-normal text-slate">{G.none}</span> : G.of(num(t.hits), num(t.n))}
              </dd>
              {t.n >= MIN_FOR_SHARE && <dd className="text-[15px] font-medium tabular-nums">{pct((100 * t.hits) / t.n, 0)}</dd>}
              <dd className="text-[12px] text-slate tabular-nums sm:text-[13px]">{G.league(pct(100 * t.league, 0))}</dd>
            </div>
          ))}
        </dl>
      </div>

      <div aria-live="polite" className="mt-4 min-h-[76px] rounded-row bg-white px-4 py-3">
        {hot ? (
          <>
            <p className="text-[15px] font-semibold">{hot.title}</p>
            <p className="text-[14px] text-slate">{hot.line}</p>
            {!keeper && (
              <p className={`mt-1 text-[13px] font-medium ${hot.s !== null ? "text-team" : "text-slate"}`}>
                {hot.s === null ? matchExplorer.noChain : hot.s === openedS ? matchExplorer.opened : matchExplorer.open}
              </p>
            )}
          </>
        ) : shown.length === 0 ? (
          <p className="text-[14px] text-slate">{G.empty}</p>
        ) : (
          <>
            <p className="text-[15px]">
              <span className="font-semibold">{summary.fact}</span>
              {total >= SMALL && ` ${summary.versus}`}
            </p>
            {total < SMALL && <p className="mt-0.5 text-[13px] text-slate">{G.small}</p>}
          </>
        )}
      </div>

      <GoalKey keeper={keeper} marks={shown} />
      {(aside.length > 0 || kind === "first") && (
        <p className="mt-2 text-[13px] text-slate">{[...(kind === "first" ? [G.kindNote] : []), aside.join(" · ")].filter(Boolean).join(" ")}</p>
      )}
      {shown.length > 0 && <p className="mt-1 text-[13px] text-slate">{keeper ? G.hoverRule : G.hoverRuleOpen}</p>}
    </>
  );
}

/** The frame, a quiet net and the two lines between thirds. */
function Goal({ box }: { box: { x: number; w: number } }) {
  const net: ReactNode[] = [];
  for (let i = 1; i < 12; i++) net.push(<line key={`v${i}`} x1={(W * i) / 12} y1={0} x2={(W * i) / 12} y2={H} />);
  for (let i = 1; i < 4; i++) net.push(<line key={`h${i}`} x1={0} y1={(H * i) / 4} x2={W} y2={(H * i) / 4} />);
  return (
    <g aria-hidden="true">
      <rect x={0} y={0} width={W} height={H} fill="white" />
      <g stroke="var(--color-chalk)" strokeWidth={0.012}>{net}</g>
      <g stroke="var(--color-slate)" strokeOpacity={0.6} strokeWidth={0.025} strokeDasharray="0.1 0.09">
        <line x1={W / 3} y1={0} x2={W / 3} y2={H} />
        <line x1={(2 * W) / 3} y1={0} x2={(2 * W) / 3} y2={H} />
      </g>
      <line x1={box.x} y1={H} x2={box.x + box.w} y2={H} stroke="var(--color-chalk)" strokeWidth={0.05} />
      <path d={`M0,${H} V0 H${W} V${H}`} fill="none" stroke="var(--color-slate)" strokeOpacity={0.55} strokeWidth={0.1} strokeLinejoin="round" strokeLinecap="round" />
    </g>
  );
}

function Dot({ x, y, r, result, keeper }: { x: number; y: number; r: number; result: GoalMark["result"]; keeper: boolean }) {
  const opacity = keeper ? (result === "saved" ? 0.8 : 0) : result === "goal" ? 1 : result === "saved" ? 0.4 : 0;
  return (
    <g>
      {/* White under a hollow mark, so the net does not cross it. */}
      <circle cx={x} cy={y} r={r} fill="white" fillOpacity={result === "off" ? 0 : 1} />
      <circle
        cx={x}
        cy={y}
        r={r}
        fill="var(--color-team)"
        fillOpacity={opacity}
        stroke="var(--color-team)"
        strokeWidth={r * 0.28}
        strokeDasharray={result === "woodwork" ? `${r * 0.5} ${r * 0.4}` : undefined}
        strokeOpacity={result === "off" ? 0.7 : 1}
      />
    </g>
  );
}

function GoalKey({ keeper, marks }: { keeper: boolean; marks: GoalMark[] }) {
  const L = copy.goal.legend;
  const items: [GoalMark["result"], string][] = keeper
    ? [["saved", L.save], ["goal", L.conceded]]
    : [["goal", L.goal], ["saved", L.saved], ["woodwork", L.woodwork], ["off", L.off]];
  const drawn = items.filter(([r]) => marks.some((m) => m.result === r));
  if (drawn.length === 0) return null;
  return (
    <ul className="mt-3 flex flex-wrap gap-x-5 gap-y-1 text-[13px] text-slate">
      {drawn.map(([result, text]) => (
        <li key={result} className="flex items-center">
          <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true" className="mr-1.5 inline-block shrink-0">
            <Dot x={6} y={6} r={4.4} result={result} keeper={keeper} />
          </svg>
          {text}
        </li>
      ))}
    </ul>
  );
}
