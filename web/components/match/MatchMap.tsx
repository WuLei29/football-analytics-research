"use client";

/**
 * MatchMap — one of screen 02's three event maps (shots, progression,
 * defensive actions), linked to the sequence block.
 *
 * Renders: the map on a chalk pitch, a white readout card under it naming the
 * mark under the cursor or the keyboard, and the key in words and real marks.
 * The defence map adds its type filter as pills. A click, or Enter, on a
 * mark whose chain is drawable opens that chain in the sequence block
 * (`SequenceLink`).
 * Props: `mode`, the rows of that map straight from the match file,
 *        `teamSide` and the two abbreviations.
 * Data:  `matches/{match_id}.json` -> `shots`, `progression`,
 *        `defence`, `own_goals` (md/WEB_DATA.md §7.1); each row's `s` indexes
 *        `sequences[]`.
 *
 * Replaces, on 24 Oct 2026 (Pizarra), the handoff's `ShotMap` /
 * `ProgressionArrows` / `DefensiveActions` wrappers on this page. The block
 * layout is the handoff's (shots beside the xT surface, progression beside
 * defence); what changed is the colours and the keyboard.
 *
 * Keyboard (the critique of 22 Oct 2026 found 523 of 523
 * map marks unreachable). Every mark is a labelled `role="button"`. Each map
 * is ONE tab stop (a roving tabindex): Tab enters on the last mark visited,
 * the arrow keys walk the marks in match order, Home / End jump to the ends,
 * Enter or Space opens the chain. Focus or hover updates the readout, which
 * is `aria-live`, so the map reads out as it is walked. The rival's shots
 * and the unlinked marks are reachable too: they say what they are and that
 * no chain can be drawn. The readout replaces the handoff's black hover
 * cards (Pizarra has no black fills).
 *
 * Encodings are the handoff's, recoloured by DESIGN.md's chart mapping:
 *   - shots: `ShotMap`'s (area = xG; solid goal, half on target, hollow
 *     off); Espanyol in team, the rival in rival outline, solid only for goals;
 *     an own goal (28 Dec 2026) is `OwnGoalMark`, at the end of the team that
 *     benefits and in the colour of the scorer's team, with a legend entry of
 *     its own when the match has one. It is no shot, so no other filter shows it;
 *   - progression: the 30 open-play passes and carries of most VAEP (29 Dec
 *     2026; by xT and with restarts before). A pass Opta marks as chipped is
 *     curved (`bentArrow`), the rest straight; straight does not mean along
 *     the ground, since Opta logs no height and never flags a launch or a
 *     header, so the key says "resto de pases";
 *     pass a solid team arrow, carry a dotted team arrow (the
 *     handoff's gold is retired); a failed action at a third of the opacity,
 *     where the handoff dashed it, because dashes now say "carry";
 *   - defence: diamonds, team-filled when the ball was won and team outline
 *     when the duel was lost (one identity, outcome by fill), the average
 *     line dashed in slate.
 *   - how the play ended (1 Jan 2027, `end`): on the two action maps an action
 *     whose play ends in a shot wears a ring (a hollow circle at the arrow's
 *     tip), in a goal a solid disc, and the rest fade. Team ink throughout: the
 *     fill says shot or goal, as on the shot map. Rebounds count, and the line
 *     says so, because the linked chain does not show them.
 * Under 640 px the pitch turns vertical, attacking up, as `ChainPitch` does.
 *
 * Revised 1 Nov 2026 (author's review):
 *   - a `HoverCard` beside the mark under the pointer, with the readout's
 *     title and line, as the handoff's hover cards did; the readout under
 *     the map stays (it is the keyboard's and the screen reader's);
 *   - the key is also a filter: each entry is a quiet button (no pill, no
 *     fill) that shows "Clic para filtrar" on hover and, on click, keeps
 *     only the marks of that kind; a second click clears it. Shots filter by
 *     outcome (both teams) or by side; progression by chipped pass, other pass,
 *     carry or failed;
 *     defence by won or lost (its type pills stay).
 */

import { useEffect, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from "react";

import { dec, signed } from "@/lib/format";
import { defensiveActionType, matchExplorer as copy, matchHover, ownGoalLabel, shotBodyPart, shotLegend, shotOutcome } from "@/lib/labels";
import type { MatchOwnGoal, PlayEnding } from "@/lib/data/types";
import { bentArrow } from "@/lib/viz/arrows";
import { PITCH_VIEWBOX, project, type Orientation, type Point } from "@/lib/viz/pitch";

import { HoverCard } from "@/components/viz/HoverCard";
import { OwnGoalGlyph, OwnGoalMark } from "@/components/viz/OwnGoalMark";
import { PitchLines } from "@/components/viz/Pitch";

import { useSequenceLink } from "./SequenceLink";

export interface MapShot {
  shot_id: number;
  side: "home" | "away";
  name: string;
  minute: number;
  x: number;
  y: number;
  xg: number;
  body_part: string;
  outcome: string;
  s?: number | null;
}

export interface MapProgression extends PlayEnding {
  kind: "pass" | "carry";
  x: number;
  y: number;
  end_x: number;
  end_y: number;
  vaep: number | null;
  /** Opta's chipped pass (Q155): drawn as a curve. Always false on a carry. */
  chipped: boolean;
  completed: boolean;
  minute?: number;
  player?: string | null;
  s?: number | null;
}

export interface MapDefence extends PlayEnding {
  type: string;
  x: number;
  y: number;
  outcome: "won" | "lost";
  minute: number;
  player: string | null;
  s?: number | null;
}

type MapProps =
  | { mode: "shots"; shots: MapShot[]; ownGoals: MatchOwnGoal[]; teamSide: "home" | "away"; abbr: { team: string; rival: string } }
  | { mode: "progression"; actions: MapProgression[] }
  | { mode: "defence"; actions: MapDefence[]; lineX: number | null };

/** One mark of the map, whatever it draws. */
interface Mark {
  key: string;
  s: number | null;
  /** Bigger first in the drawing, so small marks stay on top and reachable. */
  size: number;
  title: string;
  line: string;
  /** Where the hover card points, in SVG units. */
  at: (o: Orientation) => Point;
  /** The legend entries this mark belongs to (the legend filter). */
  cats: string[];
  /** Who the mark is (the card's dot): team or rival ink. */
  ink: string;
  minute?: number;
  draw: (o: Orientation, state: { active: boolean; opened: boolean; focus: boolean }) => ReactNode;
}

/** `ShotMap`'s radius law: area proportional to xG. */
const SHOT = { base: 0.75, k: 3.3 };
const ON_TARGET = new Set(["goal", "saved", "woodwork"]);
const shotRadius = (xg: number) => SHOT.base + Math.sqrt(Math.max(0, xg)) * SHOT.k;

const DIAMOND = 1.4;
const HIT = 1.8;

/** Opacity of the actions whose play did not end in a shot, when some did. */
const QUIET = 0.38;
/** The legend filters an ending belongs to; a goal is also a shot, as in the totals. */
const endCats = (a: PlayEnding) => (a.end ? ["end_shot", ...(a.end === "goal" ? ["end_goal"] : [])] : []);
const endText = (a: PlayEnding) => (a.end ? copy.playEnd(a.end, a.end_later === true) : null);
/** Drawn last, so a play that ended in a shot is never under one that did not. */
const endSize = (a: PlayEnding) => (a.end === "goal" ? -2 : a.end ? -1 : 0);

/** The defence filter's pill order: the handoff's chip order. */
const DEFENCE_ORDER = ["ball_recovery", "clearance", "interception", "tackle", "aerial", "challenge", "blocked_pass", "block"];

function useNarrow(): boolean {
  const [narrow, setNarrow] = useState(false);
  useEffect(() => {
    const mq = window.matchMedia("(max-width: 639px)");
    const update = () => setNarrow(mq.matches);
    update();
    mq.addEventListener("change", update);
    return () => mq.removeEventListener("change", update);
  }, []);
  return narrow;
}

/** A ring around the mark with keyboard focus (solid) or whose chain is open (dotted). */
function Ring({ x, y, r, focus }: { x: number; y: number; r: number; focus: boolean }) {
  return (
    <circle
      cx={x}
      cy={y}
      r={r}
      fill="none"
      stroke="var(--color-ink)"
      strokeWidth={focus ? 0.5 : 0.35}
      strokeDasharray={focus ? undefined : "0.1 0.7"}
      strokeLinecap="round"
      pointerEvents="none"
    />
  );
}

function shotMarks(shots: MapShot[], teamSide: "home" | "away", abbr: { team: string; rival: string }): Mark[] {
  return [...shots]
    .sort((a, b) => a.minute - b.minute || a.shot_id - b.shot_id)
    .map((s) => {
      const ours = s.side === teamSide;
      const goal = s.outcome === "goal";
      return {
        key: `shot-${s.shot_id}`,
        minute: s.minute,
        at: (o: Orientation) => project(o, s.x, s.y),
        // A goal is also on target, so "A puerta" matches the totals' count.
        cats: [ours ? "team" : "rival", ...(goal ? ["goal"] : []), ON_TARGET.has(s.outcome) ? "on_target" : "off_target"],
        ink: ours ? "var(--color-team)" : "var(--color-rival)",
        s: ours ? (s.s ?? null) : null,
        size: s.xg,
        title: copy.shotTitle(s.name, ours ? abbr.team : abbr.rival),
        line: copy.shotLine(s.minute, dec(s.xg, 2), shotOutcome(s.outcome).toLowerCase(), shotBodyPart(s.body_part).toLowerCase()),
        draw: (o, st) => {
          const p = project(o, s.x, s.y);
          const r = shotRadius(s.xg);
          const ink = ours ? "var(--color-team)" : "var(--color-rival)";
          return (
            <>
              <circle cx={p.x} cy={p.y} r={Math.max(r, HIT)} fill="transparent" />
              <circle
                cx={p.x}
                cy={p.y}
                r={r}
                fill={ink}
                fillOpacity={ours ? (goal ? 1 : ON_TARGET.has(s.outcome) ? 0.45 : 0) : goal ? 0.9 : 0}
                stroke={ink}
                strokeWidth={st.active ? 0.6 : ours ? 0.35 : 0.3}
                strokeOpacity={ours ? 1 : 0.8}
              />
              {(st.focus || st.opened) && <Ring x={p.x} y={p.y} r={r + 0.9} focus={st.focus} />}
            </>
          );
        },
      };
    });
}

const OWN_R = 1.7;
/** Its scorer's colour: the rival's when it counts for Espanyol. */
const ownInk = (g: MatchOwnGoal, teamSide: "home" | "away") => (g.side === teamSide ? "var(--color-rival)" : "var(--color-team)");

function ownGoalMarks(goals: MatchOwnGoal[], teamSide: "home" | "away", abbr: { team: string; rival: string }): Mark[] {
  return goals.map((g, i) => ({
    key: `own-${i}`,
    minute: g.minute,
    at: (o: Orientation) => project(o, g.x, g.y),
    cats: ["own_goal"],
    ink: ownInk(g, teamSide),
    s: g.s,
    size: 0,
    title: ownGoalLabel(g.minute, g.name, g.side === teamSide ? abbr.rival : abbr.team),
    line: copy.ownGoalLine(g.side === teamSide ? abbr.team : abbr.rival),
    draw: (o, st) => {
      const p = project(o, g.x, g.y);
      return (
        <>
          <circle cx={p.x} cy={p.y} r={HIT} fill="transparent" />
          <OwnGoalMark x={p.x} y={p.y} r={st.active ? OWN_R * 1.15 : OWN_R} ink={ownInk(g, teamSide)} />
          {(st.focus || st.opened) && <Ring x={p.x} y={p.y} r={OWN_R + 1.1} focus={st.focus} />}
        </>
      );
    },
  }));
}

/** The arrow's path and midpoint: a curve when the pass was chipped. */
function progressionShape(a: MapProgression, o: Orientation) {
  const from = project(o, a.x, a.y);
  const to = project(o, a.end_x, a.end_y);
  if (a.chipped) return { from, ...bentArrow(from, to, { endGap: 0 }) };
  return { from, d: `M${from.x},${from.y} L${to.x},${to.y}`, mid: { x: (from.x + to.x) / 2, y: (from.y + to.y) / 2 } };
}

function progressionMarks(actions: MapProgression[]): Mark[] {
  const anyEnd = actions.some((a) => a.end);
  return actions
    .map((a, i) => ({ a, i }))
    .sort((x, y) => (x.a.minute ?? 0) - (y.a.minute ?? 0) || x.i - y.i)
    .map(({ a, i }) => ({
      key: `prog-${i}`,
      at: (o: Orientation) => progressionShape(a, o).mid,
      cats: [a.chipped ? "chipped" : a.kind, ...(a.completed ? [] : ["failed"]), ...endCats(a)],
      ink: "var(--color-team)",
      s: a.s ?? null,
      size: endSize(a),
      title: [copy.progressionTitle[a.chipped ? "chipped" : a.kind], a.player].filter(Boolean).join(" · "),
      line: copy.progressionLine(a.minute ?? null, a.vaep == null ? null : signed(a.vaep, 3), !a.completed, endText(a)),
      draw: (o, st) => {
        const { from, d } = progressionShape(a, o);
        const to = project(o, a.end_x, a.end_y);
        const carry = a.kind === "carry";
        const loud = st.active || st.opened || st.focus;
        const opacity = (a.completed ? (carry ? 0.95 : 0.75) : 0.32) * (a.end || !anyEnd ? 1 : QUIET / 0.75);
        return (
          <>
            <path d={d} fill="none" stroke="transparent" strokeWidth={HIT} strokeLinecap="round" />
            <path
              d={d}
              fill="none"
              stroke="var(--color-team)"
              strokeOpacity={loud ? 1 : opacity}
              strokeWidth={(carry ? 0.5 : 0.32) * (loud ? 1.8 : a.end ? 1.5 : 1)}
              strokeLinecap="round"
              strokeDasharray={carry ? "0.05 0.95" : undefined}
              markerEnd={a.end ? undefined : "url(#map-head)"}
            />
            {/* The play ended in a shot (hollow) or a goal (solid): the shot map's fill. */}
            {a.end && (
              <circle
                cx={to.x}
                cy={to.y}
                r={a.end === "goal" ? 1.15 : 1}
                fill={a.end === "goal" ? "var(--color-team)" : "var(--color-panel)"}
                stroke="var(--color-team)"
                strokeWidth={0.38}
              />
            )}
            {(st.focus || st.opened) && <Ring x={from.x} y={from.y} r={1.4} focus={st.focus} />}
          </>
        );
      },
    }));
}

function defenceMarks(actions: MapDefence[], type: string | null): Mark[] {
  const anyEnd = actions.some((a) => a.end);
  return actions
    .map((a, i) => ({ a, i }))
    .filter(({ a }) => type === null || a.type === type)
    .sort((x, y) => x.a.minute - y.a.minute || x.i - y.i)
    .map(({ a, i }) => ({
      key: `def-${i}`,
      at: (o: Orientation) => project(o, a.x, a.y),
      cats: [a.outcome, ...endCats(a)],
      ink: "var(--color-team)",
      s: a.s ?? null,
      size: endSize(a),
      title: a.player ? `${defensiveActionType(a.type)} · ${a.player}` : defensiveActionType(a.type),
      line: copy.defenceLine(a.minute, a.outcome === "won", endText(a)),
      draw: (o, st) => {
        const p = project(o, a.x, a.y);
        const won = a.outcome === "won";
        const half = (DIAMOND / 2) * (st.active ? 1.5 : a.end ? 1.15 : 1);
        const goal = a.end === "goal";
        const loud = st.active || st.opened || st.focus;
        return (
          <>
            <circle cx={p.x} cy={p.y} r={HIT} fill="transparent" />
            {/* The play ended in a shot (a ring) or a goal (a solid disc). */}
            {a.end && (
              <circle cx={p.x} cy={p.y} r={2} fill={goal ? "var(--color-team)" : "none"} stroke="var(--color-team)" strokeWidth={0.35} />
            )}
            <rect
              opacity={a.end || loud || !anyEnd ? 1 : QUIET}
              x={p.x - half}
              y={p.y - half}
              width={half * 2}
              height={half * 2}
              transform={`rotate(45 ${p.x} ${p.y})`}
              fill={goal ? "white" : "var(--color-team)"}
              fillOpacity={won ? (goal ? 1 : 0.8) : 0}
              stroke={goal ? "white" : "var(--color-team)"}
              strokeWidth={0.28}
            />
            {(st.focus || st.opened) && <Ring x={p.x} y={p.y} r={a.end ? 2.7 : 1.6} focus={st.focus} />}
          </>
        );
      },
    }));
}

export function MatchMap(props: MapProps) {
  const o: Orientation = useNarrow() ? "vertical" : "horizontal";
  const { ids, opened, open } = useSequenceLink();
  const [defenceType, setDefenceType] = useState<string | null>(null);
  /** The legend filter: one legend entry's key, or null for everything. */
  const [legendCat, setLegendCat] = useState<string | null>(null);
  /** Whether the pointer (not the keyboard) put a mark under the card. */
  const [pointer, setPointer] = useState(false);
  const [active, setActive] = useState<number | null>(null);
  const [focusIndex, setFocusIndex] = useState(0);
  const [keyboard, setKeyboard] = useState(false);
  const markRefs = useRef<(SVGGElement | null)[]>([]);

  const marks: Mark[] = useMemo(() => {
    const all =
      props.mode === "shots"
        ? [...shotMarks(props.shots, props.teamSide, props.abbr), ...ownGoalMarks(props.ownGoals, props.teamSide, props.abbr)]
            .sort((a, b) => a.minute! - b.minute!)
        : props.mode === "progression"
          ? progressionMarks(props.actions)
          : defenceMarks(props.actions, defenceType);
    return legendCat === null ? all : all.filter((m) => m.cats.includes(legendCat));
  }, [props, defenceType, legendCat]);

  const defenceCounts = useMemo(() => {
    if (props.mode !== "defence") return [];
    const counts = new Map<string, number>();
    for (const a of props.actions) counts.set(a.type, (counts.get(a.type) ?? 0) + 1);
    const rank = (type: string) => (DEFENCE_ORDER.includes(type) ? DEFENCE_ORDER.indexOf(type) : 99);
    return [...counts.entries()].sort((a, b) => rank(a[0]) - rank(b[0]) || b[1] - a[1]);
  }, [props]);

  // A new filter starts from nothing under the cursor and the first mark.
  useEffect(() => {
    setActive(null);
    setFocusIndex(0);
  }, [defenceType, legendCat]);

  // Big shots underneath, small ones on top, so every mark stays reachable.
  const drawOrder = useMemo(() => marks.map((_, i) => i).sort((a, b) => marks[b].size - marks[a].size), [marks]);

  const openedId = opened?.sequence_id ?? null;
  const isOpened = (m: Mark) => openedId !== null && m.s != null && ids[m.s] === openedId;
  const hot = active !== null ? marks[active] : null;

  function onMarkKey(e: KeyboardEvent, i: number) {
    let next: number | null = null;
    if (e.key === "ArrowRight" || e.key === "ArrowDown") next = Math.min(marks.length - 1, i + 1);
    else if (e.key === "ArrowLeft" || e.key === "ArrowUp") next = Math.max(0, i - 1);
    else if (e.key === "Home") next = 0;
    else if (e.key === "End") next = marks.length - 1;
    else if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      open(marks[i]?.s);
      return;
    }
    if (next !== null) {
      e.preventDefault();
      setFocusIndex(next);
      markRefs.current[next]?.focus();
    }
  }

  const lineX = props.mode === "defence" ? props.lineX : null;
  const linePts = lineX != null ? [project(o, lineX, 0), project(o, lineX, 68)] : null;

  return (
    <div className="flex flex-1 flex-col gap-3">
      {props.mode === "defence" && (
        <div role="group" aria-label={copy.filterLabel} className="flex flex-wrap gap-1.5">
          {[[null, props.actions.length] as const, ...defenceCounts].map(([type, n]) => {
            const on = type === defenceType;
            return (
              <button
                key={type ?? "all"}
                type="button"
                aria-pressed={on}
                onClick={() => setDefenceType(type)}
                className={`rounded-full px-3 py-1.5 text-[13px] font-medium transition-colors ${
                  on ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"
                }`}
              >
                {type === null ? copy.filterAll(n) : copy.filterType(defensiveActionType(type), n)}
              </button>
            );
          })}
        </div>
      )}

      <div className={o === "vertical" ? "relative mx-auto w-full max-w-[360px]" : "relative"}>
      <svg
        viewBox={PITCH_VIEWBOX[o]}
        width="100%"
        role="group"
        aria-label={copy.mapLabel[props.mode](marks.length)}
        className="block"
        onMouseLeave={() => setActive(null)}
      >
        {props.mode === "progression" && (
          <defs>
            <marker id="map-head" viewBox="0 0 10 10" refX={8} refY={5} markerWidth={4} markerHeight={4} orient="auto-start-reverse">
              <path d="M0,1.5 L8.5,5 L0,8.5 z" fill="var(--color-team)" />
            </marker>
          </defs>
        )}
        <PitchLines orientation={o} color="var(--color-chalk)" />
        {linePts && (
          <line
            x1={linePts[0].x}
            y1={linePts[0].y}
            x2={linePts[1].x}
            y2={linePts[1].y}
            stroke="var(--color-slate)"
            strokeWidth={0.35}
            strokeDasharray="1 1"
            strokeLinecap="round"
          />
        )}
        {drawOrder.map((i) => {
          const m = marks[i];
          return (
            <g
              key={m.key}
              ref={(el) => {
                markRefs.current[i] = el;
              }}
              role="button"
              tabIndex={i === focusIndex ? 0 : -1}
              aria-label={copy.markLabel(m.title, m.line, m.s != null)}
              className="cursor-pointer outline-none"
              onMouseEnter={() => {
                setActive(i);
                setPointer(true);
              }}
              onFocus={(e) => {
                setActive(i);
                setPointer(false);
                setFocusIndex(i);
                setKeyboard(e.currentTarget.matches(":focus-visible"));
              }}
              onBlur={() => setKeyboard(false)}
              onClick={() => open(m.s)}
              onKeyDown={(e) => onMarkKey(e, i)}
            >
              {m.draw(o, { active: active === i, opened: isOpened(m), focus: keyboard && focusIndex === i })}
            </g>
          );
        })}
      </svg>
      {hot && pointer && <MarkCard mark={hot} o={o} />}
      </div>

      <div aria-live="polite" className="min-h-[76px] flex-1 rounded-row bg-white px-4 py-3">
        {hot ? (
          <>
            <p className="text-[15px] font-semibold">{hot.title}</p>
            <p className="text-[14px] text-slate">{hot.line}</p>
            <p className={`mt-1 text-[13px] font-medium ${hot.s != null ? "text-team" : "text-slate"}`}>
              {hot.s == null ? copy.noChain : isOpened(hot) ? copy.opened : copy.open}
            </p>
          </>
        ) : (
          <p className="text-[14px] text-slate">{copy.idle}</p>
        )}
      </div>

      <Legend {...props} cat={legendCat} onCat={(c) => setLegendCat((prev) => (prev === c ? null : c))} />
    </div>
  );
}

/** The floating card on the mark under the pointer. */
function MarkCard({ mark, o }: { mark: Mark; o: Orientation }) {
  const [vx, vy, vw, vh] = PITCH_VIEWBOX[o].split(" ").map(Number);
  const p = mark.at(o);
  return <HoverCard x={(p.x - vx) / vw} y={(p.y - vy) / vh} title={mark.title} lines={[mark.line]} accent={mark.ink} />;
}

/**
 * The key under the map, in words and real marks. Each entry with a `cat`
 * is also a quiet filter button; the hint appears only while one is hovered
 * or focused, so the key reads as a key until someone reaches for it.
 */
function Legend(props: MapProps & { cat: string | null; onCat: (cat: string) => void }) {
  const L = copy.legend;
  const [hint, setHint] = useState<string | null>(null);
  const dot = (fill: string, fillOpacity: number, stroke: string) => (
    <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true" className="mr-2 inline-block shrink-0">
      <circle cx="6" cy="6" r="4.5" fill={fill} fillOpacity={fillOpacity} stroke={stroke} strokeWidth="1.2" />
    </svg>
  );
  const stroke = (dash?: string, opacity = 1, color = "var(--color-team)") => (
    <svg viewBox="0 0 22 12" width="22" height="12" aria-hidden="true" className="mr-2 inline-block shrink-0">
      <line x1="2" y1="6" x2="20" y2="6" stroke={color} strokeOpacity={opacity} strokeWidth="2.4" strokeLinecap="round" strokeDasharray={dash} />
    </svg>
  );
  const curve = (
    <svg viewBox="0 0 22 12" width="22" height="12" aria-hidden="true" className="mr-2 inline-block shrink-0">
      <path d="M2 10 Q11 -3 20 10" fill="none" stroke="var(--color-team)" strokeWidth="2.4" strokeLinecap="round" />
    </svg>
  );
  const diamond = (filled: boolean) => (
    <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true" className="mr-2 inline-block shrink-0">
      <rect x="3" y="3" width="6" height="6" transform="rotate(45 6 6)" fill="var(--color-team)" fillOpacity={filled ? 0.8 : 0} stroke="var(--color-team)" strokeWidth="1.2" />
    </svg>
  );

  // Only the endings the match has, each with its count.
  const ended = props.mode === "shots" ? [] : props.actions.filter((a) => a.end);
  const goals = ended.filter((a) => a.end === "goal").length;
  const endMark = (goal: boolean) => (
    <svg viewBox="0 0 14 14" width="14" height="14" aria-hidden="true" className="mr-2 inline-block shrink-0">
      <circle cx="7" cy="7" r="5.6" fill={goal ? "var(--color-team)" : "none"} stroke="var(--color-team)" strokeWidth="1.3" />
      {props.mode === "defence" && (
        <rect x="5" y="5" width="4" height="4" transform="rotate(45 7 7)" fill={goal ? "white" : "var(--color-team)"} />
      )}
    </svg>
  );
  const endings = [
    ...(ended.length ? [{ cat: "end_shot", name: L.endShot(ended.length), mark: endMark(false) }] : []),
    ...(goals ? [{ cat: "end_goal", name: L.endGoal(goals), mark: endMark(true) }] : []),
  ];

  const items: { cat: string | null; name: string; mark: ReactNode }[] =
    props.mode === "shots"
      ? [
          { cat: "team", name: props.abbr.team, mark: dot("var(--color-team)", 1, "var(--color-team)") },
          { cat: "rival", name: props.abbr.rival, mark: dot("var(--color-rival)", 0, "var(--color-rival)") },
          { cat: "goal", name: L.goal, mark: dot("var(--color-team)", 1, "var(--color-team)") },
          { cat: "on_target", name: L.onTarget, mark: dot("var(--color-team)", 0.45, "var(--color-team)") },
          { cat: "off_target", name: L.offTarget, mark: dot("var(--color-team)", 0, "var(--color-team)") },
          ...(props.ownGoals.length
            ? [{
                cat: "own_goal",
                name: shotLegend.ownGoal,
                mark: [...new Set(props.ownGoals.map((g) => ownInk(g, props.teamSide)))].map((ink) => (
                  <OwnGoalGlyph key={ink} ink={ink} className="mr-2 inline-block shrink-0" />
                )),
              }]
            : []),
          { cat: null, name: L.size, mark: null },
        ]
      : props.mode === "progression"
        ? [
            { cat: "chipped", name: L.chipped, mark: curve },
            { cat: "pass", name: L.pass, mark: stroke() },
            { cat: "carry", name: L.carry, mark: stroke("0.1 4") },
            // By VAEP a failed pass rarely makes the list: named only when it does.
            ...(props.actions.some((a) => !a.completed)
              ? [{ cat: "failed", name: L.failed, mark: stroke(undefined, 0.32) }]
              : []),
            ...endings,
          ]
        : [
            { cat: "won", name: L.won, mark: diamond(true) },
            { cat: "lost", name: L.lost, mark: diamond(false) },
            ...(props.lineX != null
              ? [{ cat: null, name: L.line(dec(props.lineX, 1)), mark: stroke("3 3", 1, "var(--color-slate)") }]
              : []),
            ...endings,
          ];

  const on = items.find((it) => it.cat !== null && it.cat === props.cat);

  return (
    <div className="flex flex-wrap items-center gap-x-5 gap-y-1 text-[13px] text-slate">
      <ul className="contents">
        {items.map((it, i) => (
          <li key={i} className="flex items-center">
            {it.cat === null ? (
              <>
                {it.mark}
                {it.name}
              </>
            ) : (
              <button
                type="button"
                aria-pressed={props.cat === it.cat}
                onClick={() => props.onCat(it.cat!)}
                onMouseEnter={() => setHint(it.cat)}
                onMouseLeave={() => setHint(null)}
                onFocus={() => setHint(it.cat)}
                onBlur={() => setHint(null)}
                className={`flex cursor-pointer items-center rounded-full underline-offset-4 transition-opacity hover:text-ink hover:underline focus-visible:text-ink focus-visible:underline ${
                  props.cat === null ? "" : props.cat === it.cat ? "font-semibold text-team" : "opacity-45"
                }`}
              >
                {it.mark}
                {it.name}
              </button>
            )}
          </li>
        ))}
      </ul>
      <span aria-live="polite" className="text-[12px] text-slate/80">
        {hint !== null
          ? hint === props.cat
            ? matchHover.filterClear
            : matchHover.filterHint
          : on
            ? matchHover.filterOn(on.name)
            : ""}
      </span>
    </div>
  );
}
