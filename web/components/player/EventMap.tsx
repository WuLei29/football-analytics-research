"use client";

/**
 * EventMap — the one pitch of screen 03, switched between eight modes.
 *
 * Renders: a panel with the title (it follows the mode), the caption (how
 * many marks of how many, and which way the team attacks), the mode pills,
 * for Toques / Recepciones / Defensivas a heat-or-events switch (and for
 * Defensivas the type pills), the pitch, a white readout card naming the
 * mark or zone under the cursor or the keyboard, and the mode's key. A
 * click, or Enter, on a mark whose chain the page can draw opens it in the
 * sequence block (`onOpenSequence`).
 * Props: `view` (the selection's marks, `lib/data/playerFilter.ts:mapView`),
 *        `matches` (to name a mark's match), `touchTypes` (the vocabulary a
 *        touch row's `t` indexes), `openedS` (the chain open in the sequence
 *        block, ringed on the map), `onOpenSequence` (called with an index
 *        into `sequences.index`).
 * Data:  `players/{player_id}.json` -> `maps` (README-PLAYER "Data
 *        contract"): `silver.events` by the player, `gold.pass_receptions`,
 *        in his team's attacking frame, filtered to the selected matches and
 *        capped after the filter. Nothing is flipped here: low y is the right
 *        flank and sits at the bottom of a horizontal pitch.
 *
 * The mode is mirrored to `?vista=` (`lib/vista.ts`) so a view is shareable
 * and the player picker can carry it to the next player. The heat/events
 * switch is not: it is a second look at the same marks.
 *
 * Pizarra (24 Oct 2026). The block and its modes are the handoff's; the
 * interface changed:
 *   - one SVG for every mode, drawn here (the handoff swapped in `ShotMap`
 *     and `DefensiveActions`, whose black hover cards Pizarra has no room
 *     for); the readout card replaces every hover card;
 *   - keyboard: every mark (and every zone of a heat display) is a labelled
 *     `role="button"` in one roving tab stop, as on the match page
 *     (`components/match/MatchMap`): Tab enters, the arrow keys walk the
 *     marks in match order, Home / End, Enter or Space opens the chain. Hover,
 *     focus, keys and clicks are delegated to the SVG, so a 2,000-touch
 *     season still binds a handful of handlers;
 *   - colours by DESIGN.md's chart mapping: progressive passes solid team,
 *     the rest of the passes thin and headless in chalk, carries dotted team
 *     (the gold is retired), a failed action faint; key passes team and
 *     assists team, thicker, ending in a dot (they were gold); touches team
 *     dots; receptions team when progressive, slate otherwise, a ring in the
 *     box; shots `ShotMap`'s encoding in team; defensive actions team
 *     diamonds, filled when won, outline when lost; heat panel to team.
 * Under 640 px the pitch turns vertical, attacking up, as on the match page.
 *
 * The key is also a filter (2 Nov 2026, author's review, as `MatchMap`):
 * passes by progressive / the rest / failed, progressive passes and carries
 * by completed / failed, key passes / assists, receptions by progressive /
 * the rest / in the box, shots by goal / on target / off target, defensive
 * actions by won / lost. Zones of a heat display are never filtered. A mode
 * or display switch clears it.
 *
 * Pass groups (12 Nov 2026, author's request): Pases and Progresivos open on
 * "Grupos", the season's five most repeated kinds of open-play pass
 * (`maps.pass_groups`, src/export/pass_groups.py), each one bent team arrow,
 * thicker the more passes; "Todos" is the raw map as before. A click or Enter
 * on a group shows its passes, one by one, with the group arrow drawn
 * translucent on top of them; "<- Todos los tipos" or Escape goes back. The
 * groups are fixed for the season and recounted for the match filter, so a
 * type keeps its number.
 * Arrows bend like `PassFlows` (`lib/viz/arrows.ts`), with a fixed-size head.
 */

import { memo, useEffect, useMemo, useRef, useState, type FocusEvent, type KeyboardEvent, type MouseEvent, type ReactNode } from "react";

import { dec, num, pct } from "@/lib/format";
import {
  PLAYER_MAP_MODES,
  defensiveActionType,
  matchExplorer,
  matchHover,
  player as copy,
  playerMapModes,
  sequenceActionType,
  shotBodyPart,
  shotOutcome,
  viz,
  type PlayerMapMode,
} from "@/lib/labels";
import { bentArrow } from "@/lib/viz/arrows";
import { PITCH_VIEWBOX, project, zoneId, zoneRect, type Orientation } from "@/lib/viz/pitch";
import { heatOpacity, linear } from "@/lib/viz/scale";
import { setVista, useVista } from "@/lib/vista";
import type { GroupView, GroupsView, MapView } from "@/lib/data/playerFilter";
import { PASS_FLAG, RX_FLAG, type CarryRow, type PassRow, type PlayerMatch, type ReceptionRow } from "@/lib/data/types";

import { HoverCard } from "../viz/HoverCard";
import { PitchLines } from "../viz/Pitch";

/* -- What a mark is ---------------------------------------------------------- */

type Geometry =
  | {
      kind: "arrow";
      x: number;
      y: number;
      ex: number;
      ey: number;
      /** `rest` is the quiet population of the pass map. */
      tone: "team" | "rest";
      width: number;
      dotted?: boolean;
      failed?: boolean;
      /** An assist: thicker, ending in a dot. */
      assist?: boolean;
    }
  | { kind: "dot"; x: number; y: number; r: number; quiet?: boolean; ring?: boolean }
  | { kind: "shot"; x: number; y: number; xg: number; outcome: string }
  | { kind: "diamond"; x: number; y: number; won: boolean }
  | { kind: "zone"; zone: number; value: number }
  /** A pass group: a bent arrow, width and opacity by its count. */
  | { kind: "group"; x: number; y: number; ex: number; ey: number; rank: number; width: number; opacity: number };

interface Item {
  g: Geometry;
  title: string;
  line: string;
  s: number | null;
  /** The key entries this mark belongs to (the legend filter). Zones have
      none and are never filtered out: the heat is the backdrop. */
  cats?: string[];
}

/** A key entry: its mark, its words, and the filter it toggles (null: a
    note, not a filter). */
type KeyItem = { mark: ReactNode; text: string; cat: string | null };

/** The modes with a heat-or-events switch, and where each one opens. */
type HeatMode = "toques" | "recepciones" | "defensivas";
type Display = "heat" | "events";
const DEFAULT_DISPLAY: Record<HeatMode, Display> = {
  toques: "heat",
  recepciones: "heat",
  // The match page draws defensive actions as marks; heat is the extra.
  defensivas: "events",
};
const isHeatMode = (m: PlayerMapMode): m is HeatMode => m in DEFAULT_DISPLAY;

/** The modes with a groups-or-every-pass switch; both open on the groups. */
type GroupMode = "pases" | "progresivos";
type GroupDisplay = "groups" | "events";
const isGroupMode = (m: PlayerMapMode): m is GroupMode => m === "pases" || m === "progresivos";

/** Group arrows: width and opacity by count, relative to the largest shown. */
const GROUP_WIDTH: readonly [number, number] = [0.55, 1.6];
const GROUP_OPACITY: readonly [number, number] = [0.5, 0.9];
const groupPath = (o: Orientation, g: { x: number; y: number; ex: number; ey: number }) =>
  bentArrow(project(o, g.x, g.y), project(o, g.ex, g.ey), { bend: 0.1, bendRange: [0.6, 4], endGap: 0.6 });

const isProgressive = (r: PassRow) => (r[4] & PASS_FLAG.progressive) !== 0;
const isAssist = (r: PassRow) => (r[4] & PASS_FLAG.assist) !== 0;
const isRxProgressive = (r: ReceptionRow) => (r[2] & RX_FLAG.progressive) !== 0;

/** `ShotMap`'s radius law: area proportional to xG. */
const SHOT = { base: 0.75, k: 3.3 };
const ON_TARGET = new Set(["goal", "saved", "woodwork"]);
const shotRadius = (xg: number) => SHOT.base + Math.sqrt(Math.max(0, xg)) * SHOT.k;

/** The defence type pills' order: the handoff's chip order. */
const TYPE_ORDER = ["ball_recovery", "clearance", "aerial", "tackle", "challenge", "attempted_tackle", "interception", "blocked_pass"];

/** Invisible hit sizes, in metres: a 0.3 m line or a 0.6 m dot is no target. */
const HIT_LINE = 1.6;
const HIT_DOT = 1.1;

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

/** The floating card on the mark under the pointer: a zone's centre, else the mark. */
function EventCard({ o, item }: { o: Orientation; item: Item }) {
  const [vx, vy, vw, vh] = PITCH_VIEWBOX[o].split(" ").map(Number);
  let p: { x: number; y: number };
  if (item.g.kind === "zone") {
    const r = zoneRect(o, item.g.zone);
    p = { x: r.x + r.width / 2, y: r.y + r.height / 2 };
  } else if (item.g.kind === "group") {
    p = groupPath(o, item.g).mid;
  } else {
    p = project(o, item.g.x, item.g.y);
  }
  return <HoverCard x={(p.x - vx) / vw} y={(p.y - vy) / vh} title={item.title} lines={[item.line]} accent="var(--color-team)" />;
}

/** Where a mark sits, for its focus ring. */
function anchor(o: Orientation, g: Geometry): { x: number; y: number; r: number } | null {
  if (g.kind === "zone") return null;
  const p = project(o, g.x, g.y);
  if (g.kind === "group") {
    const mid = groupPath(o, g).mid;
    return { ...mid, r: 2.2 };
  }
  const r = g.kind === "shot" ? shotRadius(g.xg) + 0.9 : g.kind === "arrow" ? 1.3 : 1.5;
  return { ...p, r };
}

export function EventMap({
  view,
  matches,
  touchTypes,
  openedS = null,
  onOpenSequence,
}: {
  view: MapView;
  matches: PlayerMatch[];
  touchTypes: string[];
  openedS?: number | null;
  onOpenSequence: (s: number) => void;
}) {
  const o: Orientation = useNarrow() ? "vertical" : "horizontal";
  const mode = useVista();
  const c = view.counts;
  const H = copy.hover;

  const [displays, setDisplays] = useState(DEFAULT_DISPLAY);
  const display: Display = isHeatMode(mode) ? displays[mode] : "events";
  const heat = display === "heat";
  const [defenceType, setDefenceType] = useState<string | null>(null);

  // Pass groups: the display per mode, and the group whose passes are open.
  const [groupDisplays, setGroupDisplays] = useState<Record<GroupMode, GroupDisplay>>({ pases: "groups", progresivos: "groups" });
  const groupSet: GroupsView | null =
    mode === "pases" ? view.groups.passes : mode === "progresivos" ? view.groups.progressive : null;
  const hasGroups = groupSet !== null && groupSet.groups.length > 0;
  const grouped = isGroupMode(mode) && hasGroups && groupDisplays[mode] === "groups";
  // Keyed by mode, so switching mode closes it without an effect.
  const [openAt, setOpenAt] = useState<{ mode: PlayerMapMode; rank: number } | null>(null);
  const openGroup: GroupView | null =
    grouped && openAt?.mode === mode ? (groupSet!.groups.find((g) => g.rank === openAt.rank) ?? null) : null;
  const groupDisplay: GroupDisplay = grouped ? "groups" : "events";

  /** "J5 · LEV (L) · 57'". */
  const context = (m: number, minute: number | null) => {
    const match = matches[m];
    return H.context(match.matchday, match.opponent_abbr, match.is_home, minute);
  };

  const passItem = (r: PassRow, g: Geometry): Item => {
    const done = (r[4] & PASS_FLAG.completed) !== 0;
    const title = isAssist(r)
      ? H.assist
      : (r[4] & PASS_FLAG.keyPass) !== 0
        ? H.keyPass
        : isProgressive(r)
          ? H.progressivePass
          : H.pass;
    // A failed action earns 0 xT by construction; the line says "Fallado".
    const result = done ? [H.completed, r[6] === null ? null : H.xt(dec(r[6], 3))] : [H.failed];
    // Legend filter: progressive or the rest; key pass or assist; failed.
    const cats = [
      isProgressive(r) ? "progressive" : "rest",
      isAssist(r) ? "assist" : "key",
      done ? "done" : "failed",
    ];
    return { g, title, line: [context(r[5], r[7]), ...result.filter(Boolean)].join(" · "), s: r[8], cats };
  };
  const arrowOf = (r: PassRow | CarryRow, extra: Partial<Extract<Geometry, { kind: "arrow" }>>): Geometry => ({
    kind: "arrow",
    x: r[0],
    y: r[1],
    ex: r[2],
    ey: r[3],
    tone: "team",
    width: 0.3,
    ...extra,
  });

  const defenceCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const a of view.defence) counts.set(a.type, (counts.get(a.type) ?? 0) + 1);
    const rank = (t: string) => (TYPE_ORDER.includes(t) ? TYPE_ORDER.indexOf(t) : 99);
    return [...counts.entries()].sort((a, b) => rank(a[0]) - rank(b[0]) || b[1] - a[1]);
  }, [view.defence]);

  // The marks of the current display, in match order (the keyboard's order).
  const allItems: Item[] = useMemo(() => {
    const zoneItems = (cells: { zone_id: number; value: number }[], say: (n: number) => string): Item[] => {
      const total = cells.reduce((a, z) => a + z.value, 0);
      return [...cells]
        .filter((z) => z.value > 0)
        .sort((a, b) => a.zone_id - b.zone_id)
        .map((z) => ({
          g: { kind: "zone", zone: z.zone_id, value: z.value } as Geometry,
          title: say(z.value),
          line: viz.zoneHover.share(pct((z.value / total) * 100, 0)),
          s: null,
        }));
    };
    if (grouped && groupSet) {
      if (openGroup) {
        // One group's passes, drawn as the raw map of this mode draws them.
        return openGroup.members.map((r) => {
          const done = (r[4] & PASS_FLAG.completed) !== 0;
          return passItem(r, arrowOf(r, mode === "pases" && !isProgressive(r) ? { tone: "rest", width: 0.22, failed: !done } : { failed: !done }));
        });
      }
      const maxN = groupSet.groups.reduce((m, g) => Math.max(m, g.members.length), 0);
      const width = linear([0, maxN], GROUP_WIDTH);
      const opacity = linear([0, maxN], GROUP_OPACITY);
      return groupSet.groups.map((g) => {
        const n = g.members.length;
        return {
          g: { kind: "group", x: g.x, y: g.y, ex: g.end_x, ey: g.end_y, rank: g.rank, width: width(n), opacity: opacity(n) } as Geometry,
          title: copy.groups.title(g.rank, num(n)),
          line: copy.groups.line(pct((g.completed / n) * 100, 0), pct((g.progressive / n) * 100, 0), dec(g.length, 0)),
          s: null,
        };
      });
    }
    switch (mode) {
      case "pases":
        return view.passes.map((r) => {
          const done = (r[4] & PASS_FLAG.completed) !== 0;
          return passItem(r, arrowOf(r, isProgressive(r) ? { failed: !done } : { tone: "rest", width: 0.18, failed: !done }));
        });
      case "progresivos":
        return view.progressive.map((r) => passItem(r, arrowOf(r, { failed: (r[4] & PASS_FLAG.completed) === 0 })));
      case "conducciones":
        return view.carries.map((r) => ({
          g: arrowOf(r, { width: 0.45, dotted: true, failed: r[4] !== 1 }),
          title: H.carry,
          line: [context(r[5], r[7]), r[4] === 1 ? (r[6] === null ? H.completed : H.xt(dec(r[6], 3))) : H.carryLost].join(" · "),
          s: r[8],
          cats: [r[4] === 1 ? "done" : "failed"],
        }));
      case "pases-clave":
        return view.keyPasses.map((r) =>
          passItem(r, arrowOf(r, isAssist(r) ? { width: 0.5, assist: true } : { failed: (r[4] & PASS_FLAG.completed) === 0 })),
        );
      case "toques":
        if (heat) return zoneItems(view.touchZones, viz.zoneHover.touches);
        return view.touches.map(([x, y, t, m, minute, s]) => ({
          g: { kind: "dot", x, y, r: 0.6 } as Geometry,
          title: sequenceActionType(touchTypes[t] ?? ""),
          line: [context(m, minute), H.touch].join(" · "),
          s,
        }));
      case "recepciones": {
        // Heat: the zones, then the progressive dots over them (README-PLAYER
        // §3b). Events: every reception.
        const rows = heat ? view.receptions.filter(isRxProgressive) : view.receptions;
        const dots = rows.map((r) => ({
          g: (isRxProgressive(r)
            ? { kind: "dot", x: r[0], y: r[1], r: 0.9, ring: (r[2] & RX_FLAG.inBox) !== 0 }
            : { kind: "dot", x: r[0], y: r[1], r: 0.6, quiet: true }) as Geometry,
          title: isRxProgressive(r) ? H.progressiveReception : H.reception,
          line: [context(r[3], r[4]), ...((r[2] & RX_FLAG.inBox) !== 0 ? [H.inBox] : [])].join(" · "),
          s: r[5],
          cats: [
            isRxProgressive(r) ? "progressive" : "rest",
            ...((r[2] & RX_FLAG.inBox) !== 0 ? ["box"] : []),
          ],
        }));
        return heat ? [...zoneItems(view.receptionZones, viz.zoneHover.receptions), ...dots] : dots;
      }
      case "tiros":
        return view.shots.map((s) => ({
          g: { kind: "shot", x: s.x, y: s.y, xg: s.xg, outcome: s.outcome } as Geometry,
          title: `${shotOutcome(s.outcome)} · ${dec(s.xg, 2)} xG`,
          line: [
            context(matches.findIndex((m) => m.match_id === s.match_id), s.minute),
            shotBodyPart(s.body_part).toLowerCase(),
          ].join(" · "),
          s: s.s,
          // On target includes goals, as in the match totals.
          cats: [...(s.outcome === "goal" ? ["goal"] : []), ON_TARGET.has(s.outcome) ? "on_target" : "off_target"],
        }));
      case "defensivas": {
        const rows = view.defence.filter((d) => defenceType === null || d.type === defenceType);
        if (heat) {
          const by = new Map<number, number>();
          for (const d of rows) {
            const z = zoneId(d.x, d.y);
            by.set(z, (by.get(z) ?? 0) + 1);
          }
          return zoneItems([...by].map(([zone_id, value]) => ({ zone_id, value })), viz.zoneHover.defence);
        }
        return rows.map((d) => ({
          g: { kind: "diamond", x: d.x, y: d.y, won: d.outcome === "won" } as Geometry,
          title: defensiveActionType(d.type),
          line: [context(d.m, d.minute), d.outcome === "won" ? copy.legendWon : copy.legendLost].join(" · "),
          s: d.s,
          cats: [d.outcome === "won" ? "won" : "lost"],
        }));
      }
    }
    // `context` and the builders read only `matches` and `touchTypes`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, heat, view, matches, touchTypes, defenceType, grouped, groupSet, openGroup]);

  // The legend filter (2 Nov 2026, as on the match page): one key entry's
  // category, or null for everything. Keyed by mode and display, so
  // switching either clears it without an effect.
  const legendAt = `${mode}:${display}:${groupDisplay}:${openGroup?.rank ?? ""}`;
  const [legend, setLegend] = useState<{ at: string; cat: string | null }>({ at: legendAt, cat: null });
  const legendCat = legend.at === legendAt ? legend.cat : null;
  const toggleCat = (cat: string) => setLegend({ at: legendAt, cat: legendCat === cat ? null : cat });
  const items = useMemo(
    () => (legendCat === null ? allItems : allItems.filter((it) => it.g.kind === "zone" || it.cats?.includes(legendCat))),
    [allItems, legendCat],
  );

  // Hover, focus and the tab stop are keyed by what is drawn, so a mode
  // switch drops them without an effect.
  const drawn = `${mode}:${display}:${groupDisplay}:${openGroup?.rank ?? ""}:${defenceType ?? ""}:${legendCat ?? ""}`;
  const [cursor, setCursor] = useState<{ at: string; active: number | null; focus: number; keyboard: boolean }>({
    at: drawn,
    active: null,
    focus: 0,
    keyboard: false,
  });
  const live = cursor.at === drawn ? cursor : { at: drawn, active: null, focus: 0, keyboard: false };
  const svgRef = useRef<SVGSVGElement>(null);

  const indexOf = (e: { target: EventTarget }) => {
    const el = (e.target as Element).closest?.("[data-i]");
    return el ? Number(el.getAttribute("data-i")) : null;
  };
  const focusMark = (i: number) => {
    setCursor({ at: drawn, active: i, focus: i, keyboard: true });
    svgRef.current?.querySelector<SVGGElement>(`[data-i="${i}"]`)?.focus();
  };
  const open = (i: number | null) => {
    const g = i === null ? null : items[i]?.g;
    if (g?.kind === "group") {
      setOpenAt({ mode, rank: g.rank });
      return;
    }
    const s = i === null ? null : (items[i]?.s ?? null);
    if (s !== null) onOpenSequence(s);
  };

  function onKeyDown(e: KeyboardEvent) {
    const i = indexOf(e);
    if (i === null) return;
    let next: number | null = null;
    if (e.key === "ArrowRight" || e.key === "ArrowDown") next = Math.min(items.length - 1, i + 1);
    else if (e.key === "ArrowLeft" || e.key === "ArrowUp") next = Math.max(0, i - 1);
    else if (e.key === "Escape" && openGroup) {
      e.preventDefault();
      setOpenAt(null);
      return;
    } else if (e.key === "Home") next = 0;
    else if (e.key === "End") next = items.length - 1;
    else if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      open(i);
      return;
    }
    if (next !== null) {
      e.preventDefault();
      focusMark(next);
    }
  }

  const hot = live.active !== null ? (items[live.active] ?? null) : null;
  const ring = live.active !== null && live.keyboard ? anchor(o, items[live.active]?.g ?? { kind: "zone", zone: 0, value: 0 }) : null;
  const zoneMax = items.reduce((m, it) => (it.g.kind === "zone" ? Math.max(m, it.g.value) : m), 0);
  const hasZones = zoneMax > 0;
  const title = playerMapModes[mode].title;

  const shown =
    mode === "pases" ? view.passes.length
    : mode === "progresivos" ? view.progressive.length
    : mode === "conducciones" ? view.carries.length
    : mode === "pases-clave" ? view.keyPasses.length
    : mode === "tiros" ? view.shots.length
    : mode === "defensivas" ? view.defence.length
    : mode === "toques" ? c.touches
    : c.receptions;
  const total =
    mode === "pases" ? c.passes
    : mode === "progresivos" ? c.progressive
    : mode === "conducciones" ? c.carries
    : mode === "pases-clave" ? c.keyPasses
    : shown;
  const empty = total === 0;

  return (
    <article className="flex h-full flex-col rounded-panel bg-panel p-5 sm:p-7">
      <h2 className="text-[22px] font-semibold tracking-[-0.02em]">{title}</h2>
      <p className="mt-1 text-[14px] text-slate">
        {openGroup
          ? copy.groups.openCaption(openGroup.rank, num(openGroup.members.length))
          : grouped && groupSet
            ? (() => {
                const covered = groupSet.groups.reduce((a, g) => a + g.members.length, 0);
                return copy.groups.caption(
                  mode === "progresivos",
                  groupSet.groups.length,
                  num(covered),
                  num(groupSet.eligible),
                  pct((covered / Math.max(1, groupSet.eligible)) * 100, 0),
                );
              })()
            : copy.mapCaption(mode, num(shown), num(total), shown < total, display)}
      </p>

      <div role="group" aria-label={copy.mapModesLabel} className="mt-4 flex flex-wrap gap-1.5">
        {PLAYER_MAP_MODES.map((m) => (
          <Pill key={m} pressed={m === mode} onClick={() => setVista(m)}>
            {playerMapModes[m].pill}
          </Pill>
        ))}
      </div>

      {isGroupMode(mode) && hasGroups && (
        <div role="group" aria-label={copy.mapDisplay.label} className="mt-2 flex flex-wrap items-center gap-1.5">
          <span className="mr-1 text-[13px] text-slate">{copy.mapDisplay.label}</span>
          {(["groups", "events"] as const).map((d) => (
            <Pill key={d} small pressed={groupDisplay === d} onClick={() => setGroupDisplays((prev) => ({ ...prev, [mode]: d }))}>
              {d === "groups" ? copy.mapDisplay.groups : copy.mapDisplay.allPasses}
            </Pill>
          ))}
          {openGroup && (
            <button
              type="button"
              onClick={() => setOpenAt(null)}
              className="ml-2 rounded-full px-2 py-1 text-[13px] font-semibold text-team underline-offset-4 hover:underline focus-visible:underline"
            >
              {copy.groups.back}
            </button>
          )}
        </div>
      )}

      {isHeatMode(mode) && (
        <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-2">
          {isHeatMode(mode) && (
            <div role="group" aria-label={copy.mapDisplay.label} className="flex flex-wrap items-center gap-1.5">
              <span className="mr-1 text-[13px] text-slate">{copy.mapDisplay.label}</span>
              {(["heat", "events"] as const).map((d) => (
                <Pill key={d} small pressed={display === d} onClick={() => setDisplays((prev) => ({ ...prev, [mode]: d }))}>
                  {copy.mapDisplay[d]}
                </Pill>
              ))}
            </div>
          )}
          {mode === "defensivas" && (
            <div role="group" aria-label={matchExplorer.filterLabel} className="flex flex-wrap gap-1.5">
              {[[null, view.defence.length] as const, ...defenceCounts].map(([type, n]) => (
                <Pill key={type ?? "all"} small pressed={type === defenceType} onClick={() => setDefenceType(type)}>
                  {type === null ? matchExplorer.filterAll(n) : matchExplorer.filterType(defensiveActionType(type), n)}
                </Pill>
              ))}
            </div>
          )}
        </div>
      )}

      <div className="mt-4 flex-1">
        <div className={o === "vertical" ? "relative mx-auto w-full max-w-[360px]" : "relative"}>
        <svg
          ref={svgRef}
          viewBox={PITCH_VIEWBOX[o]}
          width="100%"
          role="group"
          aria-label={copy.mapLabel(title, items.length)}
          className="block"
          onMouseOver={(e: MouseEvent) => {
            const i = indexOf(e);
            if (i !== null) setCursor((cur) => ({ ...(cur.at === drawn ? cur : live), at: drawn, active: i, keyboard: false }));
          }}
          onMouseLeave={() => setCursor((cur) => ({ ...(cur.at === drawn ? cur : live), at: drawn, active: null }))}
          onClick={(e: MouseEvent) => open(indexOf(e))}
          onFocus={(e: FocusEvent) => {
            const i = indexOf(e);
            if (i !== null)
              setCursor({ at: drawn, active: i, focus: i, keyboard: (e.target as Element).matches(":focus-visible") });
          }}
          onBlur={() => setCursor((cur) => ({ ...cur, keyboard: false }))}
          onKeyDown={onKeyDown}
        >
          <defs>
            <marker id="event-head" viewBox="0 0 10 10" refX={8} refY={5} markerWidth={4} markerHeight={4} orient="auto-start-reverse">
              <path d="M0,1.5 L8.5,5 L0,8.5 z" fill="var(--color-team)" />
            </marker>
            {/* The group arrows' head: fixed size in pitch metres, so a big
                group gets a thicker shaft, not a bigger head. */}
            <marker id="group-head" viewBox="0 0 10 10" refX={8} refY={5} markerWidth={3.2} markerHeight={3.2} markerUnits="userSpaceOnUse" orient="auto-start-reverse">
              <path d="M0,1 L9,5 L0,9 z" fill="var(--color-team)" />
            </marker>
          </defs>
          {hasZones &&
            items.map((it, i) =>
              it.g.kind === "zone" ? (
                <rect key={`h${i}`} {...zoneRect(o, it.g.zone)} fill="var(--color-team)" fillOpacity={heatOpacity(it.g.value, zoneMax)} />
              ) : null,
            )}
          <PitchLines orientation={o} color={hasZones ? "var(--color-ink)" : "var(--color-chalk)"} opacity={hasZones ? 0.45 : 1} cased={hasZones} />

          <MarkLayer items={items} o={o} focus={live.focus} openedS={openedS} />
          {openGroup && (
            // The group over its own passes: what they were summarised as.
            // On top, or 200+ passes bury it; translucent and pointer-blind,
            // so every pass under it is still hoverable.
            <path
              d={groupPath(o, { x: openGroup.x, y: openGroup.y, ex: openGroup.end_x, ey: openGroup.end_y }).d}
              fill="none"
              stroke="var(--color-team)"
              strokeOpacity={0.4}
              strokeWidth={1.4}
              strokeLinecap="round"
              markerEnd="url(#group-head)"
              pointerEvents="none"
              aria-hidden="true"
            />
          )}
          {hot && (
            <Highlight o={o} g={hot.g} />
          )}
          {ring && (
            <circle cx={ring.x} cy={ring.y} r={ring.r} fill="none" stroke="var(--color-ink)" strokeWidth={0.5} pointerEvents="none" />
          )}
        </svg>
        {/* The pointer's card (1 Nov 2026); the keyboard reads the readout below. */}
        {hot && !live.keyboard && <EventCard o={o} item={hot} />}
        </div>
      </div>

      <div aria-live="polite" className="mt-3 min-h-[76px] rounded-row bg-white px-4 py-3">
        {empty ? (
          <p className="text-[14px] text-slate">{copy.mapEmpty}</p>
        ) : hot ? (
          <>
            <p className="text-[15px] font-semibold">{hot.title}</p>
            <p className="text-[14px] text-slate">{hot.line}</p>
            {hot.g.kind === "group" && <p className="mt-1 text-[13px] font-medium text-team">{copy.groups.open}</p>}
            {hot.g.kind !== "zone" && hot.g.kind !== "group" && (
              <p className={`mt-1 text-[13px] font-medium ${hot.s != null ? "text-team" : "text-slate"}`}>
                {hot.s == null ? matchExplorer.noChain : hot.s === openedS ? matchExplorer.opened : matchExplorer.open}
              </p>
            )}
          </>
        ) : (
          <p className="text-[14px] text-slate">{grouped && !openGroup ? copy.groups.idle : copy.legend.hoverRule}</p>
        )}
      </div>

      {!empty && <Key mode={mode} heat={heat} groups={grouped && !openGroup} groupOpen={openGroup !== null} cat={legendCat} onCat={toggleCat} />}
    </article>
  );
}

/** A Pizarra pill: pressed team-filled, the others a tone step. */
function Pill({ pressed, onClick, small = false, children }: { pressed: boolean; onClick: () => void; small?: boolean; children: ReactNode }) {
  return (
    <button
      type="button"
      aria-pressed={pressed}
      onClick={onClick}
      className={`rounded-full font-semibold transition-colors ${small ? "px-3 py-1.5 text-[13px]" : "px-3.5 py-2 text-[14px]"} ${
        pressed ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"
      }`}
    >
      {children}
    </button>
  );
}

/**
 * Every mark, each a labelled button carrying `data-i`. Memoised: a hover
 * re-renders the highlight, not two thousand dots; only the tab stop moves
 * the layer.
 */
const MarkLayer = memo(function MarkLayer({
  items,
  o,
  focus,
  openedS,
}: {
  items: Item[];
  o: Orientation;
  focus: number;
  openedS: number | null;
}) {
  // Big shots first, so the small ones stay on top and reachable; the rest
  // keep match order (the quiet passes are listed in time, drawn first).
  const order = items.map((_, i) => i);
  if (items.some((it) => it.g.kind === "shot")) {
    order.sort((a, b) => ((items[b].g as { xg?: number }).xg ?? 0) - ((items[a].g as { xg?: number }).xg ?? 0));
  } else if (items.some((it) => it.g.kind === "arrow" && it.g.tone === "rest")) {
    order.sort((a, b) => Number(items[a].g.kind === "arrow" && items[a].g.tone !== "rest") - Number(items[b].g.kind === "arrow" && items[b].g.tone !== "rest"));
  }
  return (
    <g>
      {order.map((i) => {
        const it = items[i];
        return (
          <g
            key={i}
            data-i={i}
            role="button"
            tabIndex={i === focus ? 0 : -1}
            aria-label={it.g.kind === "group" ? `${it.title}. ${it.line}. ${copy.groups.open}` : matchExplorer.markLabel(it.title, it.line, it.s != null)}
            className={`outline-none ${it.s != null || it.g.kind === "group" ? "cursor-pointer" : ""}`}
          >
            <Mark o={o} g={it.g} opened={openedS !== null && it.s === openedS} />
          </g>
        );
      })}
    </g>
  );
});

function Mark({ o, g, opened }: { o: Orientation; g: Geometry; opened: boolean }) {
  switch (g.kind) {
    case "zone":
      // The fill is drawn under the pitch lines; this is the target.
      return <rect {...zoneRect(o, g.zone)} fill="transparent" />;
    case "group": {
      const { d } = groupPath(o, g);
      return (
        <>
          <path d={d} fill="none" stroke="transparent" strokeWidth={Math.max(3, g.width * 2.4)} />
          <path d={d} fill="none" stroke="var(--color-team)" strokeOpacity={g.opacity} strokeWidth={g.width} strokeLinecap="round" markerEnd="url(#group-head)" />
        </>
      );
    }
    case "arrow": {
      const from = project(o, g.x, g.y);
      const to = project(o, g.ex, g.ey);
      const rest = g.tone === "rest";
      return (
        <>
          <line x1={from.x} y1={from.y} x2={to.x} y2={to.y} stroke="transparent" strokeWidth={HIT_LINE} strokeLinecap="round" />
          <line
            x1={from.x}
            y1={from.y}
            x2={to.x}
            y2={to.y}
            stroke={rest ? "var(--color-slate)" : "var(--color-team)"}
            strokeOpacity={opened ? 1 : rest ? (g.failed ? 0.18 : 0.4) : g.failed ? 0.32 : g.dotted ? 0.95 : 0.75}
            strokeWidth={g.width * (opened ? 1.8 : 1)}
            strokeLinecap="round"
            strokeDasharray={g.dotted ? "0.05 0.95" : undefined}
            markerEnd={rest || g.assist ? undefined : "url(#event-head)"}
          />
          {g.assist && <circle cx={to.x} cy={to.y} r={0.8} fill="var(--color-team)" />}
          {opened && <circle cx={from.x} cy={from.y} r={1.3} fill="none" stroke="var(--color-ink)" strokeWidth={0.35} strokeDasharray="0.1 0.7" strokeLinecap="round" />}
        </>
      );
    }
    case "dot": {
      const p = project(o, g.x, g.y);
      return (
        <>
          <circle cx={p.x} cy={p.y} r={HIT_DOT} fill="transparent" />
          {g.ring && <circle cx={p.x} cy={p.y} r={1.4} fill="none" stroke="var(--color-team)" strokeWidth={0.3} />}
          <circle
            cx={p.x}
            cy={p.y}
            r={g.r}
            fill={g.quiet ? "var(--color-slate)" : "var(--color-team)"}
            fillOpacity={g.quiet ? 0.45 : g.r > 0.8 ? 1 : 0.5}
            stroke={g.r > 0.8 ? "white" : "none"}
            strokeWidth={0.15}
          />
          {opened && <circle cx={p.x} cy={p.y} r={1.5} fill="none" stroke="var(--color-ink)" strokeWidth={0.35} strokeDasharray="0.1 0.7" strokeLinecap="round" />}
        </>
      );
    }
    case "shot": {
      const p = project(o, g.x, g.y);
      const r = shotRadius(g.xg);
      return (
        <>
          <circle cx={p.x} cy={p.y} r={Math.max(r, 1.8)} fill="transparent" />
          <circle
            cx={p.x}
            cy={p.y}
            r={r}
            fill="var(--color-team)"
            fillOpacity={g.outcome === "goal" ? 1 : ON_TARGET.has(g.outcome) ? 0.45 : 0}
            stroke="var(--color-team)"
            strokeWidth={0.35}
          />
          {opened && <circle cx={p.x} cy={p.y} r={r + 0.9} fill="none" stroke="var(--color-ink)" strokeWidth={0.35} strokeDasharray="0.1 0.7" strokeLinecap="round" />}
        </>
      );
    }
    case "diamond": {
      const p = project(o, g.x, g.y);
      const h = 0.7;
      return (
        <>
          <circle cx={p.x} cy={p.y} r={1.8} fill="transparent" />
          <rect
            x={p.x - h}
            y={p.y - h}
            width={h * 2}
            height={h * 2}
            transform={`rotate(45 ${p.x} ${p.y})`}
            fill="var(--color-team)"
            fillOpacity={g.won ? 0.8 : 0}
            stroke="var(--color-team)"
            strokeWidth={0.28}
          />
          {opened && <circle cx={p.x} cy={p.y} r={1.6} fill="none" stroke="var(--color-ink)" strokeWidth={0.35} strokeDasharray="0.1 0.7" strokeLinecap="round" />}
        </>
      );
    }
  }
}

/** The mark under the cursor or the keyboard, redrawn loud on top. */
function Highlight({ o, g }: { o: Orientation; g: Geometry }) {
  if (g.kind === "zone") {
    return <rect {...zoneRect(o, g.zone)} fill="none" stroke="var(--color-ink)" strokeWidth={0.4} pointerEvents="none" />;
  }
  if (g.kind === "group") {
    return (
      <path
        d={groupPath(o, g).d}
        fill="none"
        stroke="var(--color-team)"
        strokeWidth={g.width + 0.35}
        strokeLinecap="round"
        markerEnd="url(#group-head)"
        pointerEvents="none"
      />
    );
  }
  if (g.kind === "arrow") {
    const from = project(o, g.x, g.y);
    const to = project(o, g.ex, g.ey);
    return (
      <line
        x1={from.x}
        y1={from.y}
        x2={to.x}
        y2={to.y}
        stroke="var(--color-team)"
        strokeWidth={Math.max(g.width * 2, 0.55)}
        strokeLinecap="round"
        markerEnd="url(#event-head)"
        pointerEvents="none"
      />
    );
  }
  const a = anchor(o, g)!;
  return <circle cx={a.x} cy={a.y} r={a.r} fill="none" stroke="var(--color-ink)" strokeWidth={0.35} pointerEvents="none" />;
}

/**
 * The key under the map, in words and real marks. Every entry that names a
 * kind of mark is also a quiet filter button (2 Nov 2026, the match page's
 * `MatchMap` legend): a click keeps only that kind, a second click clears
 * it; the hint shows only while an entry is hovered or focused. Notes (the
 * size rule, the heat ramp, the progressive rule) are not buttons.
 */
function Key({
  mode,
  heat,
  groups = false,
  groupOpen = false,
  cat,
  onCat,
}: {
  mode: PlayerMapMode;
  heat: boolean;
  /** The groups display: the width rule and what a group is. */
  groups?: boolean;
  /** One group's passes: the mode's key, plus the faded group behind. */
  groupOpen?: boolean;
  cat: string | null;
  onCat: (cat: string) => void;
}) {
  const [hint, setHint] = useState<string | null>(null);
  const L = copy.legend;
  const V = viz.legend;
  const sw = (child: ReactNode, w = 14) => (
    <svg viewBox={`0 0 ${w} 12`} width={w} height="12" aria-hidden="true" className="mr-1.5 inline-block shrink-0">
      {child}
    </svg>
  );
  const line = (opts: { dash?: string; opacity?: number; color?: string; dot?: boolean } = {}) =>
    sw(
      <>
        <line x1="1" y1="6" x2="19" y2="6" stroke={opts.color ?? "var(--color-team)"} strokeOpacity={opts.opacity ?? 1} strokeWidth="2" strokeLinecap="round" strokeDasharray={opts.dash} />
        {opts.dot && <circle cx="19" cy="6" r="2.4" fill="var(--color-team)" />}
      </>,
      22,
    );
  const dot = (fill: string, opacity = 1, ring = false) =>
    sw(
      <>
        {ring && <circle cx="6" cy="6" r="5.2" fill="none" stroke="var(--color-team)" strokeWidth="1" />}
        <circle cx="6" cy="6" r={ring ? 3 : 4} fill={fill} fillOpacity={opacity} />
      </>,
    );
  const ramp = (
    <span aria-hidden="true" className="mr-1.5 inline-block h-1.5 w-12 rounded-full bg-[linear-gradient(90deg,var(--color-panel-deep),var(--color-team))]" />
  );
  const k = (mark: ReactNode, text: string, cat: string | null = null): KeyItem => ({ mark, text, cat });
  const failed = k(line({ opacity: 0.32 }), L.failed, "failed");
  const heatRamp = k(ramp, `${V.low} → ${V.high}`);

  const groupKey = sw(
    <>
      <line x1="1" y1="6" x2="15" y2="6" stroke="var(--color-team)" strokeOpacity={0.9} strokeWidth="4" strokeLinecap="round" />
      <path d="M15,1.5 L21,6 L15,10.5 z" fill="var(--color-team)" />
    </>,
    22,
  );
  const backdrop = k(sw(<line x1="1" y1="6" x2="21" y2="6" stroke="var(--color-team)" strokeOpacity={0.4} strokeWidth="4" strokeLinecap="round" />, 22), copy.groups.backdrop);
  const items: KeyItem[] = groups
    ? [k(groupKey, copy.groups.width), k(null, copy.groups.rule)]
    : groupOpen && mode === "pases" ? [k(line(), V.progressivePass, "progressive"), k(line({ color: "var(--color-slate)", opacity: 0.6 }), L.restPasses, "rest"), failed, backdrop]
    : groupOpen ? [k(line(), V.progressivePass, "done"), failed, backdrop]
    : mode === "pases" ? [k(line(), V.progressivePass, "progressive"), k(line({ color: "var(--color-slate)", opacity: 0.6 }), L.restPasses, "rest"), failed]
    : mode === "progresivos" ? [k(line(), V.progressivePass, "done"), failed, k(null, L.progressiveRule)]
    : mode === "conducciones" ? [k(line({ dash: "0.1 3.5" }), V.carry, "done"), failed, k(null, L.progressiveRule)]
    : mode === "pases-clave" ? [k(line(), L.keyPass, "key"), k(line({ dot: true }), L.assist, "assist")]
    : mode === "toques" ? (heat ? [heatRamp] : [k(dot("var(--color-team)", 0.5), L.touchDot)])
    : mode === "recepciones"
      ? [
          heat ? k(ramp, L.receptionZones) : k(dot("var(--color-slate)", 0.45), L.receptionAll, "rest"),
          k(dot("var(--color-team)"), L.receptionDot, "progressive"),
          k(dot("var(--color-team)", 1, true), L.receptionRing, "box"),
        ]
    : mode === "tiros"
      ? [
          k(dot("var(--color-team)"), V.shotGoal, "goal"),
          k(sw(<circle cx="6" cy="6" r="4.5" fill="var(--color-team)" fillOpacity="0.45" stroke="var(--color-team)" strokeWidth="1.2" />), V.shotOn, "on_target"),
          k(sw(<circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--color-team)" strokeWidth="1.2" />), V.shotOff, "off_target"),
          k(null, matchExplorer.legend.size),
        ]
    : heat ? [heatRamp]
    : [
        k(sw(<rect x="3" y="3" width="6" height="6" transform="rotate(45 6 6)" fill="var(--color-team)" fillOpacity="0.8" stroke="var(--color-team)" />), matchExplorer.legend.won, "won"),
        k(sw(<rect x="3" y="3" width="6" height="6" transform="rotate(45 6 6)" fill="none" stroke="var(--color-team)" strokeWidth="1.2" />), matchExplorer.legend.lost, "lost"),
      ];

  const on = items.find((it) => it.cat !== null && it.cat === cat);
  const filters = items.filter((it) => it.cat !== null).length > 1;

  return (
    <div className="mt-3 flex flex-wrap items-center gap-x-5 gap-y-1 text-[13px] text-slate">
      <ul className="contents">
        {items.map((it) => (
          <li key={it.text} className="flex items-center">
            {it.cat === null || !filters ? (
              <>
                {it.mark}
                {it.text}
              </>
            ) : (
              <button
                type="button"
                aria-pressed={cat === it.cat}
                onClick={() => onCat(it.cat!)}
                onMouseEnter={() => setHint(it.cat)}
                onMouseLeave={() => setHint(null)}
                onFocus={() => setHint(it.cat)}
                onBlur={() => setHint(null)}
                className={`flex cursor-pointer items-center rounded-full underline-offset-4 transition-opacity hover:text-ink hover:underline focus-visible:text-ink focus-visible:underline ${
                  cat === null ? "" : cat === it.cat ? "font-semibold text-team" : "opacity-45"
                }`}
              >
                {it.mark}
                {it.text}
              </button>
            )}
          </li>
        ))}
      </ul>
      <span aria-live="polite" className="text-[12px] text-slate/80">
        {hint !== null ? (hint === cat ? matchHover.filterClear : matchHover.filterHint) : on ? matchHover.filterOn(on.text) : ""}
      </span>
    </div>
  );
}
