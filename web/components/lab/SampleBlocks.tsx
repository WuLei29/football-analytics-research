"use client";

/**
 * SampleBlocks — the four blocks that were placeholders until 26 Dec 2026
 * (md/DATA_LAB.md §9.4).
 *
 * Renders:
 *   `SampleFlows` (1.5) — the zone-to-zone passes of the sample as curved
 *     arrows (`PassFlows`): the most used, or the ones the team uses more
 *     than La Liga does.
 *   `SampleShots` (1.14) — every shot of the sample on the attacking half,
 *     filtered by outcome and by tipo de jugada; a mark opens its play. The
 *     rivals' own goals are marks too (`OwnGoalMark`), counted apart.
 *   `CounterCatalogue` (3.4) — every counter-attack, best xG first, the
 *     chosen one drawn.
 *   `Finishers` (4.8) — who finishes the delivered set pieces: shots, headers,
 *     xG, goals and aerial duels in the rival's box.
 * Props: `team` (slug, for the chain files); the matches of each sample.
 * Data:  `LabMatch.flows / shots / ownGoals / counters / aerials`, `League.flows`
 *        (lab.json, WEB_DATA §10c); chains through `PlayParts`.
 *
 * Deviations: copy inline (the lab demo's rule). 1.5 was specified as one
 * mean arrow per zone; passes out of a zone go both ways, so their mean is a
 * short arrow that describes none of them. Zone to zone is what screen 02
 * already draws. A sample holds hundreds of shots, so the map's marks are
 * half `MatchShots'` size and misses fade behind the goals. The shot map owns its <svg>, as `MatchMap` does: `<Pitch>`
 * is `role="img"` and would hide its buttons.
 */

import { useMemo, useRef, useState, type CSSProperties, type KeyboardEvent, type ReactNode } from "react";

import { dec, num, pct } from "@/lib/format";
import type { LabOwnGoal, LabShot } from "@/lib/data/types";
import { ownGoalLabel, sequenceKind, shotBodyPart, shotOutcome } from "@/lib/labels";
import { matchContext, PLAY_TYPES, sumFlows, type LabMatch } from "@/lib/lab/data";
import { project } from "@/lib/viz/pitch";

import { OwnGoalGlyph, OwnGoalMark } from "@/components/viz/OwnGoalMark";
import { PassFlows, type FlowEdge } from "@/components/viz/PassFlows";
import { PitchLines } from "@/components/viz/Pitch";

import { A_COLOR, B_COLOR, SampleDot, useLab } from "./LabParts";
import { Pills, PlayCard, PlayList, useChain, type PlayRef } from "./PlayParts";

type Which = "A" | "B";
const inkOf = (w: Which) => (w === "A" ? A_COLOR : B_COLOR);
const plural = (n: number, one: string, many: string) => `${num(n)} ${n === 1 ? one : many}`;

function SampleTitle({ which }: { which: Which }) {
  return <p className="flex items-center gap-2 text-[14px] font-medium text-ink"><SampleDot which={which} /> Muestra {which}</p>;
}

// ─── 1.5: passing flows ─────────────────────────────────────────────────────

const FLOW_ARROWS = 30;
type FlowView = "used" | "own";

export function SampleFlows({ a, b }: { a: LabMatch[]; b?: LabMatch[] }) {
  const { league } = useLab();
  const [view, setView] = useState<FlowView>("used");
  const samples = useMemo(() => {
    const lg = league.flows;
    return [a, ...(b ? [b] : [])].map((matches) => {
      const { pairs, total } = sumFlows(matches);
      const origins = new Map<number, number>();
      const rows = [...pairs.values()].map(({ from, to, n }) => {
        origins.set(from, (origins.get(from) ?? 0) + n);
        const share = (100 * n) / total;
        const usual = (100 * (lg.pairs.get(`${from}-${to}`)?.n ?? 0)) / lg.total;
        return { from, to, perMatch: n / matches.length, share, usual };
      });
      const stay = rows.filter((r) => r.from === r.to).reduce((s, r) => s + r.share, 0);
      // `n` is what the arrow's weight reads: per match, or points over La Liga.
      const edges = rows.filter((r) => r.from !== r.to)
        .map((r) => ({ ...r, n: view === "used" ? r.perMatch : r.share - r.usual }))
        .filter((r) => r.n > 0)
        .sort((x, y) => y.n - x.n || x.from - y.from || x.to - y.to)
        .slice(0, FLOW_ARROWS);
      return { edges, origins: [...origins].map(([zone_id, n]) => ({ zone_id, n })), stay, perMatch: total / matches.length };
    });
  }, [a, b, league, view]);
  // Both samples on one scale, so an arrow's weight compares across them.
  const all = samples.flatMap((s) => s.edges.map((e) => e.n));
  const range: [number, number] = [Math.min(...all), Math.max(...all)];

  return (
    <div className="flex flex-col gap-4">
      <Pills label="Flechas" value={view} onChange={setView} options={[["used", "Las más usadas"], ["own", "Las más suyas"]]} />
      <div className={b ? "grid gap-6 md:grid-cols-2" : ""}>
        {samples.map((s, i) => {
          const w: Which = i ? "B" : "A";
          return (
            <figure key={w} className="flex flex-col gap-2" style={w === "B" ? { "--color-team": B_COLOR } as CSSProperties : undefined}>
              {b && <SampleTitle which={w} />}
              <PassFlows
                edges={s.edges} origins={s.origins} minPasses={range[0]} maxPasses={range[1]} orientation="horizontal"
                arrow={w === "B" ? "viz-arrow-flow-b" : undefined}
                title={`Flujos de pase${b ? `, muestra ${w}` : ""}`}
                describe={(e: FlowEdge) => {
                  const r = e as (typeof s.edges)[number];
                  return [`${dec(r.perMatch, 1)} pases por partido`, `${dec(r.share, 1)} de cada 100 pases; en La Liga, ${dec(r.usual, 1)}`];
                }}
              />
              <figcaption className="text-[12px] text-slate">
                {num(s.perMatch)} pases completados en juego abierto por partido; el {pct(s.stay, 0)} se queda en su zona y no se dibuja.
              </figcaption>
            </figure>
          );
        })}
      </div>
      <p className="text-[12px] text-slate">
        {view === "used"
          ? `Las ${FLOW_ARROWS} conexiones entre zonas con más pases por partido: más gruesa y oscura, más pases.`
          : `Las ${FLOW_ARROWS} conexiones que más pesan en su juego en comparación con La Liga, sobre 100 pases de cada equipo: más gruesa y oscura, más diferencia.`}
        {" "}El ataque va hacia la derecha; la banda derecha queda abajo.
      </p>
    </div>
  );
}

// ─── 1.14: shot map ─────────────────────────────────────────────────────────

type ShotRow = LabShot & { key: string; season: string; context: string };
/** `abbr`: the scorer's team. */
type OwnRow = LabOwnGoal & { key: string; season: string; context: string; abbr: string };
type MarkRow = ShotRow | OwnRow;
const isOwn = (m: MarkRow): m is OwnRow => "abbr" in m;
type ShotResult = "all" | "goal" | "on" | "off" | "own";

const ON_TARGET = new Set(["goal", "saved", "woodwork"]);
const isOn = (s: LabShot) => ON_TARGET.has(s.outcome);
const RESULTS: Record<ShotResult, (s: LabShot) => boolean> = {
  all: () => true,
  goal: (s) => s.outcome === "goal",
  on: isOn,
  off: (s) => !isOn(s),
  own: () => false,
};
const OWN_R = 1.1;
/** `MatchShots`' law, area by xG, at about half its size: a season holds forty times the marks. */
const radius = (xg: number) => 0.35 + Math.sqrt(xg) * 1.7;
/** Three tiers, so hundreds of misses stay a texture behind the goals. */
const look = (s: LabShot) =>
  s.outcome === "goal" ? { tier: 2, fill: 1, line: 1 } : isOn(s) ? { tier: 1, fill: 0.3, line: 0.75 } : { tier: 0, fill: 0, line: 0.4 };
/** The drawing stops here; anything further out is counted under it. */
const FROM_X = 66;
const SHOT_VIEWBOX = "-1.5 -3 71 43.5";

const markRadius = (m: MarkRow) => (isOwn(m) ? OWN_R : radius(m.xg));
const shotTitle = (s: MarkRow) => isOwn(s) ? ownGoalLabel(s.minute, s.name, s.abbr) : `${s.name} · ${dec(s.xg, 2)} xG · ${shotOutcome(s.outcome)}`;
const shotLine = (s: MarkRow) => isOwn(s) ? `${s.context} · ${sequenceKind(s.type)} · no es un tiro, sin xG` : `${s.context} · ${s.minute}' · ${sequenceKind(s.type)} · ${shotBodyPart(s.body_part).toLowerCase()}`;

const shotRows = (matches: LabMatch[]): ShotRow[] =>
  matches.flatMap((m) => m.shots.map((s, i) => ({ ...s, key: `${m.id}-${i}`, season: m.season, context: matchContext(m) })));

const ownRows = (matches: LabMatch[]): OwnRow[] =>
  matches.flatMap((m) => m.ownGoals.map((g, i) => ({ ...g, key: `${m.id}-own-${i}`, season: m.season, context: matchContext(m), abbr: m.oppAbbr })));

function ShotPitch({ shots, owns, color, chosen, onPick, label }: { shots: ShotRow[]; owns: OwnRow[]; color: string; chosen: string | null; onPick: (key: string) => void; label: string }) {
  const [active, setActive] = useState<string | null>(null);
  const refs = useRef(new Map<string, SVGElement>());
  const shotsSeen = shots.filter((s) => s.x >= FROM_X);
  // The keyboard walks the shots by date, then the own goals.
  const seen: MarkRow[] = [...shotsSeen, ...owns];
  // Goals on top; within a tier, big chances underneath, so the small ones stay reachable.
  const drawn = [...shotsSeen].sort((x, y) => look(x).tier - look(y).tier || y.xg - x.xg);
  const tab = seen.find((s) => s.key === active) ?? seen.find((s) => s.key === chosen) ?? seen[0];
  const read = seen.find((s) => s.key === active) ?? seen.find((s) => s.key === chosen);
  const onKey = (e: KeyboardEvent, s: MarkRow) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      onPick(s.key);
      return;
    }
    const i = seen.indexOf(s);
    const next = e.key === "ArrowRight" || e.key === "ArrowDown" ? i + 1
      : e.key === "ArrowLeft" || e.key === "ArrowUp" ? i - 1
        : e.key === "Home" ? 0 : e.key === "End" ? seen.length - 1 : null;
    if (next === null) return;
    e.preventDefault();
    const to = seen[Math.min(seen.length - 1, Math.max(0, next))];
    setActive(to.key);
    refs.current.get(to.key)?.focus();
  };
  const ring = (s: MarkRow | undefined, dashed: boolean) => {
    if (!s) return null;
    const p = project("vertical", s.x, s.y);
    return <circle cx={p.x} cy={p.y} r={markRadius(s) + 0.6} fill="none" stroke="var(--color-ink)" strokeWidth={0.3} strokeDasharray={dashed ? "0.6 0.5" : undefined} pointerEvents="none" />;
  };
  return (
    <div className="flex flex-col gap-2">
      <svg viewBox={SHOT_VIEWBOX} width="100%" role="group" className="block rounded-row bg-white" onMouseLeave={() => setActive(null)}
        aria-label={`${label}: ${plural(shotsSeen.length, "tiro", "tiros")}${owns.length ? ` y ${plural(owns.length, "gol", "goles")} en propia puerta del rival` : ""}. Las flechas los recorren por fecha; Intro abre la jugada.`}>
        <PitchLines orientation="vertical" color="var(--color-chalk)" />
        {drawn.map((s) => {
          const p = project("vertical", s.x, s.y);
          const { fill, line } = look(s);
          return (
            <circle
              key={s.key}
              ref={(el) => { if (el) refs.current.set(s.key, el); else refs.current.delete(s.key); }}
              cx={p.x} cy={p.y} r={radius(s.xg)}
              fill={color} fillOpacity={fill}
              stroke={s.outcome === "goal" ? "white" : color} strokeOpacity={line} strokeWidth={0.2} pointerEvents="all"
              role="button" tabIndex={s === tab ? 0 : -1} aria-label={`${shotTitle(s)}. ${shotLine(s)}. Abre la jugada.`}
              className="cursor-pointer outline-none"
              onMouseEnter={() => setActive(s.key)} onFocus={() => setActive(s.key)}
              onClick={() => onPick(s.key)} onKeyDown={(e) => onKey(e, s)}
            />
          );
        })}
        {owns.map((g) => {
          const p = project("vertical", g.x, g.y);
          return (
            <g
              key={g.key}
              ref={(el) => { if (el) refs.current.set(g.key, el); else refs.current.delete(g.key); }}
              role="button" tabIndex={g === tab ? 0 : -1} aria-label={`${shotTitle(g)}. ${shotLine(g)}. Abre la jugada.`}
              className="cursor-pointer outline-none"
              onMouseEnter={() => setActive(g.key)} onFocus={() => setActive(g.key)}
              onClick={() => onPick(g.key)} onKeyDown={(e) => onKey(e, g)}
            >
              <OwnGoalMark x={p.x} y={p.y} r={OWN_R} ink="var(--color-rival)" />
            </g>
          );
        })}
        {ring(seen.find((s) => s.key === chosen), true)}
        {ring(seen.find((s) => s.key === active), false)}
      </svg>
      <div aria-live="polite" className="min-h-[60px] rounded-row bg-white px-4 py-2.5">
        {read ? (
          <>
            <p className="text-[15px] font-semibold text-ink">{shotTitle(read)}</p>
            <p className="text-[13px] text-slate">{shotLine(read)}</p>
          </>
        ) : <p className="text-[14px] text-slate">Elige un tiro para ver su jugada.</p>}
      </div>
    </div>
  );
}

function ShotKey({ own }: { own: boolean }) {
  const dot = (fill: number, text: string) => (
    <li className="flex items-center gap-1.5">
      <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true"><circle cx="6" cy="6" r="4.5" fill="var(--color-slate)" fillOpacity={fill} stroke="var(--color-slate)" strokeWidth="1.2" /></svg>
      {text}
    </li>
  );
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-[12px] text-slate">
      {dot(1, "gol")}{dot(0.3, "a puerta")}{dot(0, "fuera o bloqueado")}
      {own && <li className="flex items-center gap-1.5"><OwnGoalGlyph ink="var(--color-rival)" />en propia del rival</li>}
      <li>tamaño = xG</li>
    </ul>
  );
}

/** `type`: the tipo de jugada shown, or "all"; the table of 1.13 sets it too. */
export function SampleShots({ team, a, b, type, onType }: { team: string; a: LabMatch[]; b?: LabMatch[]; type: string; onType: (type: string) => void }) {
  const [result, setResult] = useState<ShotResult>("all");
  const [picked, setPicked] = useState<string | null>(null);
  const samples = useMemo(() => [shotRows(a), ...(b ? [shotRows(b)] : [])], [a, b]);
  const ownSamples = useMemo(() => [ownRows(a), ...(b ? [ownRows(b)] : [])], [a, b]);
  const anyOwn = ownSamples.some((rows) => rows.length > 0);
  // No shots and no goals scored: they show under "Todos" and in a filter of their own.
  const ownByResult = ownSamples.map((rows) => (result === "all" || result === "own" ? rows : []));
  const ownShown = ownByResult.map((rows) => rows.filter((g) => type === "all" || g.type === type));
  const byResult = samples.map((rows) => rows.filter(RESULTS[result]));
  const shown = byResult.map((rows) => rows.filter((s) => type === "all" || s.type === type));
  const counts = PLAY_TYPES.map((t) => [t, (result === "own" ? ownByResult : byResult).flat().filter((s) => s.type === t).length] as const);
  const chosen: MarkRow | null = [...shown.flat(), ...ownShown.flat()].find((s) => s.key === picked)
    ?? [...shown[0]].sort((x, y) => y.xg - x.xg)[0] ?? ownShown.flat()[0] ?? null;
  const play: PlayRef | null = chosen && { id: chosen.play, type: chosen.type, season: chosen.season, context: chosen.context };
  const chain = useChain(team, play);

  const maps = shown.map((rows, i) => {
    const w: Which = i ? "B" : "A";
    const xg = rows.reduce((s, x) => s + x.xg, 0);
    const far = rows.filter((s) => s.x < FROM_X).length;
    return (
      <div key={w} className="flex flex-col gap-2">
        {b && <SampleTitle which={w} />}
        {result === "own" ? (
          <p className="text-[14px] font-semibold text-ink">{plural(ownShown[i].length, "gol", "goles")} en propia del rival</p>
        ) : <p className="text-[14px] text-slate">
          <span className="font-semibold text-ink">{plural(rows.length, "tiro", "tiros")}</span> · {dec(xg, 2)} xG · {plural(rows.filter(RESULTS.goal).length, "gol", "goles")}
          {ownShown[i].length > 0 && <> + {num(ownShown[i].length)} en propia del rival</>}
          {rows.length > 0 && <> · {dec(xg / rows.length, 2)} xG por tiro</>}
        </p>}
        <ShotPitch shots={rows} owns={ownShown[i]} color={inkOf(w)} chosen={chosen?.key ?? null} onPick={setPicked} label={b ? `Mapa de tiros, muestra ${w}` : "Mapa de tiros"} />
        {far > 0 && <p className="text-[12px] text-slate">{plural(far, "tiro", "tiros")} desde más lejos no {far === 1 ? "cabe" : "caben"} en el dibujo; sí {far === 1 ? "cuenta" : "cuentan"} arriba.</p>}
      </div>
    );
  });
  const card = play ? <PlayCard play={play} chain={chain} /> : <p className="rounded-row bg-white p-6 text-[14px] text-slate">Ningún tiro con estos filtros.</p>;

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-2 rounded-row bg-white p-3">
        <Pills label="Resultado" value={result} onChange={setResult} options={[["all", "Todos"], ["goal", "Gol"], ["on", "A puerta"], ["off", "Fuera o bloqueado"], ...(anyOwn ? [["own", "En propia"] as [ShotResult, string]] : [])]} />
        <Pills label="Tipo de jugada" value={type} onChange={onType}
          options={[["all", "Todas"], ...counts.filter(([t, n]) => n > 0 || t === type).map(([t, n]) => [t, `${sequenceKind(t)} · ${n}`] as [string, string])]} />
      </div>
      <ShotKey own={anyOwn} />
      <div className="grid items-start gap-5 lg:grid-cols-2">{maps}{!b && card}</div>
      {b && <div className="mx-auto w-full max-w-[860px]">{card}</div>}
    </div>
  );
}

// ─── 3.4: counter-attack catalogue ──────────────────────────────────────────

export function CounterCatalogue({ team, a, b }: { team: string; a: LabMatch[]; b?: LabMatch[] }) {
  const [sample, setSample] = useState<Which>("A");
  const [result, setResult] = useState<"all" | "shot" | "goal">("all");
  const [order, setOrder] = useState<"xg" | "time">("xg");
  const [picked, setPicked] = useState<string | null>(null);
  const matches = b && sample === "B" ? b : a;
  const all = useMemo(() => matches.flatMap((m) => m.counters.map((p) => ({ p, season: m.season, context: matchContext(m) }))), [matches]);
  const rows = all.filter(({ p }) => result === "all" || (result === "shot" ? p.shots > 0 : p.goals > 0));
  // By date they already are; without a shot there is no xG, so xT breaks the tie.
  if (order === "xg") rows.sort((x, y) => y.p.xg - x.p.xg || y.p.xt - x.p.xt);
  const chosen = rows.find((r) => r.p.id === picked) ?? rows[0] ?? null;
  const play: PlayRef | null = chosen && { id: chosen.p.id, type: "counter_attack", season: chosen.season, context: chosen.context };
  const chain = useChain(team, play);
  const sum = (get: (p: (typeof rows)[number]["p"]) => number) => rows.reduce((s, r) => s + get(r.p), 0);
  const ended = rows.filter((r) => r.p.shots > 0).length;

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap gap-x-5 gap-y-2 rounded-row bg-white p-3">
        <Pills label="Resultado" value={result} onChange={setResult} options={[["all", "Todos"], ["shot", "Con tiro"], ["goal", "Gol"]]} />
        <Pills label="Orden" value={order} onChange={setOrder} options={[["xg", "Más peligro"], ["time", "Por fecha"]]} />
        {b && <Pills label="Muestra" value={sample} onChange={setSample} options={[["A", "A"], ["B", "B"]]} />}
      </div>
      <div className="grid items-start gap-5 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.15fr)]">
        <PlayList
          chosen={chosen?.p.id ?? null} onPick={setPicked}
          summary={<><span className="font-semibold text-ink">{plural(rows.length, "contraataque", "contraataques")}</span> · {num(ended)} con tiro · {dec(sum((p) => p.xg), 2)} xG · {plural(sum((p) => p.goals), "gol", "goles")}</>}
          rows={rows.map(({ p, context }) => ({
            id: p.id, clock: `${p.minute}'`, shots: p.shots, goals: p.goals,
            title: p.starter && p.finisher && p.starter !== p.finisher ? `${p.starter} → ${p.finisher}` : p.starter ?? p.finisher ?? "—",
            detail: `${context} · ${dec(p.duration, 0)} s`,
            value: p.shots ? `${dec(p.xg, 2)} xG` : "sin tiro",
          }))}
        />
        {play ? <PlayCard play={play} chain={chain} /> : <p className="rounded-row bg-white p-6 text-[14px] text-slate">Elige otros filtros para ver una jugada.</p>}
      </div>
      <p className="text-[12px] text-slate">
        Las jugadas cuyo tipo es contraataque: robo en campo propio y salida directa hacia la portería rival. En la lista, quién la empieza y quién la termina. Los que no acaban en tiro no tienen xG y se ordenan por xT.
      </p>
    </div>
  );
}

// ─── 4.8: who finishes ──────────────────────────────────────────────────────

/** Set pieces with a delivery; in a penalty or a direct free kick the taker is the shooter. */
const DELIVERED = new Set(["corner", "free_kick", "throw_in"]);
const FINISHER_ROWS = 8;

interface Finisher { id: number; name: string; shots: number; headers: number; xg: number; goals: number; won: number; duels: number }

function finishers(matches: LabMatch[]): Finisher[] {
  const out = new Map<number, Finisher>();
  const of = (id: number, name: string) => {
    let p = out.get(id);
    if (!p) out.set(id, (p = { id, name, shots: 0, headers: 0, xg: 0, goals: 0, won: 0, duels: 0 }));
    return p;
  };
  for (const m of matches) {
    for (const s of m.shots) {
      if (!DELIVERED.has(s.type)) continue;
      const p = of(s.player_id, s.name);
      p.shots += 1;
      p.headers += s.body_part === "head" ? 1 : 0;
      p.xg += s.xg;
      p.goals += s.outcome === "goal" ? 1 : 0;
    }
    for (const d of m.aerials) {
      const p = of(d.player_id, d.name);
      p.won += d.won;
      p.duels += d.total;
    }
  }
  return [...out.values()].sort((x, y) => y.xg - x.xg || y.shots - x.shots || y.duels - x.duels || x.id - y.id);
}

export function Finishers({ a, b }: { a: LabMatch[]; b?: LabMatch[] }) {
  const samples = useMemo(() => [finishers(a), ...(b ? [finishers(b)] : [])], [a, b]);
  const max = Math.max(...samples.flat().map((p) => p.xg), 0.01);
  const row = (cells: ReactNode[]) => cells.map((c, i) => <td key={i} className="py-2 pl-3 text-right whitespace-nowrap">{c}</td>);
  return (
    <div className="flex flex-col gap-3">
      <div className={b ? "grid gap-5 lg:grid-cols-2" : ""}>
        {samples.map((all, i) => {
          const w: Which = i ? "B" : "A";
          const rest = all.length - FINISHER_ROWS;
          const total = (get: (p: Finisher) => number) => all.reduce((s, p) => s + get(p), 0);
          return (
            <div key={w} className="overflow-x-auto rounded-row bg-white p-4">
              {b && <div className="mb-2"><SampleTitle which={w} /></div>}
              {all.length === 0 ? <p className="text-[14px] text-slate">Nadie ha rematado una jugada a balón parado en estos partidos.</p> : (
                <table className="w-full min-w-[430px] text-[14px]">
                  <thead className="text-[13px] text-slate">
                    <tr>
                      <th scope="col" className="pb-2 text-left font-medium">Rematador</th>
                      {["Tiros", "De cabeza", "xG", "Goles", "Aéreos"].map((h) => <th key={h} scope="col" className="pb-2 pl-3 text-right font-medium">{h}</th>)}
                    </tr>
                  </thead>
                  <tbody>
                    {all.slice(0, FINISHER_ROWS).map((p) => (
                      <tr key={p.id} className="border-t border-chalk">
                        <th scope="row" className="py-2 text-left font-medium text-ink">
                          {p.name}
                          <span className="mt-1 block h-1.5 w-full rounded-pill bg-chalk" aria-hidden="true">
                            <span className="block h-full rounded-pill" style={{ width: `${(100 * p.xg) / max}%`, background: inkOf(w) }} />
                          </span>
                        </th>
                        {row([num(p.shots), num(p.headers), <span key="x" className="font-semibold">{dec(p.xg, 2)}</span>, num(p.goals),
                          p.duels ? <>{num(p.won)} <span className="text-slate">de {num(p.duels)}</span></> : "—"])}
                      </tr>
                    ))}
                  </tbody>
                  <tfoot>
                    <tr className="border-t border-chalk text-slate">
                      <th scope="row" className="py-2 text-left font-normal">Todo el equipo{rest > 0 ? ` (${rest} más)` : ""}</th>
                      {row([num(total((p) => p.shots)), num(total((p) => p.headers)), dec(total((p) => p.xg), 2), num(total((p) => p.goals)), `${num(total((p) => p.won))} de ${num(total((p) => p.duels))}`])}
                    </tr>
                  </tfoot>
                </table>
              )}
            </div>
          );
        })}
      </div>
      <p className="text-[12px] text-slate">
        Tiros en córners, faltas indirectas y saques de banda al área, con sus rechaces; sin penaltis ni faltas directas, donde remata el que lanza. La barra es el xG. Aéreos: duelos ganados en el área rival durante esas jugadas y los 5 s siguientes.
      </p>
    </div>
  );
}
