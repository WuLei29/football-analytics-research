/**
 * ProfileCard — the left column of screen 03: photo, bio grid, four KPIs.
 *
 * Renders: README-PLAYER §3a, in the Pizarra world: a panel whose photo
 * block FLEXES to the height of the event-map panel beside it (so the two
 * columns bottom-align), with a white name plate and a team shirt chip over
 * it; a 12-item bio grid; the role's four headline KPIs as white cards.
 * Props: `player`, `kpis`, `photo` (a URL under /players, or null), and
 *        `peerGroup`, who the levels compare with (null when unranked);
 *        `compared`, the season's metric by key, and `seasonMinutes`.
 * Data:  `players/{player_id}.json` -> `player`, `kpis` (README-PLAYER "Data
 *        contract"): `silver.players` bio fields and `gold.player_season_stats`
 *        counts; the KPI set per role is `PLAYER_KPIS` in src/export/config.py.
 *        Under a match filter the counts and KPIs arrive rebuilt from the
 *        per-match rows (`lib/data/playerFilter.ts`); age, height, foot and
 *        position stay season facts.
 *
 * No photo source exists in the data (open decision 6). Photos are
 * hand-supplied assets, prepared by `python -m src.export.player_photos`;
 * they are anchored to the top of the block so a crop never cuts a head.
 * Without one the block shows the shirt number as a large light chalk
 * numeral on the panel-deep ground. The plate
 * and chip stay opaque (white, team) so the type passes contrast over ANY
 * photo; Pizarra has no black fills, so the handoff's dark plate is white.
 *
 * KPIs (30 Dec 2026, WEB_REVIEW_VF J6): the figure is per 90, or a rate, in
 * ink, with what it is made of under it ("9 en total", "47 de 54"). The pill
 * above is the level the metric's own card prints (1 Jan 2027, a percentile
 * before; `lib/player/level.ts`), or "Muy variable", and the name opens the
 * definition. A level is a season's, so a filtered figure loses the pill and
 * names the season's figure and level instead.
 */

import { dec, EMPTY, num, numericDate } from "@/lib/format";
import {
  footLabel,
  label,
  peerGroupLabels,
  player as copy,
  playerKpiLabels,
  positionLabels,
} from "@/lib/labels";
import type { KpiView } from "@/lib/data/playerFilter";
import type { PercentileMetric, PlayerBio } from "@/lib/data/types";
import { levelLabel, levelOf } from "@/lib/player/level";

import { ZonePill } from "../viz/ZoneMarks";
import { MetricName } from "./MetricName";

/** A KPI value as the card prints it. */
const printed = (kpi: KpiView, value: number | null) =>
  value === null ? EMPTY : `${dec(value, kpi.decimals)}${kpi.scale === "pct" ? "\u00a0%" : ""}`;

/** What the figure is made of, over the same matches. */
function kpiSub(kpi: KpiView): string | null {
  if (kpi.value === null) return null;
  if (kpi.sub === "adjusted") return copy.kpiSub.adjusted;
  if (kpi.sub === "share") return kpi.den === null ? null : copy.kpiSub.share(num(kpi.num), num(kpi.den));
  return copy.kpiSub.total(dec(kpi.num, kpi.total_decimals));
}

export function ProfileCard({
  player,
  kpis,
  photo = null,
  peerGroup = null,
  compared,
  seasonMinutes,
}: {
  player: PlayerBio;
  kpis: KpiView[];
  photo?: string | null;
  peerGroup?: string | null;
  compared: Map<string, PercentileMetric>;
  seasonMinutes: number;
}) {
  const b = copy.bio;
  const bio: [string, string][] = [
    [b.age, player.age === null ? EMPTY : String(player.age)],
    [b.born, player.date_of_birth ? numericDate(player.date_of_birth) : EMPTY],
    [b.height, player.height_cm === null ? EMPTY : copy.heightCm(num(player.height_cm))],
    [b.foot, player.preferred_foot ? footLabel(player.preferred_foot) : EMPTY],
    [b.nationality, player.nationality ?? EMPTY],
    [b.position, player.position ? label(positionLabels, player.position) : EMPTY],
    [b.matches, num(player.matches)],
    [b.starts, num(player.starts)],
    [b.minutes, num(player.minutes)],
    [b.subbedOff, num(player.subbed_off)],
    [b.cards, copy.cards(num(player.yellow_cards), num(player.red_cards))],
    [
      b.penalties,
      player.penalties_taken > 0
        ? copy.penalties(num(player.penalties_scored), num(player.penalties_taken))
        : EMPTY,
    ],
  ];

  return (
    <article className="flex h-full flex-col gap-4 rounded-panel bg-panel p-3 sm:p-4">
      {/* 1 · Photo, flexing to the height of the map panel. */}
      <div className="relative min-h-[220px] flex-1 overflow-hidden rounded-row bg-panel-deep">
        {photo ? (
          // eslint-disable-next-line @next/next/no-img-element -- static export, no optimiser
          <img src={photo} alt="" className="absolute inset-0 size-full object-cover object-top" />
        ) : (
          <div
            aria-hidden
            className="absolute inset-0 flex items-center justify-center text-[150px] leading-none font-light tracking-[-0.04em] text-chalk"
          >
            {player.shirt_number ?? ""}
          </div>
        )}
        <div className="pointer-events-none absolute bottom-3 left-3 rounded-[14px] bg-white px-3 py-2">
          {player.name.first && <div className="text-[13px] text-slate">{player.name.first}</div>}
          <div className="text-[22px] leading-tight font-semibold tracking-[-0.02em]">{player.name.last}</div>
        </div>
        {player.shirt_number !== null && (
          <div className="pointer-events-none absolute top-3 right-3 flex size-10 items-center justify-center rounded-full bg-team text-[17px] font-semibold text-white">
            {player.shirt_number}
          </div>
        )}
      </div>

      {/* 2 · Bio grid: two columns of six. */}
      <dl className="grid grid-cols-[minmax(min-content,1fr)_auto] gap-x-3 gap-y-1.5 px-2">
        {bio.map(([key, value]) => (
          <div key={key} className="flex items-baseline justify-between gap-2">
            <dt className="text-[13px] text-slate">{key}</dt>
            <dd className={`min-w-0 text-right text-[14px] font-medium break-words ${key === b.born ? "whitespace-nowrap" : ""}`}>{value}</dd>
          </div>
        ))}
      </dl>

      {/* 3 · Four KPIs, white cards on the panel. */}
      <dl className="grid grid-cols-2 gap-2">
        {kpis.map((kpi, i) => {
          const sub = kpiSub(kpi);
          const m = compared.get(kpi.key);
          const level = levelOf(player.role, kpi.key, m, seasonMinutes);
          const noisy = level?.noisy ?? false;
          return (
            <div key={kpi.key} className="flex flex-col items-start rounded-row bg-white px-3.5 py-3.5 sm:px-4">
              <dt className="relative self-stretch text-[13px] leading-snug font-medium">
                <MetricName name={label(playerKpiLabels, kpi.key)} metric={kpi.key} role={player.role} m={m} end={i % 2 === 1} />
              </dt>
              {level && (noisy || kpi.season === null) && <dd className="mt-2"><ZonePill r={level} label={levelLabel(level)} /></dd>}
              <dd className="mt-2 text-[34px] leading-[0.95] font-light tracking-[-0.04em] tabular-nums">
                {kpi.value === null ? EMPTY : dec(kpi.value, kpi.decimals)}
                {kpi.value !== null && kpi.scale === "pct" && <span className="ml-0.5 text-[0.5em] tracking-normal">%</span>}
              </dd>
              <dd className="mt-auto pt-2 text-[13px] leading-snug text-slate">
                {sub && <span className="block">{sub}</span>}
                {kpi.season !== null && <span className="block">{copy.kpiSeason(printed(kpi, kpi.season.value), level && !noisy ? levelLabel(level) : null)}</span>}
                {level === null && kpi.season === null && <span className="block">{copy.kpiUnranked}</span>}
              </dd>
            </div>
          );
        })}
      </dl>
      {peerGroup !== null && (
        <p className="px-2 pb-1 text-[13px] leading-snug text-slate">{copy.kpiPeers(label(peerGroupLabels, peerGroup))}</p>
      )}
    </article>
  );
}
