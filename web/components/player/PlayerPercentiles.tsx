/**
 * PlayerPercentiles — screen 03 block 4: four cards of six metrics, each read
 * against the mean of La Liga's players of the same role.
 *
 * Renders: README-PLAYER §4 — the section head ("Comparado con La Liga ·
 * Laterales derechos"), its caption (what a label is, the peer count and the
 * minutes gate said in matches), the five labels in order, the "polivalente" pill when the primary position is under 60 % of
 * minutes and the header does not already name a second
 * position, and four panels whose rows are the page-01 team profile's: the
 * metric, its figure with the level at the right, and the bar.
 * Props: `percentiles`, `minutes`, `positions` (the caption says how many
 *        minutes come from other positions, from 20 %), `position` (Spanish, for the chip), and
 *        `throughMatchday`, the club's last matchday played.
 * Data:  `players/{player_id}.json` -> `percentiles` (WEB_DATA §3.6, §9),
 *        ranked by `src/export/player_percentiles.py` from
 *        `gold.player_season_stats` with `PLAYER_SPINE` and
 *        `gold.percentile_metrics`.
 *
 * Three states the data carries and this only renders: a row with
 * `percentile: null` (not ranked for the role, or under its attempt floor)
 * shows its value over an empty track; a ↓ row's distance is already
 * flipped; and a player under the gate gets the "todavía pocos minutos"
 * sentence instead of bars that would rank him on 40 minutes.
 *
 * Two the site decides. The level (1 Jan 2027, `lib/player/level.ts`), which
 * took the place of the percentile and its bar: that one is now in the
 * definition the name opens (`MetricName`). And "Muy variable" (31 Dec 2026,
 * `lib/player/trust.ts`) for a metric that is mostly luck in the role. The box under the cards
 * explains it in plain words, only when a card shows the label; its text runs
 * the full width, so it stays low (the author).
 */

import { dec, EMPTY, num } from "@/lib/format";
import {
  label,
  peerGroupLabels,
  player as copy,
  spineCardLabels,
  spineMetricLabels,
} from "@/lib/labels";
import type { ZoneBand, ZoneReading } from "@/lib/lab/zones";
import type { PercentileMetric, PlayerPercentiles as Percentiles, PlayerPositions } from "@/lib/data/types";
import { levelLabel, levelOf, LEVELS } from "@/lib/player/level";
import { trustOf } from "@/lib/player/trust";

import { PercentileCard } from "../season/TeamProfile";
import { ZoneBar, ZonePill } from "../viz/ZoneMarks";
import { MetricName } from "./MetricName";

const FULL_MATCH = 90;
/** Until the season ends, a comparison stands on few matches, and the page says so. */
const SEASON_MATCHDAYS = 38;
/** As the export's floor for a second position. */
const OTHER_POSITIONS_MIN_PCT = 20;

function printed(m: PercentileMetric): string {
  if (m.value === null) return EMPTY;
  if (m.out_of !== undefined) return `${num(m.value)}/${m.out_of === null ? EMPTY : num(m.out_of)}`;
  return `${dec(m.value, m.decimals)}${m.scale === "pct" ? " %" : ""}`;
}

/** One metric, as the team profile prints its own. */
function Row({ role, m, minutes }: { role: string; m: PercentileMetric; minutes: number }) {
  const level = levelOf(role, m.key, m, minutes);
  return (
    <div>
      <dt className="text-[14px] text-slate">
        <MetricName name={label(spineMetricLabels, m.key)} metric={m.key} role={role} m={m} />
      </dt>
      <dd className="mt-1 flex items-center justify-between gap-3">
        <span className="text-[17px] font-medium tabular-nums">{printed(m)}</span>
        {level && <ZonePill r={level} label={levelLabel(level)} />}
      </dd>
      <dd className="mt-2"><ZoneBar r={level} /></dd>
    </div>
  );
}

/** From worst to best, each in its own ink. */
const SCALE = LEVELS.map((text, i) => ({
  text,
  r: { value: 0, mean: 0, better: "up", noisy: false, distance: 0, middle: null, band: (i - 2) as ZoneBand } as ZoneReading,
}));

export function PlayerPercentiles({
  percentiles,
  minutes,
  positions,
  isUtility,
  primaryPct,
  position,
  throughMatchday,
}: {
  percentiles: Percentiles;
  minutes: number;
  positions: PlayerPositions;
  isUtility: boolean;
  primaryPct: number | null;
  position: string;
  throughMatchday: number | null;
}) {
  const group = label(peerGroupLabels, percentiles.peer_group);
  // The gate in whole matches, which a reader can picture (30 Dec 2026).
  const gate = Math.round(percentiles.min_minutes / FULL_MATCH);
  const explains = percentiles.cards.some((c) => c.metrics.some((m) => trustOf(percentiles.role, m.key) === "noisy"));
  const mixed = percentiles.eligible && positions.main.pct <= 100 - OTHER_POSITIONS_MIN_PCT;
  const early = percentiles.eligible && throughMatchday !== null && throughMatchday < SEASON_MATCHDAYS;

  return (
    <section aria-labelledby="percentiles" className="mt-10 lg:mt-14">
      <div className="flex flex-wrap items-baseline gap-x-4 gap-y-2">
        <h2 id="percentiles" className="text-[22px] font-semibold tracking-[-0.02em]">
          {copy.percentileHeading(group)}
        </h2>
        {isUtility && positions.second === null && primaryPct !== null && (
          <span className="rounded-full bg-panel-deep px-3 py-1 text-[13px] font-semibold">
            {copy.utilityChip(dec(primaryPct, 0), position.toLowerCase())}
          </span>
        )}
      </div>
      <p className="mt-1 text-[15px] text-slate">
        {copy.percentileCaption(percentiles.peer_n, group, gate)}
        {mixed && ` ${copy.otherPositions(num(positions.other_minutes))}`}
        {early && <> <span className="font-medium text-ink">{copy.trust.early(throughMatchday)}</span></>}
      </p>
      {percentiles.eligible && (
        <p className="mt-3 flex flex-wrap items-center gap-1.5 text-[13px] text-slate">
          <span className="mr-1">{copy.levelScale}</span>
          {SCALE.map(({ text, r }) => <ZonePill key={text} r={r} label={text} />)}
        </p>
      )}

      {percentiles.eligible ? (
        <div className="mt-5 grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
          {percentiles.cards.map((card) => (
            <PercentileCard key={card.key} title={label(spineCardLabels, card.key)}>
              {card.metrics.map((m) => (
                <Row key={m.key} role={percentiles.role} m={m} minutes={minutes} />
              ))}
            </PercentileCard>
          ))}
        </div>
      ) : (
        <p className="mt-5 rounded-panel bg-panel p-6 text-[15px] text-slate">
          {copy.percentileIneligible(num(minutes), num(Math.ceil(percentiles.min_minutes - minutes)), gate)}
        </p>
      )}

      {explains && (
        <div className="mt-4 rounded-panel bg-panel p-6">
          <h3 className="text-[16px] font-semibold tracking-[-0.01em]">{copy.trust.heading}</h3>
          <p className="mt-1.5 text-[14px] text-slate">
            {copy.trust.body}{" "}
            <a href={copy.trust.sourceUrl} target="_blank" rel="noopener" className="font-medium text-ink underline decoration-chalk hover:decoration-team">
              {copy.trust.source}
            </a>
            {copy.trust.own}
          </p>
        </div>
      )}
    </section>
  );
}
