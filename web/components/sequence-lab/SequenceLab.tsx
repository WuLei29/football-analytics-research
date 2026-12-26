"use client";

/**
 * SequenceLab — screen 04: draw a play, see who does it (md/SEQUENCE_LAB.md).
 *
 * Renders: presets and season, the filters, the blackboard, the club's
 * figures, the plays found and the league comparison.
 * Props: `team` (slug and id) and the published seasons.
 * Data:  `league/{season}/plays.{bin,json}` and
 *        `teams/{team}/{season}/plays.json`, fetched here.
 *
 * Fetches and aggregates in the browser, against the site rule, on purpose:
 * the question is whatever the reader draws, so no answer can be exported.
 * One season is ~0.8 MB and a search takes 5 to 20 ms, so it runs on every
 * tap. The state lives in the URL (`lib/sequence-lab/board.ts`): a search
 * can be shared.
 */

import { useCallback, useEffect, useMemo, useState } from "react";

import { dec, EMPTY, num, pct } from "@/lib/format";
import { sequenceLab as copy } from "@/lib/labels";
import { fromQuery, NO_FILTERS, PRESETS, snap, toQuery, type LabState, type PresetKey } from "@/lib/sequence-lab/board";
import { loadSeason, type LeaguePlays, type OwnPlays } from "@/lib/sequence-lab/file";
import { exposure, search } from "@/lib/sequence-lab/match";

import { Blackboard } from "./Blackboard";
import { FilterBar } from "./FilterBar";
import { LeagueComparison } from "./LeagueComparison";
import { PlaySelector } from "./PlaySelector";

interface Loaded {
  season: string;
  league: LeaguePlays;
  own: OwnPlays;
}

export function SequenceLab({ team, seasons }: { team: { slug: string; team_id: number }; seasons: { slug: string; label: string }[] }) {
  const [state, setState] = useState<LabState>({
    season: seasons[0].slug,
    grid: 9,
    pattern: PRESETS.keeper,
    filters: NO_FILTERS,
    players: [],
    matches: [],
  });
  const [fromUrl, setFromUrl] = useState(false);
  const [data, setData] = useState<Loaded | null>(null);
  const [failed, setFailed] = useState(false);

  // The server renders the default; the shared search arrives on mount.
  useEffect(() => {
    setState((s) => fromQuery(window.location.search, seasons.map((x) => x.slug), s));
    setFromUrl(true);
  }, [seasons]);

  useEffect(() => {
    if (fromUrl) window.history.replaceState(window.history.state, "", `?${toQuery(state)}`);
  }, [state, fromUrl]);

  useEffect(() => {
    if (!fromUrl) return;
    let live = true;
    setFailed(false);
    loadSeason(team.slug, state.season).then(
      (d) => live && setData({ season: state.season, ...d }),
      (e) => {
        console.error(e);
        if (live) setFailed(true);
      },
    );
    return () => {
      live = false;
    };
  }, [team.slug, state.season, fromUrl]);

  const ready = data && data.season === state.season ? data : null;
  const { pattern, filters, players, matches } = state;

  const result = useMemo(() => (ready ? search(ready.league, pattern, filters) : null), [ready, pattern, filters]);
  const clubIndex = ready ? ready.league.meta.clubs.findIndex((c) => c.team_id === team.team_id) : -1;
  /** The .bin row of the club's first play; `own.plays` follows from there. */
  const first = useMemo(() => (ready ? ready.league.club.indexOf(clubIndex) : 0), [ready, clubIndex]);

  const rows = useMemo(() => {
    if (!ready || !result) return [];
    const who = players.map((id) => ready.own.players.findIndex((p) => p.player_id === id));
    const where = new Set(matches);
    return result.rows
      .filter((r) => ready.league.club[r] === clubIndex)
      .map((r) => r - first)
      .filter((r) => {
        const play = ready.own.plays[r];
        return who.every((w) => play[8].includes(w)) && (where.size === 0 || where.has(ready.own.matches[play[0]].match_id));
      });
  }, [ready, result, clubIndex, first, players, matches]);

  const codes = useCallback(
    (row: number) => ({ type: ready?.league.type[first + row] ?? 0, outcome: ready?.league.outcome[first + row] ?? 0 }),
    [ready, first],
  );

  const figures = useMemo(() => {
    if (!ready || !result) return null;
    const { league, own } = ready;
    const sum = (f: (i: number) => number) => rows.reduce((s, r) => s + f(first + r), 0);
    const shots = sum((i) => (league.shots[i] > 0 ? 1 : 0));
    // Chosen matches have no minutes by scoreline of their own, so the rate
    // is dropped when both are asked for.
    const n = matches.length
      ? filters.state
        ? 0
        : own.matches.filter((m) => matches.includes(m.match_id) && (!filters.venue || (filters.venue === "home") === m.is_home)).length
      : exposure(league.meta.clubs[clubIndex], filters);
    const F = copy.figures;
    return [
      [F.plays, num(rows.length)],
      [filters.state ? F.per90 : F.perMatch, n ? dec(rows.length / n, 2) : EMPTY],
      [F.shot, rows.length ? pct((100 * shots) / rows.length) : EMPTY],
      [F.goals, num(sum((i) => league.goals[i]))],
      [F.xg, rows.length ? dec(sum((i) => league.xg[i]) / rows.length, 3) : EMPTY],
    ];
  }, [ready, result, rows, first, clubIndex, filters, matches]);

  return (
    <div className="flex flex-col gap-6 lg:gap-8">
      <header>
        <h1 className="max-w-[22ch] text-[clamp(34px,3.9vw,58px)] leading-[1.02] font-semibold tracking-[-0.035em] text-balance">
          {copy.heading.plain}
          <span className="text-team">{copy.heading.accent}</span>
        </h1>
        <p className="mt-4 max-w-[62ch] text-[17px] text-slate">{copy.dek}</p>
        <div className="mt-6 flex flex-wrap items-center gap-x-6 gap-y-3">
          <div role="group" aria-label={copy.presetsLabel} className="flex flex-wrap gap-2">
            {(Object.keys(PRESETS) as PresetKey[]).map((k) => {
              const on = JSON.stringify(PRESETS[k]) === JSON.stringify(pattern);
              return (
                <button
                  key={k}
                  type="button"
                  aria-pressed={on}
                  onClick={() => setState((s) => ({ ...s, grid: 9, pattern: PRESETS[k] }))}
                  className={`rounded-full px-4 py-2 text-[14px] font-semibold transition-colors ${
                    on ? "bg-team text-white" : "bg-panel-deep hover:bg-chalk"
                  }`}
                >
                  {copy.presets[k]}
                </button>
              );
            })}
          </div>
          <div role="group" aria-label={copy.season} className="flex gap-1 rounded-full bg-panel-deep p-1">
            {seasons.map((s) => (
              <button
                key={s.slug}
                type="button"
                aria-pressed={s.slug === state.season}
                // Matches belong to a season, and a squad changes with it.
                onClick={() => setState((p) => ({ ...p, season: s.slug, players: [], matches: [] }))}
                className={`rounded-full px-3.5 py-1.5 text-[14px] font-semibold transition-colors ${
                  s.slug === state.season ? "bg-team text-white" : "hover:bg-chalk"
                }`}
              >
                {s.label}
              </button>
            ))}
          </div>
        </div>
      </header>

      <section aria-labelledby="lab-board" className="rounded-panel bg-panel p-4 sm:p-8 lg:p-10">
        <h2 id="lab-board" className="text-[22px] font-semibold tracking-[-0.02em]">
          {copy.board}
        </h2>
        {ready && (
          <div className="mt-4">
            <FilterBar
              meta={ready.league.meta}
              own={ready.own}
              value={{ filters, players, matches }}
              onChange={(v) => setState((s) => ({ ...s, ...v }))}
            />
          </div>
        )}
        <div className="mt-6">
          <Blackboard
            grid={state.grid}
            onGrid={(grid) =>
              setState((s) => ({
                ...s,
                grid,
                pattern: { ...s.pattern, steps: s.pattern.steps.map((k) => ({ ...k, zones: snap(grid, k.zones) })) },
              }))
            }
            pattern={pattern}
            onPattern={(p) => setState((s) => ({ ...s, pattern: p }))}
          />
        </div>

        <h3 className="mt-8 text-[18px] font-semibold tracking-[-0.01em]">{copy.results}</h3>
        {figures ? (
          <>
            <p className="sr-only" aria-live="polite">
              {copy.found(num(rows.length))}
            </p>
            <dl className="mt-3 grid grid-cols-2 gap-x-6 gap-y-5 sm:grid-cols-3 lg:grid-cols-5">
              {figures.map(([k, v], i) => (
                <div key={k} className="flex flex-col-reverse justify-end">
                  <dt className="mt-1.5 text-[14px] text-slate">{k}</dt>
                  <dd className={`text-[clamp(34px,3.6vw,56px)] leading-[0.9] font-light tracking-[-0.04em] ${i === 0 ? "text-team" : ""}`}>{v}</dd>
                </div>
              ))}
            </dl>
          </>
        ) : (
          <p className="mt-3 min-h-[80px] text-[15px] text-slate" aria-live="polite">
            {failed ? copy.error : copy.loading}
          </p>
        )}
      </section>

      {ready && result && (
        <>
          <PlaySelector meta={ready.league.meta} own={ready.own} rows={rows} codes={codes} team={team.slug} season={state.season} />
          <LeagueComparison
            clubs={ready.league.meta.clubs}
            results={result.clubs}
            filters={filters}
            teamId={team.team_id}
            ownOnly={players.length > 0 || matches.length > 0}
          />
        </>
      )}
    </div>
  );
}
