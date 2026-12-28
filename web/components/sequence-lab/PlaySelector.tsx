"use client";

/**
 * PlaySelector — the plays the search found, one drawn large (the page's
 * spot panel, as on the match and player pages).
 *
 * Renders: the heading with the xT / Peligro switch, `ChainCard` and
 * `SequenceList` (`components/sequences/SequenceParts`).
 * Props: `rows` (indexes into the club's `plays`), `own`, `team`, `season`.
 * Data:  the list comes from `teams/{team}/{season}/plays.json`; the actions
 *        of the chosen play from its match file, `sequences[]` +
 *        `short_chains[]` (WEB_DATA §7.3), fetched on demand and kept.
 *
 * A play can join several sequences (GOLD_PLAYS §2): they are drawn as one
 * run of actions, so a gap between two lines is the opponent's touch.
 */

import { useEffect, useMemo, useRef, useState } from "react";

import { ChainCard, MetricSwitch, SequenceList } from "@/components/sequences/SequenceParts";
import { sequenceEntry, type SequenceEntry } from "@/lib/data/sequences";
import type { MatchFile, MatchShortChain } from "@/lib/data/types";
import { num } from "@/lib/format";
import { DEFAULT_SEQUENCE_METRIC, metricDefinitions, player as playerCopy, sequenceLab as copy, type SequenceMetric } from "@/lib/labels";
import type { LeaguePlaysMeta, OwnPlays } from "@/lib/sequence-lab/file";

/** The list is for reading, not for export: the best ones, by the metric. */
const LIST_MAX = 60;

type Chains = Map<string, MatchShortChain>;
const matchFiles = new Map<string, Promise<Chains>>();

function loadMatch(url: string): Promise<Chains> {
  let pending = matchFiles.get(url);
  if (!pending) {
    pending = fetch(url)
      .then((r) => {
        if (!r.ok) throw new Error(`${url}: ${r.status}`);
        return r.json() as Promise<MatchFile>;
      })
      .then((f) => new Map([...f.sequences, ...(f.short_chains ?? [])].map((s) => [s.sequence_id, s])));
    // A failed fetch is not cached: the next selection retries it.
    pending.catch(() => matchFiles.delete(url));
    matchFiles.set(url, pending);
  }
  return pending;
}

export function PlaySelector({
  meta,
  own,
  rows,
  codes,
  team,
  season,
}: {
  meta: LeaguePlaysMeta;
  own: OwnPlays;
  rows: number[];
  /** The type and outcome codes of one of the club's plays. */
  codes: (row: number) => { type: number; outcome: number };
  team: string;
  season: string;
}) {
  const [metric, setMetric] = useState<SequenceMetric>(DEFAULT_SEQUENCE_METRIC);
  const [picked, setPicked] = useState<string | null>(null);
  const [chain, setChain] = useState<SequenceEntry | null>(null);
  const [failed, setFailed] = useState(false);
  const listRef = useRef<HTMLUListElement>(null);

  const list = useMemo(() => {
    const at = metric === "xt" ? 6 : 7;
    return [...rows]
      .sort((a, b) => ((own.plays[b][at] as number | null) ?? -1) - ((own.plays[a][at] as number | null) ?? -1) || a - b)
      .slice(0, LIST_MAX)
      .map((row) => {
        const [m, , minute, second, duration_s, event_count, xt, danger, , , ids] = own.plays[row];
        const match = own.matches[m];
        const { type, outcome } = codes(row);
        const seq: SequenceEntry = {
          sequence_id: ids[0],
          primary_phase: "",
          kind: meta.types[type],
          outcome: meta.outcomes[outcome],
          start_minute: minute,
          start_second: second,
          duration_s,
          event_count,
          xt,
          danger,
          actions: [],
          context: playerCopy.sequenceContext(match.matchday, match.opponent_abbr, match.is_home),
        };
        return { key: ids[0], seq, ids, matchId: match.match_id };
      });
  }, [rows, metric, own, meta, codes]);

  const current = list.find((r) => r.key === picked) ?? list[0];

  useEffect(() => {
    listRef.current?.scrollTo({ top: 0 });
  }, [rows, metric]);

  useEffect(() => {
    if (!current) return;
    let live = true;
    setFailed(false);
    loadMatch(`/data/teams/${team}/${season}/matches/${current.matchId}.json`).then(
      (chains) => {
        if (!live) return;
        const parts = current.ids.flatMap((id) => chains.get(id) ?? []).map((s) => sequenceEntry(s));
        if (parts.length === 0) return setFailed(true);
        setChain({
          ...current.seq,
          start_kind: parts[0].start_kind,
          end_action: parts[parts.length - 1].end_action,
          actions: parts.flatMap((s) => s.actions),
        });
      },
      () => live && setFailed(true),
    );
    return () => {
      live = false;
    };
  }, [current, team, season]);

  const ready = chain && current && chain.sequence_id === current.key;

  return (
    <section aria-labelledby="lab-plays" className="flex flex-col gap-4 rounded-panel bg-spot p-4 sm:p-6">
      <div className="flex flex-wrap items-end justify-between gap-x-6 gap-y-3 px-2 pt-2">
        <div>
          <h2 id="lab-plays" className="text-[26px] leading-tight font-semibold tracking-[-0.02em]">
            {copy.selector}
          </h2>
          {list.length > 0 && (
            <p className="mt-2 max-w-[70ch] text-[15px] text-spot-text">
              {copy.selectorDek(num(list.length), num(rows.length), metricDefinitions[metric].inText)} {metricDefinitions[metric].short}
            </p>
          )}
        </div>
        {list.length > 0 && <MetricSwitch value={metric} onChange={setMetric} />}
      </div>

      {!current ? (
        <p className="rounded-row bg-white p-5 text-[15px] text-slate">{copy.none}</p>
      ) : (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]">
          {ready && !failed ? (
            <ChainCard chain={chain} />
          ) : (
            <p className="min-h-[320px] rounded-row bg-white p-6 text-[15px] text-slate" aria-live="polite">
              {failed ? copy.playError : copy.playLoading}
            </p>
          )}
          <SequenceList rows={list} selectedKey={current.key} onSelect={setPicked} metric={metric} count={rows.length} listRef={listRef} />
        </div>
      )}
    </section>
  );
}
