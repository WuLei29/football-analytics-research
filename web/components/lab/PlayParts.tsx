"use client";

/**
 * PlayParts — what the lab's play-by-play blocks share: the set-piece
 * explorer (4.7), the shot map (1.14) and the counter-attack catalogue (3.4).
 *
 * Renders: `Pills`, one labelled filter; `PlayList`, the plays as a scrolling
 *   column of buttons, the chosen one on spot; `PlayCard`, the chosen play in
 *   the site's `ChainCard`, or why it is not there yet.
 * Props: `PlayList` takes rows already worded; `PlayCard` a `PlayRef`.
 * Data:  the chains are not in the page. `PlayCard` fetches its season's
 *        `lab-set-pieces.json` or `lab-open-plays.json` (WEB_DATA §10c), by
 *        the play's type, the first time one is opened.
 *
 * Extracted from SetPieces.tsx on 26 Dec 2026, when the second and third
 * blocks needed the same list and card. Copy inline: the lab demo's rule.
 */

import { useEffect, useState, type ReactNode } from "react";

import type { SequenceEntry } from "@/lib/data/sequences";
import type { LabChain, LabChains } from "@/lib/data/types";
import { SP_TYPES } from "@/lib/lab/data";

import { ChainCard } from "@/components/sequences/SequenceParts";

/** A play to draw: `gold.plays.play_id`, its tipo de jugada, and the match in words. */
export interface PlayRef {
  id: string;
  type: string;
  season: string;
  context: string;
}

const isSetPiece = (type: string) => (SP_TYPES as readonly string[]).includes(type);

/** One promise per file for the whole visit. */
const chainFiles = new Map<string, Promise<LabChains["chains"]>>();

function loadChains(url: string): Promise<LabChains["chains"]> {
  let pending = chainFiles.get(url);
  if (!pending) {
    pending = fetch(url).then((r) => {
      if (!r.ok) throw new Error(`${url}: ${r.status}`);
      return (r.json() as Promise<LabChains>).then((f) => f.chains);
    });
    // A failed fetch is not cached: the next selection retries it.
    pending.catch(() => chainFiles.delete(url));
    chainFiles.set(url, pending);
  }
  return pending;
}

/** The chain of one play: undefined while its file loads, null if it cannot be read. */
export function useChain(team: string, play: PlayRef | null): LabChain | null | undefined {
  const [got, setGot] = useState<{ url: string; chains: LabChains["chains"] | null } | null>(null);
  const id = play?.id ?? null;
  const url = play && `/data/teams/${team}/${play.season}/${isSetPiece(play.type) ? "lab-set-pieces" : "lab-open-plays"}.json`;
  useEffect(() => {
    if (!url) return;
    let live = true;
    loadChains(url).then(
      (chains) => { if (live) setGot({ url, chains }); },
      () => { if (live) setGot({ url, chains: null }); },
    );
    return () => { live = false; };
  }, [url, id]);
  if (!got || got.url !== url || !id) return undefined;
  return got.chains?.[id] ?? null;
}

function entryOf(p: PlayRef, chain: LabChain): SequenceEntry {
  return {
    sequence_id: p.id,
    primary_phase: isSetPiece(p.type) ? "set_piece" : p.type,
    kind: p.type,
    second_play: false,
    outcome: chain.outcome,
    start_kind: chain.start_kind ?? (p.type === "direct_free_kick" ? "free_kick" : p.type),
    end_action: chain.end_action,
    start_minute: chain.actions[0].minute ?? 0,
    start_second: chain.actions[0].second ?? 0,
    duration_s: chain.duration,
    event_count: chain.actions.length,
    xt: chain.xt,
    danger: chain.danger,
    actions: chain.actions,
    context: p.context,
  };
}

export function PlayCard({ play, chain }: { play: PlayRef; chain: LabChain | null | undefined }) {
  if (chain) return <ChainCard chain={entryOf(play, chain)} />;
  return (
    <p role="status" className="rounded-row bg-white p-6 text-[14px] text-slate">
      {chain === null ? "No se ha podido cargar esta jugada. Elige otra y vuelve a ella para reintentarlo." : "Cargando la jugada…"}
    </p>
  );
}

export interface PlayRow {
  id: string;
  title: ReactNode;
  clock: string;
  detail: string;
  shots: number;
  goals: number;
  /** The figure the row ends on, worded: "0,12 xG". */
  value: string;
}

export function PlayList({ rows, chosen, onPick, summary }: { rows: PlayRow[]; chosen: string | null; onPick: (id: string) => void; summary: ReactNode }) {
  return (
    <div className="flex min-h-0 flex-col rounded-row bg-white p-3">
      <p className="px-2 text-[14px] text-slate">{summary}</p>
      <ul className="mt-2 flex max-h-[620px] flex-col gap-1 overflow-y-auto pr-1">
        {rows.map((r) => {
          const on = chosen === r.id;
          return (
            <li key={r.id}>
              <button
                type="button"
                aria-pressed={on}
                onClick={() => onPick(r.id)}
                className={`grid w-full grid-cols-[minmax(0,1fr)_auto] items-baseline gap-x-3 rounded-[12px] px-3 py-2 text-left transition-colors ${on ? "bg-spot" : "hover:bg-panel"}`}
              >
                <span className={`truncate text-[15px] font-semibold ${on ? "text-team" : ""}`}>{r.title}</span>
                <span className="text-right text-[14px] whitespace-nowrap text-slate tabular-nums">{r.clock}</span>
                <span className="truncate text-[13px] text-slate">{r.detail}</span>
                <span className={`text-right text-[13px] font-medium tabular-nums ${r.goals ? "text-good" : "text-slate"}`}>
                  {r.goals ? "Gol · " : r.shots ? `${r.shots} tiro${r.shots > 1 ? "s" : ""} · ` : ""}{r.value}
                </span>
              </button>
            </li>
          );
        })}
        {rows.length === 0 && <li className="px-3 py-6 text-[14px] text-slate">Ninguna jugada con estos filtros.</li>}
      </ul>
    </div>
  );
}

export function Pills<T extends string>({ label, value, options, onChange }: { label: string; value: T; options: [T, string][]; onChange: (v: T) => void }) {
  return (
    <div role="group" aria-label={label} className="flex flex-wrap items-center gap-1">
      <span className="mr-1 text-[13px] text-slate">{label}</span>
      {options.map(([k, l]) => (
        <button
          key={k}
          type="button"
          aria-pressed={value === k}
          onClick={() => onChange(k)}
          className={`rounded-pill px-3 py-1 text-[13px] font-semibold transition-colors ${value === k ? "bg-team text-white" : "bg-white text-team hover:bg-spot-deep"}`}
        >
          {l}
        </button>
      ))}
    </div>
  );
}
