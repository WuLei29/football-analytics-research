"use client";

/**
 * PlayerBody — the part of screen 03 the match filter reaches.
 *
 * Renders: the toolbar (player picker left, match filter right), the profile
 * card beside the event map, the percentile cards the page hands in, and the
 * sequence block.
 * Props: the player file, the squad (for the picker), the team and season
 *        slugs, the photo URL, `percentiles` (server-rendered, season-wide,
 *        drawn between the map and the sequences), `demo`.
 * Data:  `players/{player_id}.json`, narrowed by `?partidos=` through
 *        `lib/data/playerFilter.ts`.
 *
 * The smallest client boundary that holds the filter's three readers. The
 * selection is in the URL rather than in state here, so the picker's links
 * can carry it to the next player.
 *
 * It also holds the one link between the map and the sequences (16 Oct
 * 2026): a click on a mark pins that mark's chain, and the page scrolls to
 * the sequence block, which opens it. A pin belongs to the selection it was
 * made in — a new selection redraws the map, so the pin is dropped with it.
 */

import { useMemo, useRef, useState, type ReactNode } from "react";

import {
  filteredBio,
  filteredKpis,
  mapView,
  parseSelection,
  selectedIndices,
} from "@/lib/data/playerFilter";
import { usePartidos } from "@/lib/vista";
import type { PlayerFile, SquadPlayer } from "@/lib/data/types";

import { EventMap } from "./EventMap";
import { MatchFilter } from "./MatchFilter";
import { PlayerPicker } from "./PlayerPicker";
import { PlayerSequences } from "./PlayerSequences";
import { ProfileCard } from "./ProfileCard";

export function PlayerBody({
  file,
  squad,
  team,
  season,
  photo,
  percentiles,
  demo = false,
}: {
  file: PlayerFile;
  squad: SquadPlayer[];
  team: string;
  season: string;
  photo: string | null;
  percentiles: ReactNode;
  demo?: boolean;
}) {
  const param = usePartidos();
  const selection = useMemo(() => parseSelection(param), [param]);
  const idx = useMemo(() => selectedIndices(selection, file.matches), [selection, file.matches]);
  const view = useMemo(() => mapView(file, idx), [file, idx]);
  const p = file.player;
  // The level of a KPI is its card's: the same row, the season's minutes.
  const compared = useMemo(
    () => new Map(file.percentiles?.cards.flatMap((c) => c.metrics.map((m) => [m.key, m] as const)) ?? []),
    [file.percentiles],
  );

  // The chain opened from the map: an index into `sequences.index`, kept
  // with the selection it was picked under (no effect needed to drop it).
  const [pin, setPin] = useState<{ param: string | null; s: number } | null>(null);
  const pinned = pin !== null && pin.param === param ? pin.s : null;
  const sequencesRef = useRef<HTMLElement>(null);

  function openSequence(s: number) {
    setPin({ param, s });
    sequencesRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  return (
    <>
      <div className="mt-6 mb-6 flex flex-wrap items-center justify-between gap-2 lg:mt-8">
        <PlayerPicker players={squad} currentId={p.player_id} team={team} season={season} demo={demo} />
        <MatchFilter matches={file.matches} selection={selection} idx={idx} />
      </div>

      {/* 340px card beside the pitch; the card's photo flexes to the pitch
          card's height so the two columns bottom-align. Stacks below lg. */}
      <section className="grid items-stretch gap-6 lg:grid-cols-[minmax(0,360px)_minmax(0,1fr)] lg:gap-8">
        <ProfileCard
          player={filteredBio(p, file.matches, idx)}
          kpis={filteredKpis(file.kpis, file.matches, idx)}
          photo={photo}
          peerGroup={file.percentiles?.eligible ? file.percentiles.peer_group : null}
          compared={compared}
          seasonMinutes={p.minutes}
        />
        <EventMap
          view={view}
          keeper={p.role === "GK"}
          goalLeague={file.maps.goal.league}
          facedKinds={file.maps.goal.faced_kinds}
          matches={file.matches}
          touchTypes={file.maps.touch_types}
          openedS={pinned}
          onOpenSequence={openSequence}
        />
      </section>

      {percentiles}

      <PlayerSequences
        ref={sequencesRef}
        file={file}
        idx={idx}
        team={team}
        season={season}
        pinned={pinned}
        onUnpin={() => setPin(null)}
        demo={demo}
      />
    </>
  );
}
