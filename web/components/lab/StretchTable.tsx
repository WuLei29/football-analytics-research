"use client";

/**
 * StretchTable — La Liga over the sample's own matches (block 0.2).
 *
 * Renders: # / Club / PJ / Pts / xP / DG / xGD for every club, the Espanyol on
 *          the light band. Over it, which matches it adds up and, when the
 *          sample spans seasons, a pill per season (newest first).
 * Props:   `lab`, the opened file; `spec`, the sample; `which`, A or B in a
 *          comparison, for the dot and the band.
 * Data:    `lib/lab/table.ts`: lab.json for a whole season,
 *          league/{season}/lab-matches.json (WEB_DATA §10c) for a stretch.
 *
 * Added 31 Dec 2026 (the author's layout). Not screen 01's `LeagueTable`: that
 * one is the season's, with its places in Europe and relegation; here five or
 * nineteen matches qualify nobody. No green or red either: the table says what
 * happened, the zones of block 0.1 judge it. On a phone PJ and DG go, and on a
 * very narrow one the club is its abbreviation.
 */

import { useEffect, useMemo, useState } from "react";

import { Crest } from "@/components/shell/Crest";
import { dec, num, signed } from "@/lib/format";
import { CLUB, seasonLabel, type Lab, type SampleSpec } from "@/lib/lab/data";
import { loadLeagueMatches, ranges } from "@/lib/lab/reference";
import { stretchTable, tableSpec, wholeTable, type TableRow } from "@/lib/lab/table";

import { B_COLOR, SampleDot } from "./LabParts";

const EXTRA = "hidden sm:table-cell";

export function StretchTable({ lab, spec, which = null }: { lab: Lab; spec: SampleSpec; which?: "A" | "B" | null }) {
  const { seasons, stretch, whole } = useMemo(() => tableSpec(lab, spec), [lab, spec]);
  const [picked, setPicked] = useState<string | null>(null);
  const season = picked && seasons.includes(picked) ? picked : seasons[0];
  const [got, setGot] = useState<{ key: string; rows: TableRow[] | null } | null>(null);
  const key = `${season} ${JSON.stringify([...(stretch.matchdays?.get(season) ?? [])])} ${stretch.venue}`;

  useEffect(() => {
    if (whole) return;
    let live = true;
    loadLeagueMatches(season).then(
      (files) => { if (live) setGot({ key, rows: stretchTable(lab, season, stretch, files.lab) }); },
      () => { if (live) setGot({ key, rows: null }); },
    );
    return () => { live = false; };
  }, [lab, season, stretch, whole, key]);

  const rows = useMemo(() => (whole ? wholeTable(lab, season) : null), [lab, season, whole]) ?? (got?.key === key ? got.rows : undefined);
  const days = stretch.matchdays?.get(season);
  const venue = stretch.venue === "home" ? ", solo los partidos en casa" : stretch.venue === "away" ? ", solo los partidos fuera" : "";
  const title = `La Liga ${seasonLabel(season)}${days ? `, ${ranges(days)}` : ""}${venue}`;
  const th = "pb-2 text-right font-medium";

  return (
    <div className="flex min-w-0 flex-col gap-3 rounded-row bg-white p-3 sm:p-5">
      <div className="flex min-h-9 flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <h4 className="flex items-center gap-2 text-[14px] font-medium text-ink">{which && <SampleDot which={which} />}{title}</h4>
        {seasons.length > 1 && (
          <div role="group" aria-label={`Temporada de la tabla${which ? ` de la muestra ${which}` : ""}`} className="flex gap-1 rounded-pill bg-panel-deep p-1">
            {seasons.map((s) => (
              <button key={s} type="button" aria-pressed={s === season} onClick={() => setPicked(s)}
                className={`rounded-pill px-3 py-1 text-[13px] font-semibold ${s === season ? "bg-team text-white" : "text-team hover:bg-chalk"}`}>
                {seasonLabel(s)}
              </button>
            ))}
          </div>
        )}
      </div>
      {rows ? (
        <table className="w-full border-separate border-spacing-0 text-[14px] tabular-nums">
          <caption className="sr-only">{title}</caption>
          <thead className="text-[13px] text-slate">
            <tr>
              <th scope="col" className={`${th} w-8 pr-1`}><span aria-hidden="true">#</span><span className="sr-only">Puesto</span></th>
              <th scope="col" className="pb-2 pl-2 text-left font-medium">Club</th>
              <th scope="col" className={`${th} ${EXTRA}`} title="Partidos jugados">PJ</th>
              <th scope="col" className={th} title="Puntos">Pts</th>
              <th scope="col" className={th} title="Puntos esperados">xP</th>
              <th scope="col" className={`${th} ${EXTRA}`} title="Diferencia de goles">DG</th>
              <th scope="col" className={`${th} pr-3`} title="Diferencia de xG">xGD</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => {
              const own = r.abbr === CLUB;
              const td = `py-[6px] ${own ? "bg-spot" : ""}`;
              const soft = own ? "text-ink" : "text-slate";
              return (
                <tr key={r.abbr} aria-current={own ? "true" : undefined}>
                  <td className={`${td} ${soft} rounded-l-full pr-1 text-right`}>{i + 1}</td>
                  <th scope="row" className={`${td} max-w-0 w-full pl-2 text-left sm:w-[46%] ${own ? "font-semibold text-team" : "font-medium text-ink"}`} style={{ color: own && which === "B" ? B_COLOR : undefined }}>
                    <span className="flex min-w-0 items-center gap-2.5"><Crest crest={r.crest} color="var(--color-slate)" abbr={r.abbr} /><span className="truncate max-[380px]:sr-only">{r.name}</span><span aria-hidden="true" className="hidden max-[380px]:inline">{r.abbr}</span></span>
                  </th>
                  <td className={`${td} ${soft} ${EXTRA} pl-2 text-right`}>{num(r.played)}</td>
                  <td className={`${td} pl-2 text-right font-semibold text-ink`}>{num(r.pts)}</td>
                  <td className={`${td} ${soft} pl-2 text-right`}>{dec(r.xp, 1)}</td>
                  <td className={`${td} ${soft} ${EXTRA} pl-2 text-right`}>{signed(r.gd, 0)}</td>
                  <td className={`${td} ${soft} rounded-r-full pr-3 pl-2 text-right`}>{signed(r.xgd, 1)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      ) : (
        <p role="status" className="min-h-[690px] text-[14px] text-slate">
          {rows === undefined ? "Cargando la tabla…" : "No se ha podido cargar la tabla. Recarga la página para volver a intentarlo."}
        </p>
      )}
      {spec.preset === "custom" && <p className="text-[12px] text-slate">Con partidos elegidos a mano, la tabla es la de toda la temporada.</p>}
    </div>
  );
}
