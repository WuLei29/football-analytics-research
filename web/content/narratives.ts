/**
 * narratives.ts — the authored prose of the site.
 *
 * Renders into: "Mi lectura de la temporada" on the landing (since 29 Dec
 * 2026; it was on screen 01) and the reading of a match on screen 02.
 * Data:  NONE. This is the one file on the site whose content is written by
 *        hand rather than exported (`md/WEB_DATA.md` §3.7). The export ships
 *        numbers; a reading of a season is a judgement, and a judgement has
 *        to be written by someone.
 *
 * Format decision (`WEB_DATA.md` §14 item 4): plain TypeScript modules, not
 * MDX. A paragraph is a list of parts so that a figure can carry a link to
 * the page that shows it, and a wrong target is a type error.
 *
 * Rule for anything written here: **every number in the prose must exist in
 * the data files**. A season in progress goes stale with every matchday, so
 * each reading says which one it was written after (`through`), on the page
 * too. What the texts below rest on: `md/WEB_REVIEW_VF.md` §2.
 */

import type { ComparisonKey } from "@/lib/lab/data";

/** Where a figure in the text leads: the page that shows it. */
export type FactTarget =
  | { page: "season" }
  | { page: "matches" }
  | { page: "match"; id: number }
  | { page: "compare"; preset: ComparisonKey };

export type ReadingPart = string | { text: string; to: FactTarget };

export interface SeasonReading {
  /** The last matchday the text knows about. */
  through: number;
  paragraphs: ReadingPart[][];
}

/** One authored block of plain paragraphs (a match). */
export interface Narrative {
  paragraphs: string[];
  /** Optional closing line, e.g. what the reading is based on. */
  provenance?: string;
}

const COACHES: FactTarget = { page: "compare", preset: "entrenadores" };
const HALVES: FactTarget = { page: "compare", preset: "vueltas" };

/** The reading of a season, keyed by `{team}/{season}`. A season with no
 *  entry shows its figures and record alone. */
export const seasonReadings: Record<string, SeasonReading> = {
  "espanyol/2025-26": {
    through: 38,
    paragraphs: [
      [
        "El Espanyol de Manolo González firmó uno de sus mejores arranques del siglo: llegó al parón navideño ",
        { text: "5.º, con 33 puntos en 17 jornadas", to: { page: "season" } },
        " (10 victorias, 3 empates y 4 derrotas). Eran unos siete puntos más de los que merecían sus ocasiones, según el xG.",
      ],
      [
        "A partir de ahí, una segunda vuelta para olvidar. La ansiada victoria no llegó hasta ",
        { text: "la jornada 36, el 13 de mayo", to: { page: "match", id: 995 } },
        ": casi cinco meses y ",
        { text: "18 partidos sin ganar, con 6 empates y 12 derrotas", to: { page: "matches" } },
        ", de un equipo que se cayó futbolística y anímicamente. En ese tramo ",
        { text: "nadie sumó menos en La Liga", to: HALVES },
        ".",
      ],
      [
        "Las dos victorias seguidas ante el Athletic y Osasuna, a falta de tres jornadas para el final, dieron " +
          "la salvación en una temporada que, después de una primera vuelta fantástica, apuntaba a ser " +
          "ilusionante y a objetivos más ambiciosos.",
      ],
    ],
  },
  "espanyol/2026-27": {
    through: 17,
    paragraphs: [
      [
        "El inicio con Manolo González ilusionó por el juego, con 7 puntos en cinco jornadas. A partir de la sexta " +
          "el equipo se cayó: ",
        { text: "un punto de quince", to: { page: "matches" } },
        ". Entre los partidos que se escaparon en los últimos minutos, cuatro en diez jornadas, las sensaciones y la " +
          "eliminación de la Copa, llegó su destitución.",
      ],
      [
        "Después de ",
        { text: "una gran victoria en la Cerámica", to: { page: "match", id: 2600 } },
        " de la mano de Sergio García, Eder Sarabia asumió las riendas. El Espanyol lleva siete partidos sin perder, " +
          "seis con él, y en ese tramo solo cinco equipos han sumado más. ",
        { text: "1,67 puntos por partido", to: COACHES },
        ", el doble que en las diez primeras jornadas; cuatro porterías a cero y ",
        { text: "3 goles encajados, el que menos de La Liga", to: { page: "matches" } },
        "; y solo ",
        { text: "el 5,5 % de los minutos por detrás", to: COACHES },
        ".",
      ],
      [
        "Pero lo más importante es la mejoría en el juego: un Espanyol protagonista en casa y con más balón también " +
          "fuera. Y la sensación de que pudieron ser más puntos, con los empates de ",
        { text: "Alavés en el 94", to: { page: "match", id: 4818 } },
        " y ",
        { text: "Celta en el 84", to: { page: "match", id: 4832 } },
        ". Contra todo pronóstico, el equipo ha adoptado rápido y bien la idea de Eder, y se espera que vaya a mejor " +
          "en lo que queda de temporada. Veremos.",
      ],
    ],
  },
};

/**
 * The reading of one match, keyed by `match_id`. Empty on purpose: 41 matches
 * of prose is 41 matches of writing, and a generated paragraph dressed as a
 * reading would be worse than no block. The page omits the block when there is
 * no entry, so adding one is adding a key here and nothing else.
 */
export const matchReadings: Record<number, Narrative> = {};

export function seasonReading(team: string, season: string): SeasonReading | null {
  return seasonReadings[`${team}/${season}`] ?? null;
}

export function matchReading(matchId: number): Narrative | null {
  return matchReadings[matchId] ?? null;
}
