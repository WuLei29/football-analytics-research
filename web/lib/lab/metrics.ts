/**
 * metrics.ts — the laboratory's metric registry and copy (md/DATA_LAB.md §4).
 *
 * One entry per metric the lab prints: Spanish label, one-line definition, how
 * it is formed from the sums of a sample (`Totals`), and which direction is
 * better. `readMetric` turns a sample's figure into a zone against the clubs it
 * is compared with (lib/lab/reference.ts, zones.ts); `spread` gives the scale
 * of the whole season. Both go through the same `get`.
 *
 * DEVIATION: the web rules put every Spanish string in `lib/labels.ts`. The
 * lab's copy lives here, beside the definitions it describes, until the page
 * leaves /demo.
 */

import type { LabRankTotals } from "@/lib/data/types";
import { dec, num, pct } from "@/lib/format";
import { sequenceKind } from "@/lib/labels";

import {
  binMedian, CORNER_COUNTS, flowNodes, LEN_EDGES, PHASE_GRID, PLAY_TYPES, REGAIN_EDGES, SEC_EDGES, SP_TYPES, type CornerCount, type League, type PlayType, type StateKey,
} from "./data";
import { readAgainst, type Reading } from "./zones";

export type Chapter = "resumen" | "posesion" | "defensa" | "transicion" | "balon" | "marcador";
export type Unit = "dec1" | "dec2" | "sdec2" | "pct" | "sec" | "m" | "ms" | "int";

export interface LabMetric {
  key: string;
  label: string;
  def: string;
  chapter: Chapter;
  unit: Unit;
  /** Formed from the sample's sums; null when the denominator is empty. */
  get: (t: LabRankTotals) => number | null;
  /** Which way is better; null = a style trait, no verdict. */
  better: "up" | "down" | null;
  /**
   * For a rate over a handful of matches: the count behind it. A tile prints
   * `value` large with `note` under it; a comparison keeps the rate, which two
   * samples of different length can share, and prints `short` beside it.
   */
  tally?: (t: LabRankTotals) => { value: string; note: string; short: string } | null;
  /** The matches the figure is over, when not all of the sample's. */
  over?: (t: LabRankTotals) => number;
  /** One cell of a table or list: never in the summaries (block 0.4, "Lo que mejor hace"). */
  part?: true;
}

/**
 * Metrics where what separates the clubs is mostly luck, each with the reason the
 * reader gets. The rule is a split-half correlation under 0.3, 2025/26 and
 * 2026/27 together; four just over it (leads_kept, pts_dropped_lead,
 * pts_gained_deficit, phase_xg_attacking) stay here by hand, because without
 * Barcelona and Real Madrid they fall well under (md/DATA_LAB.md §9.6;
 * `npm run lab:reliability` measures it again). The figure is printed, but it
 * gets no zone, no verdict colour, and no row in block 0.4.
 */
const NOISY: Record<string, string> = {
  pts_minus_xp: "mide cuánto se apartan los puntos de las ocasiones, y eso rara vez dura. Explica lo que ha pasado, no lo que vendrá.",
  gd_minus_xgd: "mide cuánto se apartan los goles de las ocasiones, y eso rara vez dura. Explica lo que ha pasado, no lo que vendrá.",
  phase_xg_attacking: "unas pocas ocasiones claras deciden la cifra. El porcentaje que acaba en tiro es más estable y sí tiene zona.",
  high_to_shots: "son unos 13 tiros por club en toda una temporada. Las recuperaciones altas sí tienen zona.",
  high_trans_pm: "son unas 20 por club en toda una temporada, y el orden de los clubes cambia de una mitad a la otra.",
  opp_xg_after_loss: "son unos 5 xG por club en toda una temporada: un par de ocasiones claras cambian el orden.",
  xg_per_100_corners: "son unos 80 tiros de córner por club y temporada, y pocos son ocasiones claras. Los córners lanzados sí tienen zona.",
  xg_per_100_corners_ag: "son unos 80 tiros de córner por club y temporada, y pocos son ocasiones claras.",
  sp_second_xg: "son unos 5 xG por club en toda una temporada: un par de ocasiones claras cambian el orden.",
  leads_kept: "un club se pone por delante en unos 21 partidos por temporada, muy pocos para comparar clubes.",
  pts_dropped_lead: "un club se pone por delante en unos 21 partidos por temporada, muy pocos para comparar clubes.",
  deficits_recovered: "un club va por detrás en unos 21 partidos por temporada, muy pocos para comparar clubes.",
  pts_gained_deficit: "un club va por detrás en unos 21 partidos por temporada, y sin el Barcelona y el Real Madrid el orden es casi todo azar.",
  shots_penalty: "son unos siete penaltis por club en toda una temporada.",
  shots_no_arrival: "son dos o tres tiros por club en toda una temporada.",
  shots_counter_attack: "son unos 14 tiros por club en toda una temporada, y el orden de los clubes cambia de una mitad a la otra.",
  errors_pm: "son unos 25 errores por club en toda una temporada, y el orden de los clubes cambia de una mitad a la otra.",
  st_w_xgd: "con el marcador a favor se juegan unos 26 minutos por partido, y unas pocas ocasiones claras deciden la cifra.",
  st_l_xgd: "con el marcador en contra se juegan unos 26 minutos por partido, y unas pocas ocasiones claras deciden la cifra.",
  st_l_shots: "con el marcador en contra se juegan unos 26 minutos por partido, pocos para comparar clubes.",
  lead_minutes: "un club tiene unas 25 ventajas por temporada, y el minuto de un solo gol cambia mucho la media.",
};
/**
 * The cells of blocks 4.2 and 4.3 with no zone, for the same reason: split-half
 * under 0.3, both seasons together (DATA_LAB §9.9). They print the bare figure;
 * the block says why once. `corner_near` (0.59) is here by the author's choice.
 */
const BARE = new Set([
  "sp_xg_corner", "sp_xg_direct_free_kick", "sp_taken_penalty", "sp_xg_penalty",
  "sp_ag_taken_direct_free_kick", "sp_ag_taken_penalty",
  ...["free_kick", "direct_free_kick", "throw_in", "penalty"].flatMap((t) => [`sp_ag_shots_${t}`, `sp_ag_xg_${t}`]),
  "corner_left", "corner_near", "corner_shot",
  ...["short", "in", "out", "six", "left", "near", "shot"].map((k) => `corner_ag_${k}`),
]);
export const isNoisy = (m: LabMetric) => m.key in NOISY || BARE.has(m.key);
/** Why a metric has no zone, to follow "Muy variable: "; null when it has one. */
export const noisyReason = (m: LabMetric): string | null => NOISY[m.key] ?? null;

/** The tipos de jugada that do not start from a set piece. */
export const OPEN_TYPES: readonly PlayType[] = ["positional", "direct_attack", "direct_long", "high_regain", "counter_attack", "no_arrival"];

const per = (v: number, t: LabRankTotals) => (t.matches ? v / t.matches : null);
const share = (a: number, b: number) => (b ? (100 * a) / b : null);
const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);

/** "12 de 21" · "partidos con ventaja (57%)". */
const matchesOf = (n: number, of: number, what: string) =>
  (of ? { value: `${num(n)} de ${num(of)}`, note: `${what} (${pct((100 * n) / of, 0)})`, short: `${num(n)} de ${num(of)}` } : null);
/** "23 puntos" · "en 21 partidos con ventaja". */
const pointsIn = (pts: number, n: number, what: string) => {
  if (!n) return null;
  const points = `${num(pts)} ${pts === 1 ? "punto" : "puntos"}`;
  const matches = `${num(n)} ${n === 1 ? "partido" : "partidos"}`;
  return { value: points, note: `en ${matches} ${what}`, short: `${points} en ${matches}` };
};

export const SP_LABEL: Record<string, string> = {
  corner: "Córners",
  free_kick: "Faltas indirectas",
  direct_free_kick: "Faltas directas",
  throw_in: "Saques de banda al área",
  penalty: "Penaltis",
};

/** Block 4.3. The first four tell clubs apart in their own corners, and only there (DATA_LAB §9.9). */
export const CORNER_HABITS: readonly { key: CornerCount; label: string; def: string }[] = [
  { key: "short", label: "En corto", def: "Córners jugados cerca del banderín, sobre todos los córners." },
  { key: "in", label: "Cerrados", def: "Centros con rosca hacia la portería, sobre todos los córners." },
  { key: "out", label: "Abiertos", def: "Centros con rosca hacia fuera, sobre todos los córners." },
  { key: "six", label: "Al área pequeña", def: "Centros que acaban en el área pequeña, sobre todos los córners." },
  { key: "left", label: "Desde la izquierda", def: "Córners desde la izquierda de quien ataca, sobre todos los córners." },
  { key: "near", label: "Al primer palo", def: "Centros que acaban en la mitad de la portería más cercana al banderín, hasta el punto de penalti, sobre todos los córners." },
  { key: "shot", label: "Acaban en tiro", def: "Córners con algún tiro antes de que el rival se haga con el balón, sobre todos los córners." },
];

// ─── block 5.7: the same trait at each scoreline ────────────────────────────

/** Under this many minutes a scoreline is not read at all; under the second its figure has no zone (DATA_LAB §2.2). */
export const STATE_HIDE_MIN = 30;
export const STATE_FLOOR_MIN = 270;

/**
 * Minutes a club spends at each scoreline per match, the mean of La Liga over
 * both seasons. A sample's weight is its minutes there in these units: 500
 * minutes losing say as much as an average club's 19 matches.
 */
const STATE_MATCH_MIN: Record<StateKey, number> = { w: 25.7, d: 48, l: 25.7 };

type RankState = LabRankTotals["st"][StateKey];

export interface StateTrait {
  key: string;
  label: string;
  note: string;
  unit: Unit;
  better: "up" | null;
  get: (s: RankState) => number | null;
}

const stateRate = (a: number, b: number, s: RankState, k = 1) => (s.min >= STATE_HIDE_MIN && b ? (k * a) / b : null);

export const STATE_TRAITS: readonly StateTrait[] = [
  { key: "xgd", label: "xGD", note: "xG a favor menos xG en contra, cada 90 minutos", unit: "sdec2", better: "up", get: (s) => stateRate(s.xg - s.xga, s.min, s, 90) },
  { key: "shots", label: "Tiros", note: "cada 90 minutos con ese marcador", unit: "dec1", better: "up", get: (s) => stateRate(s.shots, s.min, s, 90) },
  { key: "start", label: "Dónde empieza la posesión", note: "metros desde su portería, media", unit: "m", better: null, get: (s) => stateRate(s.startXSum, s.seqN, s) },
  { key: "long", label: "Pases largos", note: "30 m o más, % de sus pases", unit: "pct", better: null, get: (s) => stateRate(s.longN, s.passN, s, 100) },
  { key: "final", label: "Llega al último tercio", note: "% de sus posesiones de 3+ acciones", unit: "pct", better: "up", get: (s) => stateRate(s.f3N, s.seqN, s, 100) },
  { key: "height", label: "Altura defensiva", note: "metros desde su portería, media", unit: "m", better: null, get: (s) => stateRate(s.lineSum, s.lineN, s) },
];

export const stateKey = (s: StateKey, trait: StateTrait) => `st_${s}_${trait.key}`;

export const METRICS: LabMetric[] = [
  // ── Resumen ────────────────────────────────────────────────────────────────
  { key: "pts_pm", chapter: "resumen", label: "Puntos por partido", unit: "dec2", better: "up",
    def: "Puntos ganados dividido entre partidos jugados.", get: (t) => per(t.pts, t) },
  { key: "xp_pm", chapter: "resumen", label: "xP por partido", unit: "dec2", better: "up",
    def: "Puntos esperados: con el xG de cada tiro como probabilidad independiente de gol, se calcula la distribución exacta del marcador; los xP son tres por la probabilidad de ganar más uno por la de empatar.",
    get: (t) => per(t.xp, t) },
  { key: "pts_minus_xp", chapter: "resumen", label: "Puntos − xP por partido", unit: "sdec2", better: "up",
    def: "Puntos reales menos puntos esperados, por partido. Positivo: el equipo ha sumado más de lo que merecían sus ocasiones.",
    get: (t) => per(t.pts - t.xp, t) },
  { key: "xgd_pm", chapter: "resumen", label: "xGD por partido", unit: "sdec2", better: "up",
    def: "xG a favor menos xG en contra, por partido. Penaltis incluidos a 0,79.", get: (t) => per(t.xg - t.xga, t) },
  { key: "gd_minus_xgd", chapter: "resumen", label: "Goles − xG (diferencia) por partido", unit: "sdec2", better: null,
    def: "Diferencia de goles menos diferencia de xG, por partido: cuánto ha puesto la definición (y la portería) por encima o por debajo de las ocasiones.",
    get: (t) => per(t.gf - t.ga - (t.xg - t.xga), t) },

  // Block 0.6. Over the matches in that venue; a season has twice as many.
  ...([["home", "en casa"], ["away", "fuera"]] as const).flatMap(([side, where]): LabMetric[] => [
    { key: `${side}_pts`, chapter: "resumen", label: `Puntos por partido ${where}`, unit: "dec2", better: "up",
      def: `Puntos ganados ${where} dividido entre partidos jugados ${where}.`,
      get: (t) => (t[`${side}M`] ? t[`${side}Pts`] / t[`${side}M`] : null), over: (t) => 2 * t[`${side}M`] },
    { key: `${side}_xgd`, chapter: "resumen", label: `xGD por partido ${where}`, unit: "sdec2", better: "up",
      def: `xG a favor menos xG en contra, por partido ${where}.`,
      get: (t) => (t[`${side}M`] ? t[`${side}Xgd`] / t[`${side}M`] : null), over: (t) => 2 * t[`${side}M`] },
  ]),

  // ── Posesión: circulación ──────────────────────────────────────────────────
  { key: "possession", chapter: "posesion", label: "Posesión", unit: "pct", better: null,
    def: "Por reloj: cada posesión dura desde su inicio hasta el inicio de la siguiente (de cualquier equipo) o el final del periodo.",
    get: (t) => share(t.possSec, t.possSec + t.oppPossSec) },
  { key: "passes_pm", chapter: "posesion", label: "Pases", unit: "dec1", better: null,
    def: "Pases intentados por partido.", get: (t) => per(t.passes, t) },
  { key: "passes_per_op", chapter: "posesion", label: "Pases por posesión en juego abierto", unit: "dec1", better: null,
    def: "Pases por posesión, solo en posesiones de juego abierto con 3 acciones o más.",
    get: (t) => (t.opPoss ? t.opPasses / t.opPoss : null) },
  { key: "passes_per_min", chapter: "posesion", label: "Pases por minuto de posesión", unit: "dec1", better: null,
    def: "Velocidad de circulación: pases dividido entre los minutos de posesión por reloj.",
    get: (t) => (t.possSec ? t.passes / (t.possSec / 60) : null) },
  { key: "field_tilt", chapter: "posesion", label: "Inclinación del campo", unit: "pct", better: "up",
    def: "Toques propios en el último tercio sobre la suma de los dos equipos en su último tercio.",
    get: (t) => share(t.f3Touches, t.f3Touches + t.f3TouchesOpp) },
  { key: "pass_completion", chapter: "posesion", label: "Acierto en el pase", unit: "pct", better: "up",
    def: "Pases completados sobre pases intentados.", get: (t) => share(t.passesCompleted, t.passes) },
  { key: "median_pass_len", chapter: "posesion", label: "Longitud mediana del pase", unit: "m", better: null,
    def: "La mitad de los pases son más cortos y la otra mitad, más largos.",
    get: (t) => binMedian(t.lenBins, LEN_EDGES) },
  { key: "long_share", chapter: "posesion", label: "Pases largos (≥ 30 m)", unit: "pct", better: null,
    def: "Proporción de pases de 30 m o más, saques incluidos.",
    get: (t) => share(t.len.long, t.passes) },
  { key: "switches_pm", chapter: "posesion", label: "Cambios de orientación", unit: "dec1", better: null,
    def: "Pases que cruzan 30 m o más a lo ancho, por partido.", get: (t) => per(t.switches, t) },
  { key: "prog_pm", chapter: "posesion", label: "Pases progresivos", unit: "dec1", better: null,
    def: "Pases, completados o no, que acaban al menos un 25% más cerca del centro de la portería que donde empiezan, por partido. No cuentan los del portero. Sin veredicto: también los suman los equipos que juegan en largo.",
    get: (t) => per(t.prog, t) },
  { key: "crosses_pm", chapter: "posesion", label: "Centros", unit: "dec1", better: null,
    def: "Pases al área desde los costados, lleguen o no, por partido. No cuentan los córners.", get: (t) => per(t.crosses, t) },

  // ── Posesión: progresión y entrada ─────────────────────────────────────────
  { key: "buildup_reach_f3", chapter: "posesion", label: "Salidas que llegan al último tercio", unit: "pct", better: "up",
    def: "De las posesiones que empiezan en el tercio propio, las que llegan al último tercio.",
    get: (t) => share(t.buildup.final, t.buildup.starts) },
  { key: "buildup_shot", chapter: "posesion", label: "Salidas que acaban en tiro", unit: "pct", better: "up",
    def: "De las posesiones que empiezan en el tercio propio, las que terminan en tiro.",
    get: (t) => share(t.buildup.shot, t.buildup.starts) },

  // ── Posesión: fases del juego (16 Dec 2026; blocks 1.7 and 1.15). Style traits: no verdict. ─
  { key: "settled_own", chapter: "posesion", label: "Posesiones que se asientan en su tercio", unit: "pct", better: null,
    def: "De las posesiones en juego abierto (3+ acciones) que empiezan en el tercio propio, las que dan 3 o más pases o conducciones en él antes de salir. Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.own[0], n.own[0] + n.own[1]); } },
  { key: "settled_mid", chapter: "posesion", label: "Posesiones que se asientan en el tercio medio", unit: "pct", better: null,
    def: "De las posesiones en juego abierto (3+ acciones) que pasan por el tercio medio, las que dan 3 o más pases o conducciones en él. Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.mid[0], n.mid[0] + n.mid[1]); } },
  { key: "settled_final", chapter: "posesion", label: "Posesiones que se asientan en el último tercio", unit: "pct", better: null,
    def: "De las posesiones en juego abierto (3+ acciones) que llegan al último tercio, las que dan 3 o más pases o conducciones en él; las demás tiran, centran o la pierden antes. Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.fin[0], n.fin[0] + n.fin[1]); } },
  // Block 1.7 (31 Dec 2026): what a possession that never slows down gives.
  { key: "unsettled_share", chapter: "posesion", label: "Posesiones que nunca se asientan", unit: "pct", better: null,
    def: "De las posesiones en juego abierto (3+ acciones), las que no llegan a dar 3 pases o conducciones en ninguno de los tercios por los que pasan: siempre hacia delante, o acabadas pronto.",
    get: (t) => share(t.unsettled.n, flowNodes(t.flow).n) },
  { key: "unsettled_shot", chapter: "posesion", label: "Acaban en tiro sin asentarse", unit: "pct", better: "up",
    def: "De las posesiones que nunca se asientan en un tercio, las que acaban en tiro.",
    get: (t) => share(t.unsettled.shot, t.unsettled.n) },
  // Block 1.15's chart of the league.
  { key: "settled_xg_pm", chapter: "posesion", label: "xG tras asentarse arriba", unit: "dec2", better: "up",
    def: "xG por partido de las posesiones en juego abierto que se asientan en el último tercio: 3 o más pases o conducciones en él.",
    get: (t) => per(t.phaseVia.xg[4], t) },
  { key: "fast_xg_pm", chapter: "posesion", label: "xG llegando rápido arriba", unit: "dec2", better: "up",
    def: "xG por partido de las posesiones en juego abierto que pasan rápido por el último tercio: menos de 3 pases o conducciones en él antes de tirar o perderla.",
    get: (t) => per(t.phaseVia.xg[5], t) },
  { key: "open_xg_pm", chapter: "posesion", label: "xG en juego abierto", unit: "dec2", better: "up",
    def: "xG por partido de los tiros que no salen de un córner, una falta, un saque de banda al área ni un penalti.",
    get: (t) => per(sum(OPEN_TYPES.map((p) => t.playTypeXg[PLAY_TYPES.indexOf(p)])), t) },
  // Block 1.13: shots per match of each tipo de jugada.
  ...PLAY_TYPES.map((key, i): LabMetric => ({
    key: `shots_${key}`, chapter: OPEN_TYPES.includes(key) ? "posesion" : "balon", label: `Tiros ${key === "no_arrival" ? "" : "de "}${sequenceKind(key).toLowerCase()}`, unit: "dec1", better: "up",
    def: "Tiros por partido de las jugadas de este tipo.", get: (t) => per(t.playTypeShots[i], t),
  })),
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_time_${key}`,
    chapter: "posesion",
    label: `Tiempo ${i % 2 === 0 ? "asentado" : "rápido"} en ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "pct",
   
    better: null,
    def: "Parte del tiempo de posesión (posesiones en juego abierto de 3+ acciones) que el equipo pasa en esta fase del juego: suma de la duración de sus tramos. Asentado: 3 o más pases o conducciones en el tercio; rápido: menos antes de salir.",
    get: (t) => share(t.phaseSec[i], sum(t.phaseSec)),
  })),
  // What follows each phase (block 1.15, second grid).
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_shot_${key}`,
    chapter: "posesion",
    label: `A tiro tras pasar ${i % 2 === 0 ? "asentada" : "rápida"} por ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "pct",
   
    better: "up",
    def: "De las posesiones en juego abierto (3+ acciones) que pasan por esta fase (su primera visita al tercio), las que acaban en tiro, en esta fase o en otra posterior. Una posesión cuenta en cada fase por la que pasa.",
    get: (t) => share(t.phaseVia.shot[i], t.phaseVia.n[i]),
  })),
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_xg_${key}`,
    chapter: "posesion",
    label: `xG por 100 posesiones que pasan ${i % 2 === 0 ? "asentadas" : "rápidas"} por ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "dec2",
   
    better: "up",
    def: "xG de los tiros con los que acaban las posesiones que pasan por esta fase, por cada 100 de esas posesiones: lo que sigue a la fase, no lo que crea dentro de ella.",
    get: (t) => (t.phaseVia.n[i] ? (100 * t.phaseVia.xg[i]) / t.phaseVia.n[i] : null),
  })),
  { key: "ft_entries_pm", chapter: "posesion", label: "Entradas al último tercio", unit: "dec1", better: "up",
    def: "Posesiones que entran en el último tercio (los 35 metros de la portería rival) con un pase completado o una conducción, por partido. No cuentan los saques (puerta, falta, banda) ni las que ya empiezan ahí.",
    get: (t) => per(t.entries.short + t.entries.long + t.entries.carry, t) },
  { key: "entries_shot_share", chapter: "posesion", label: "Entradas que acaban en tiro", unit: "pct", better: "up",
    def: "Entradas al último tercio cuya posesión termina en tiro.",
    get: (t) => share(t.entriesShot, t.entries.short + t.entries.long + t.entries.carry) },
  { key: "entries_xg", chapter: "posesion", label: "xG por cada 100 entradas", unit: "dec2", better: "up",
    def: "xG de las posesiones con entrada al último tercio, por cada 100 entradas.",
    get: (t) => { const n = t.entries.short + t.entries.long + t.entries.carry; return n ? (100 * t.entriesXg) / n : null; } },
  { key: "entries_central", chapter: "posesion", label: "Entradas por dentro", unit: "pct", better: null,
    def: "Entradas al último tercio por el centro o por los dos intervalos, no por las bandas.",
    get: (t) => share(t.entryCh[1] + t.entryCh[2] + t.entryCh[3], sum(t.entryCh)) },
  { key: "box_entries_pm", chapter: "posesion", label: "Entradas al área", unit: "dec1", better: "up",
    def: "Posesiones que entran en el área rival con un pase completado, un centro completado o una conducción, por partido. No cuentan córners, faltas ni saques de banda.",
    get: (t) => per(t.boxEntries.pass + t.boxEntries.cross + t.boxEntries.carry, t) },
  { key: "box_touches_pm", chapter: "posesion", label: "Toques en el área rival", unit: "dec1", better: "up",
    def: "Acciones con balón dentro del área rival, por partido.", get: (t) => per(t.boxTouches, t) },

  // ── Posesión: directo o elaborado ──────────────────────────────────────────
  { key: "direct_speed", chapter: "posesion", label: "Velocidad directa", unit: "ms", better: null,
    def: "Metros ganados hacia la portería por segundo, en posesiones de juego abierto que avanzan 20 m o más.",
    get: (t) => (t.directSec ? t.directProgM / t.directSec : null) },
  { key: "regain_to_shot", chapter: "posesion", label: "De la recuperación al tiro (mediana)", unit: "sec", better: null,
    def: "Segundos entre el inicio de una posesión ganada (recuperación, entrada o intercepción) y su tiro, mediana.",
    get: (t) => binMedian(t.regainShotBins, SEC_EDGES) },
  { key: "secs_to_box", chapter: "posesion", label: "Segundos hasta el área (mediana)", unit: "sec", better: null,
    def: "En posesiones de juego abierto (3+ acciones) que empiezan fuera del área y llegan a ella: segundos desde el inicio hasta el primer toque dentro, mediana.",
    get: (t) => binMedian(t.boxSecBins, SEC_EDGES) },
  { key: "directness", chapter: "posesion", label: "Verticalidad", unit: "pct", better: null,
    def: "Avance hacia la portería sobre distancia recorrida por el balón, en todas las posesiones.",
    get: (t) => share(t.seqProgression, t.seqDistance) },
  { key: "direct_long_share", chapter: "posesion", label: "Posesiones con juego directo", unit: "pct", better: null,
    def: "Posesiones de juego abierto con una fase de juego directo (un envío de 32 m o más hacia delante, a 30° o menos del eje de la portería) sobre todas las de juego abierto.",
    get: (t) => share(t.directLongSeqs, t.opSeqs) },
  { key: "gk_short_share", chapter: "posesion", label: "Saques de puerta en corto", unit: "pct", better: null,
    def: "Saques de puerta que terminan dentro del tercio propio, sobre todos los saques de puerta.",
    get: (t) => share(t.goalKicksShort, t.goalKicks) },

  // ── Defensa ───────────────────────────────────────────────────────────────
  { key: "xga_pm", chapter: "defensa", label: "xG en contra", unit: "dec2", better: "down",
    def: "xG de los tiros del rival, por partido.", get: (t) => per(t.xga, t) },
  { key: "shots_ag_pm", chapter: "defensa", label: "Tiros en contra", unit: "dec1", better: "down",
    def: "Tiros del rival por partido.", get: (t) => per(t.shotsAg, t) },
  { key: "box_entries_ag_pm", chapter: "defensa", label: "Entradas al área permitidas", unit: "dec1", better: "down",
    def: "Posesiones del rival que entran en nuestra área con un pase, un centro o una conducción, por partido. No cuentan córners, faltas ni saques de banda.", get: (t) => per(t.boxEntriesAg, t) },
  { key: "ppda", chapter: "defensa", label: "PPDA", unit: "dec1", better: "down",
    def: "Pases del rival por acción defensiva propia (entrada, intercepción, regate sufrido, falta), sin contar los 42 metros más cercanos a la portería propia. Menos = más presión.",
    get: (t) => (t.ppdaActs ? t.ppdaPasses / t.ppdaActs : null) },
  { key: "def_line", chapter: "defensa", label: "Altura de las acciones defensivas", unit: "m", better: null,
    def: "Distancia media a la portería propia de todas las acciones defensivas (entrada, intercepción, despeje, pase bloqueado, recuperación). Los datos no siguen a los jugadores sin balón: es dónde se defiende, no dónde está la línea.",
    get: (t) => (t.lineN ? t.lineSum / t.lineN : null) },
  { key: "cb_line", chapter: "defensa", label: "Altura de los centrales", unit: "m", better: null,
    def: "Distancia media a la portería propia de las acciones defensivas de los centrales de la alineación.",
    get: (t) => { const n = sum(t.cbBins); return n ? sum(t.cbBins.map((c, i) => c * (i * 5 + 2.5))) / n : null; } },
  { key: "high_to_pm", chapter: "defensa", label: "Recuperaciones altas", unit: "dec1", better: "up",
    def: "Balones ganados en el último tercio, por partido.", get: (t) => per(t.highTO, t) },
  { key: "high_to_shots", chapter: "defensa", label: "Tiros tras recuperación alta", unit: "dec1", better: "up",
    def: "Posesiones nacidas de una recuperación alta que acaban en tiro, por partido.", get: (t) => per(t.highTOShots, t) },
  { key: "opp_build_ended", chapter: "defensa", label: "Salidas rivales cortadas en su tercio", unit: "pct", better: "up",
    def: "Posesiones del rival en juego abierto (3+ acciones) que empiezan en su tercio y no salen de él.", get: (t) => share(t.oppBuildup.stopped, t.oppBuildup.starts) },
  { key: "aerial_rate", chapter: "defensa", label: "% de duelos aéreos ganados", unit: "pct", better: "up",
    def: "Duelos aéreos ganados sobre disputados (Opta registra a los dos contendientes).",
    get: (t) => share(t.aerialW, t.aerialW + t.aerialL) },
  { key: "tackles_opp_poss", chapter: "defensa", label: "Entradas por 10 min de balón rival", unit: "dec1", better: null,
    def: "Entradas, ganadas o no, por cada 10 minutos de posesión del rival (por reloj): cuánto va al suelo el equipo, sin que cuente a su favor tener menos el balón. Opta apunta aparte las entradas que no tocan el balón, y no están aquí.",
    get: (t) => (t.oppPossSec ? t.tackles / (t.oppPossSec / 600) : null) },
  { key: "clearances_pm", chapter: "defensa", label: "Despejes", unit: "dec1", better: null,
    def: "Despejes por partido.", get: (t) => per(t.clearances, t) },
  { key: "box_def_pm", chapter: "defensa", label: "Acciones defensivas en el área propia", unit: "dec1", better: null,
    def: "Entradas, intercepciones, despejes, pases bloqueados y recuperaciones dentro del área propia, por partido. Sin veredicto: muchas dicen que defiende cerca de su portería, no que lo haga mal.",
    get: (t) => per(t.zDef[1] + t.zDef[2] + t.zDef[3], t) },

  // Block 2.5's line: a figure without a zone.
  { key: "errors_pm", chapter: "defensa", label: "Errores que acaban en tiro o en gol", unit: "dec2", better: "down",
    def: "Errores propios que Opta marca porque llevan a un tiro o a un gol del rival, por partido.",
    get: (t) => per(t.errors[0] + t.errors[1], t) },

  // ── Transición ────────────────────────────────────────────────────────────
  { key: "counters_pm", chapter: "transicion", label: "Contraataques", unit: "dec1", better: "up",
    def: "Posesiones con fase de contraataque: robo en campo propio, ≥ 75% hacia portería, ≥ 16,5 m, ≤ 15 s o ≤ 5 pases.",
    get: (t) => per(t.counters, t) },
  { key: "counter_xg_pm", chapter: "transicion", label: "xG de contraataque", unit: "dec2", better: "up",
    def: "xG de las posesiones con fase de contraataque, por partido.", get: (t) => per(t.counterXg, t) },
  { key: "high_trans_pm", chapter: "transicion", label: "Transiciones altas", unit: "dec1", better: "up",
    def: "Posesiones con robo en campo rival y juego rápido hacia delante (≤ 20 s o ≤ 8 pases), por partido.",
    get: (t) => per(t.highTrans, t) },
  { key: "regain_secs", chapter: "transicion", label: "Segundos para recuperar (mediana)", unit: "sec", better: "down",
    def: "Tras perder el balón en juego abierto (posesiones de 3+ acciones): segundos hasta que empieza la siguiente posesión propia, mediana.",
    get: (t) => binMedian(t.regainBins, REGAIN_EDGES) },
  { key: "counterpress_share", chapter: "transicion", label: "Recuperado en 5 s", unit: "pct", better: "up",
    def: "Pérdidas en juego abierto recuperadas en 5 segundos o menos.",
    get: (t) => share(t.regainBins[0], sum(t.regainBins)) },
  { key: "opp_xg_after_loss", chapter: "transicion", label: "xG rival en 15 s tras pérdida", unit: "dec2", better: "down",
    def: "xG del rival en los 15 segundos siguientes a una pérdida propia (la ventana del contraataque), por partido.",
    get: (t) => per(t.oppXgAfterLoss, t) },
  { key: "regain_shot_15", chapter: "transicion", label: "Recuperaciones con tiro en 15 s", unit: "pct", better: "up",
    def: "Posesiones ganadas que acaban en tiro dentro de los 15 primeros segundos.",
    get: (t) => share(t.regainOutcome.shot, t.regains) },
  { key: "counter_share", chapter: "transicion", label: "Posesiones que son contraataque", unit: "pct", better: null,
    def: "Posesiones de juego abierto con fase de contraataque sobre todas las de juego abierto.",
    get: (t) => share(t.counters, t.opSeqs) },
  { key: "regain_long_share", chapter: "transicion", label: "Recuperaciones jugadas en largo", unit: "pct", better: null,
    def: "Posesiones ganadas (recuperación, entrada o intercepción) cuyo primer pase mide 30 m o más.",
    get: (t) => share(t.regainsLong, t.regains) },

  // ── Balón parado ──────────────────────────────────────────────────────────
  { key: "sp_xg_pm", chapter: "balon", label: "xG a balón parado", unit: "dec2", better: "up",
    def: "xG de tiros de jugada de estrategia (córner, falta, saque de banda al área; penaltis aparte), por partido.",
    get: (t) => per(sum(t.sp.slice(0, 4).map((r) => r[2])), t) },
  { key: "sp_xg_ag_pm", chapter: "balon", label: "xG a balón parado en contra", unit: "dec2", better: "down",
    def: "Lo mismo para el rival.",
    get: (t) => per(sum(t.sp.slice(0, 4).map((r) => r[6])), t) },
  { key: "sp_share", chapter: "balon", label: "Parte del xG que es balón parado", unit: "pct", better: null,
    def: "xG a balón parado (sin penaltis) sobre todo el xG.",
    get: (t) => share(sum(t.sp.slice(0, 4).map((r) => r[2])), t.xg) },
  { key: "corners_pm", chapter: "balon", label: "Córners lanzados", unit: "dec1", better: "up",
    def: "Córners a favor por partido.", get: (t) => per(t.sp[0][0], t) },
  { key: "xg_per_100_corners", chapter: "balon", label: "xG por cada 100 córners", unit: "dec1", better: "up",
    def: "xG de las posesiones de córner por cada 100 córners lanzados: el valor de un córner en una unidad legible.",
    get: (t) => (t.sp[0][0] ? (100 * t.sp[0][2]) / t.sp[0][0] : null) },
  { key: "xg_per_100_corners_ag", chapter: "balon", label: "xG por cada 100 córners en contra", unit: "dec1", better: "down",
    def: "Lo mismo para los córners del rival.",
    get: (t) => (t.sp[0][4] ? (100 * t.sp[0][6]) / t.sp[0][4] : null) },
  { key: "sp_second_xg", chapter: "balon", label: "xG de la segunda jugada", unit: "dec2", better: "up",
    def: "xG de la segunda jugada de córners, faltas y saques de banda al área: lo que sale después de que el rival toque el balón sin llegar a controlarlo, por partido.",
    get: (t) => per(t.spSecondXg, t) },

  // ── Block 4.2: every type, for and against, per match ──────────────────────
  // The shots for are `shots_*` above, the corners taken `corners_pm`.
  ...SP_TYPES.flatMap((type, i): LabMetric[] => {
    const name = SP_LABEL[type];
    const row = (key: string, label: string, def: string, unit: Unit, better: "up" | "down", col: number): LabMetric =>
      ({ key, chapter: "balon", label, def, unit, better, part: true, get: (t) => per(t.sp[i][col], t) });
    return [
      ...(type === "corner" ? [] : [row(`sp_taken_${type}`, `${name}: lanzamientos`, "Lanzamientos por partido.", "dec1", "up", 0)]),
      row(`sp_xg_${type}`, `${name}: xG`, "xG por partido de toda la jugada, hasta que el rival se hace con el balón.", "dec2", "up", 2),
      row(`sp_ag_taken_${type}`, `${name} en contra: lanzamientos`, "Lanzamientos del rival por partido.", "dec1", "down", 4),
      row(`sp_ag_shots_${type}`, `${name} en contra: tiros`, "Tiros del rival por partido.", "dec1", "down", 5),
      row(`sp_ag_xg_${type}`, `${name} en contra: xG`, "xG del rival por partido.", "dec2", "down", 6),
    ];
  }),

  // ── Block 4.3: how the corners are taken, over all of them, short ones in ──
  ...([0, 1] as const).flatMap((side) => CORNER_HABITS.map(({ key, label, def }): LabMetric => ({
    key: `corner_${side ? "ag_" : ""}${key}`, chapter: "balon", label: side ? `${label}, los del rival` : label, def, unit: "pct", better: null, part: true,
    get: (t) => share(t.corners[side][CORNER_COUNTS.indexOf(key)], t.corners[side][0]),
  }))),

  // ── Marcador ──────────────────────────────────────────────────────────────
  { key: "time_winning", chapter: "marcador", label: "Minutos ganando", unit: "pct", better: "up",
    def: "Parte del tiempo de juego (por reloj) con el marcador a favor.",
    get: (t) => share(t.st.w.min, t.st.w.min + t.st.d.min + t.st.l.min) },
  { key: "time_losing", chapter: "marcador", label: "Minutos perdiendo", unit: "pct", better: "down",
    def: "Parte del tiempo de juego con el marcador en contra.",
    get: (t) => share(t.st.l.min, t.st.w.min + t.st.d.min + t.st.l.min) },
  { key: "leads_kept", chapter: "marcador", label: "Ventajas convertidas en victoria", unit: "pct", better: "up",
    def: "Partidos en los que fue por delante en algún momento y acabó ganando, sobre partidos en los que fue por delante.",
    get: (t) => share(t.leadKept, t.led),
    tally: (t) => matchesOf(t.leadKept, t.led, "partidos con ventaja") },
  { key: "pts_dropped_lead", chapter: "marcador", label: "Puntos perdidos desde ventaja", unit: "dec2", better: "down",
    def: "En los partidos en los que fue por delante: 3 menos los puntos obtenidos. Al comparar dos muestras, por partido con ventaja.",
    get: (t) => (t.led ? t.ptsDroppedWinning / t.led : null),
    tally: (t) => pointsIn(t.ptsDroppedWinning, t.led, "con ventaja") },
  { key: "deficits_recovered", chapter: "marcador", label: "Desventajas que acaban puntuando", unit: "pct", better: "up",
    def: "Partidos en los que fue por detrás y acabó empatando o ganando, sobre partidos en los que fue por detrás.",
    get: (t) => share(t.recovered, t.trailed),
    tally: (t) => matchesOf(t.recovered, t.trailed, "partidos con desventaja") },
  { key: "pts_gained_deficit", chapter: "marcador", label: "Puntos ganados desde desventaja", unit: "dec2", better: "up",
    def: "En los partidos en los que fue por detrás: puntos obtenidos. Al comparar dos muestras, por partido con desventaja.",
    get: (t) => (t.trailed ? t.ptsGainedLosing / t.trailed : null),
    tally: (t) => pointsIn(t.ptsGainedLosing, t.trailed, "con desventaja") },
  { key: "lead_minutes", chapter: "marcador", label: "Duración media de una ventaja", unit: "dec1", better: "up",
    def: "Minutos por reloj desde que se pone por delante hasta que deja de estarlo (o acaba el partido), media por ventaja.",
    get: (t) => (t.leadSpells ? t.leadMinutes / t.leadSpells : null),
    tally: (t) => {
      if (!t.leadSpells) return null;
      const n = `${num(t.leadSpells)} ${t.leadSpells === 1 ? "ventaja" : "ventajas"}`;
      return { value: `${dec(t.leadMinutes / t.leadSpells, 0)} min`, note: `de media en ${n}`, short: n };
    } },
  // Block 5.7. Never in the summaries: cells of one table.
  ...(["w", "d", "l"] as const).flatMap((s) => STATE_TRAITS.map((x): LabMetric => ({
    key: stateKey(s, x), chapter: "marcador", label: `${x.label}, ${{ w: "ganando", d: "empatando", l: "perdiendo" }[s]}`, def: x.note,
    unit: x.unit, better: x.better, part: true, get: (t) => x.get(t.st[s]), over: (t) => t.st[s].min / STATE_MATCH_MIN[s],
  }))),
];

export const METRIC = Object.fromEntries(METRICS.map((m) => [m.key, m])) as Record<string, LabMetric>;

/** Resumen block 0.3: two metrics per phase of the game, then where the xG comes from. */
export const FINGERPRINT = [
  "possession", "direct_speed", "ppda", "def_line", "counters_pm", "regain_secs", "open_xg_pm", "sp_xg_pm",
];

export const CHAPTERS: { key: Chapter; label: string; question: string }[] = [
  { key: "resumen", label: "Resumen", question: "¿Cómo le ha ido?" },
  { key: "posesion", label: "Posesión", question: "¿Cómo ataca con balón?" },
  { key: "defensa", label: "Defensa", question: "¿Cómo defiende sin balón?" },
  { key: "transicion", label: "Transición", question: "¿Qué pasa cuando el balón cambia de dueño?" },
  { key: "balon", label: "Balón parado", question: "¿Cuánto vale la estrategia?" },
  { key: "marcador", label: "Marcador", question: "¿Cómo cambia según el resultado?" },
];

export const STATE_LABEL: Record<StateKey, string> = { w: "Ganando", d: "Empatando", l: "Perdiendo" };

/** The ten delivery zones of a corner (`CORNER_ZONES`, DATA_LAB §4.4); near / far relative to the taker. */
export const CORNER_ZONE_LABEL: Record<string, string> = {
  short: "En corto",
  near_side: "Lateral del área, lado cercano",
  six_near: "Área pequeña, primer palo",
  six_far: "Área pequeña, segundo palo",
  spot_near: "Hasta el penalti, primer palo",
  spot_far: "Hasta el penalti, segundo palo",
  edge: "Frontal dentro del área",
  far_side: "Lateral del área, lado lejano",
  rechace: "Rechace, fuera del área",
  far_out: "Lado lejano, fuera del área",
};

/** The corner a corner is taken from, from the taking team's view. */
export const CORNER_SIDE_LABEL: Record<string, string> = { left: "Desde la izquierda", right: "Desde la derecha" };

/** Opta's swing tag on a corner: Q223 in-swinger, Q224 out-swinger. */
export const SWING_LABEL: Record<string, string> = { in: "Cerrado", out: "Abierto" };

export const CHANNEL_LABEL = ["Banda derecha", "Intervalo derecho", "Centro", "Intervalo izquierdo", "Banda izquierda"];

// ─── against the league ─────────────────────────────────────────────────────

/** A club to be compared with, over whatever matches were chosen for it. */
export interface PeerClub {
  abbr: string;
  t: LabRankTotals;
}

/** A sample's figure against the clubs it is compared with; null with no figure or no clubs. */
export function readMetric(m: LabMetric, t: LabRankTotals, clubs: PeerClub[]): Reading | null {
  return readAgainst({ key: m.key, better: m.better, noisy: isNoisy(m) }, m.get(t), m.over?.(t) ?? t.matches, clubs.map((c) => ({ abbr: c.abbr, v: m.get(c.t) })));
}

/** Mean and standard deviation of a metric across the clubs. */
export function spread(m: LabMetric, league: League): { mean: number; sd: number } {
  const xs = league.clubs.map((c) => m.get(c.t)).filter((x): x is number => x !== null);
  const mean = sum(xs) / xs.length;
  return { mean, sd: Math.sqrt(sum(xs.map((x) => (x - mean) ** 2)) / xs.length) };
}

/**
 * How big a difference between two samples is, against what separates two
 * clubs of the league: "small" is closer than about 3 of every 10 pairs of
 * clubs (0.5 sd), "large" further apart than 7 of 10 (1.5 sd). It measures
 * size, not certainty: a short sample moves a lot by chance.
 */
export function gapSize(m: LabMetric, d: number, league: League): "small" | "large" | null {
  const { sd } = spread(m, league);
  if (isNoisy(m) || !(sd > 0)) return null;
  const z = Math.abs(d) / sd;
  return z < 0.5 ? "small" : z >= 1.5 ? "large" : null;
}
