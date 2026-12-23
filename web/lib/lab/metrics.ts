/**
 * metrics.ts — the laboratory's metric registry and copy (md/DATA_LAB.md §4).
 *
 * One entry per metric the lab prints: Spanish label, one-line definition,
 * availability tag (DATA_LAB "G / E / N"), how it is formed from the sums of
 * a sample (`lib/lab/demo.ts` `Totals`), the league reference used for rank
 * and percentile, and which direction is better.
 *
 * DEVIATION, deliberate for the demo: the web rules put every Spanish string
 * in `lib/labels.ts`. The lab's copy lives here, beside the definitions it
 * describes, while the page is a layout to iterate on; it moves into
 * `labels.ts` (and the definitions into the `football-metrics` skill) when the
 * page is built for real. The league means and spreads are INVENTED, except
 * the fases del juego ones (measured on La Liga 2025/26, 16 Dec 2026).
 */

import { binMedian, flowNodes, LEN_EDGES, PHASE_GRID, REGAIN_EDGES, SEC_EDGES, type StateKey, type Totals } from "./demo";

export type Avail = "G" | "E" | "N";
export type Chapter = "resumen" | "posesion" | "defensa" | "transicion" | "balon" | "marcador";
export type Unit = "dec1" | "dec2" | "sdec2" | "pct" | "sec" | "m" | "ms" | "int";

export interface LabMetric {
  key: string;
  label: string;
  def: string;
  avail: Avail;
  chapter: Chapter;
  unit: Unit;
  /** Formed from the sample's sums; null when the denominator is empty. */
  get: (t: Totals) => number | null;
  /** League mean and spread across the 20 clubs (invented). */
  league: [number, number];
  /** Which way is better; null = a style trait, no verdict. */
  better: "up" | "down" | null;
}

const per = (v: number, t: Totals) => (t.matches ? v / t.matches : null);
const share = (a: number, b: number) => (b ? (100 * a) / b : null);
const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);

export const AVAIL_COPY: Record<Avail, { short: string; long: string }> = {
  G: { short: "En gold", long: "Ya es una columna de gold: solo hay que exportarla." },
  E: { short: "Agregación", long: "Sale de gold o silver con una agregación nueva, sin concepto nuevo." },
  N: { short: "Cálculo nuevo", long: "Cálculo nuevo: necesita su definición en football-metrics antes de construirse." },
};

export const METRICS: LabMetric[] = [
  // ── Resumen ────────────────────────────────────────────────────────────────
  { key: "pts_pm", chapter: "resumen", label: "Puntos por partido", unit: "dec2", avail: "G", better: "up", league: [1.37, 0.4],
    def: "Puntos ganados dividido entre partidos jugados.", get: (t) => per(t.pts, t) },
  { key: "xp_pm", chapter: "resumen", label: "xP por partido", unit: "dec2", avail: "N", better: "up", league: [1.37, 0.3],
    def: "Puntos esperados: con el xG de cada tiro como probabilidad independiente de gol, se calcula la distribución exacta del marcador; xP = 3·P(victoria) + P(empate).",
    get: (t) => per(t.xp, t) },
  { key: "pts_minus_xp", chapter: "resumen", label: "Puntos − xP por partido", unit: "sdec2", avail: "N", better: "up", league: [0, 0.18],
    def: "Puntos reales menos puntos esperados, por partido. Positivo: el equipo ha sumado más de lo que merecían sus ocasiones.",
    get: (t) => per(t.pts - t.xp, t) },
  { key: "xgd_pm", chapter: "resumen", label: "xGD por partido", unit: "sdec2", avail: "G", better: "up", league: [0, 0.5],
    def: "xG a favor menos xG en contra, por partido. Penaltis incluidos a 0,79.", get: (t) => per(t.xg - t.xga, t) },
  { key: "gd_minus_xgd", chapter: "resumen", label: "Goles − xG (diferencia) por partido", unit: "sdec2", avail: "G", better: null, league: [0, 0.2],
    def: "Diferencia de goles menos diferencia de xG, por partido: cuánto ha puesto la definición (y la portería) por encima o por debajo de las ocasiones.",
    get: (t) => per(t.gf - t.ga - (t.xg - t.xga), t) },

  // ── Posesión: circulación ──────────────────────────────────────────────────
  { key: "possession", chapter: "posesion", label: "Posesión", unit: "pct", avail: "G", better: null, league: [50, 6],
    def: "Por reloj: cada posesión dura desde su inicio hasta el inicio de la siguiente (de cualquier equipo) o el final del periodo.",
    get: (t) => share(t.possSec, t.possSec + t.oppPossSec) },
  { key: "passes_pm", chapter: "posesion", label: "Pases por partido", unit: "dec1", avail: "G", better: null, league: [430, 70],
    def: "Pases intentados por partido.", get: (t) => per(t.passes, t) },
  { key: "passes_per_op", chapter: "posesion", label: "Pases por posesión en juego abierto", unit: "dec1", avail: "N", better: null, league: [4.6, 0.8],
    def: "Pases por posesión, solo posesiones de juego abierto (sequence_type = open_play) con 3 acciones o más.",
    get: (t) => (t.opPoss ? t.opPasses / t.opPoss : null) },
  { key: "passes_per_min", chapter: "posesion", label: "Pases por minuto de posesión", unit: "dec1", avail: "E", better: null, league: [10.5, 1.1],
    def: "Velocidad de circulación: pases dividido entre los minutos de posesión por reloj.",
    get: (t) => (t.possSec ? t.passes / (t.possSec / 60) : null) },
  { key: "field_tilt", chapter: "posesion", label: "Inclinación del campo", unit: "pct", avail: "G", better: "up", league: [50, 8],
    def: "Toques propios en el último tercio sobre la suma de los dos equipos en su último tercio.",
    get: (t) => share(t.f3Touches, t.f3Touches + t.f3TouchesOpp) },
  { key: "pass_completion", chapter: "posesion", label: "Acierto en el pase", unit: "pct", avail: "G", better: "up", league: [79, 4],
    def: "Pases completados sobre pases intentados.", get: (t) => share(t.passesCompleted, t.passes) },
  { key: "median_pass_len", chapter: "posesion", label: "Longitud mediana del pase", unit: "m", avail: "E", better: null, league: [15.5, 1.6],
    def: "Mediana de la distancia de todos los pases, en metros (se exporta como histograma de 5 m para poder sumar partidos).",
    get: (t) => binMedian(t.lenBins, LEN_EDGES) },
  { key: "long_share", chapter: "posesion", label: "Pases largos (≥ 30 m)", unit: "pct", avail: "G", better: null, league: [12, 2.5],
    def: "Proporción de pases de 30 m o más (gold.action_length). Un 'balón largo' de Opta (Q157) es otra cosa.",
    get: (t) => share(t.len.long, t.passes) },
  { key: "switches_pm", chapter: "posesion", label: "Cambios de orientación", unit: "dec1", avail: "G", better: null, league: [7, 1.5],
    def: "Pases que cruzan 30 m o más a lo ancho, por partido.", get: (t) => per(t.switches, t) },
  { key: "prog_pm", chapter: "posesion", label: "Pases progresivos", unit: "dec1", avail: "G", better: "up", league: [33, 5],
    def: "Pases que acaban al menos un 25% más cerca del centro de la portería que donde empiezan, por partido.",
    get: (t) => per(t.prog, t) },
  { key: "crosses_pm", chapter: "posesion", label: "Centros", unit: "dec1", avail: "G", better: null, league: [15, 3],
    def: "Pases con el calificador de centro (Q2), por partido.", get: (t) => per(t.crosses, t) },

  // ── Posesión: progresión y entrada ─────────────────────────────────────────
  { key: "buildup_reach_f3", chapter: "posesion", label: "Salidas que llegan al último tercio", unit: "pct", avail: "E", better: "up", league: [27, 5],
    def: "Posesiones que empiezan en el tercio propio y alcanzan x ≥ 70 m.",
    get: (t) => share(t.buildup.final, t.buildup.starts) },
  { key: "buildup_shot", chapter: "posesion", label: "Salidas que acaban en tiro", unit: "pct", avail: "E", better: "up", league: [7, 2],
    def: "Posesiones que empiezan en el tercio propio y terminan en tiro.",
    get: (t) => share(t.buildup.shot, t.buildup.starts) },

  // ── Posesión: fases del juego (16 Dec 2026; blocks 1.7 and 1.15). The league
  // means are the MEASURED La Liga 2025/26 values (open play, 3+ actions);
  // the spreads are read off the 20 clubs' range. Style traits: no verdict. ─
  { key: "settled_own", chapter: "posesion", label: "Posesiones que se asientan en su tercio", unit: "pct", avail: "E", better: null, league: [47, 6],
    def: "De las posesiones en juego abierto (3+ acciones) que empiezan en el tercio propio, las que dan 3 o más pases o conducciones en él antes de salir: la fase «Salida de balón» frente a la «Salida rápida» (phases-of-play). Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.own[0], n.own[0] + n.own[1]); } },
  { key: "settled_mid", chapter: "posesion", label: "Posesiones que se asientan en el tercio medio", unit: "pct", avail: "E", better: null, league: [48, 3.5],
    def: "De las posesiones en juego abierto (3+ acciones) que pasan por el tercio medio, las que dan 3 o más pases o conducciones en él. Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.mid[0], n.mid[0] + n.mid[1]); } },
  { key: "settled_final", chapter: "posesion", label: "Posesiones que se asientan en el último tercio", unit: "pct", avail: "E", better: null, league: [42, 4],
    def: "De las posesiones en juego abierto (3+ acciones) que llegan al último tercio, las que dan 3 o más pases o conducciones en él; las demás tiran, centran o la pierden antes. Cuenta la primera visita al tercio.",
    get: (t) => { const n = flowNodes(t.flow); return share(n.fin[0], n.fin[0] + n.fin[1]); } },
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_time_${key}`,
    chapter: "posesion",
    label: `Tiempo ${i % 2 === 0 ? "asentado" : "rápido"} en ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "pct",
    avail: "E",
    better: null,
    league: [[27, 3.5], [9, 4], [38, 3], [6, 1.3], [15, 3], [4, 0.7]][i] as [number, number],
    def: "Parte del tiempo de posesión (posesiones en juego abierto de 3+ acciones) que el equipo pasa en esta fase del juego: suma de la duración de sus tramos (gold.sequence_phase_segments). Asentado: 3 o más pases o conducciones en el tercio; rápido: menos antes de salir.",
    get: (t) => share(t.phaseSec[i], sum(t.phaseSec)),
  })),
  // What follows each phase (block 1.15, second grid). Measured league means
  // and the sd across the 20 clubs, La Liga 2025/26.
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_shot_${key}`,
    chapter: "posesion",
    label: `A tiro tras pasar ${i % 2 === 0 ? "asentada" : "rápida"} por ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "pct",
    avail: "E",
    better: "up",
    league: [[5.2, 1.4], [4.6, 1.9], [9.4, 1.5], [8.1, 2], [21, 2.5], [19.2, 2.4]][i] as [number, number],
    def: "De las posesiones en juego abierto (3+ acciones) que pasan por esta fase (su primera visita al tercio), las que acaban en tiro, en esta fase o en otra posterior. Una posesión cuenta en cada fase por la que pasa.",
    get: (t) => share(t.phaseVia.shot[i], t.phaseVia.n[i]),
  })),
  ...PHASE_GRID.map((key, i): LabMetric => ({
    key: `phase_xg_${key}`,
    chapter: "posesion",
    label: `xG por 100 posesiones que pasan ${i % 2 === 0 ? "asentadas" : "rápidas"} por ${["su tercio", "el tercio medio", "el último tercio"][Math.floor(i / 2)]}`,
    unit: "dec2",
    avail: "E",
    better: "up",
    league: [[0.53, 0.19], [0.54, 0.25], [0.9, 0.22], [0.8, 0.29], [2.28, 0.5], [1.69, 0.35]][i] as [number, number],
    def: "xG de los tiros con los que acaban las posesiones que pasan por esta fase, por cada 100 de esas posesiones: lo que sigue a la fase, no lo que crea dentro de ella.",
    get: (t) => (t.phaseVia.n[i] ? (100 * t.phaseVia.xg[i]) / t.phaseVia.n[i] : null),
  })),
  { key: "ft_entries_pm", chapter: "posesion", label: "Entradas al último tercio", unit: "dec1", avail: "G", better: "up", league: [38, 7],
    def: "Posesiones que cruzan la línea de x = 70 m, por partido (final_third_entries).",
    get: (t) => per(t.entries.short + t.entries.long + t.entries.carry, t) },
  { key: "entries_shot_share", chapter: "posesion", label: "Entradas que acaban en tiro", unit: "pct", avail: "E", better: "up", league: [15, 3],
    def: "Entradas al último tercio cuya posesión termina en tiro.",
    get: (t) => share(t.entriesShot, t.entries.short + t.entries.long + t.entries.carry) },
  { key: "entries_xg", chapter: "posesion", label: "xG por entrada", unit: "dec2", avail: "E", better: "up", league: [0.025, 0.006],
    def: "xG de las posesiones con entrada al último tercio, dividido entre entradas.",
    get: (t) => { const n = t.entries.short + t.entries.long + t.entries.carry; return n ? t.entriesXg / n : null; } },
  { key: "entries_central", chapter: "posesion", label: "Entradas por dentro", unit: "pct", avail: "E", better: null, league: [52, 7],
    def: "Entradas que cruzan x = 70 m por el carril central o los dos intervalos (canales 2, 3 y 4 de gold.pitch_zones).",
    get: (t) => share(t.entryCh[1] + t.entryCh[2] + t.entryCh[3], sum(t.entryCh)) },
  { key: "box_entries_pm", chapter: "posesion", label: "Entradas al área", unit: "dec1", avail: "G", better: "up", league: [17, 4],
    def: "Posesiones que entran en el área rival (pase, centro o conducción), por partido.",
    get: (t) => per(t.boxEntries.pass + t.boxEntries.cross + t.boxEntries.carry, t) },

  // ── Posesión: directo o elaborado ──────────────────────────────────────────
  { key: "direct_speed", chapter: "posesion", label: "Velocidad directa", unit: "ms", avail: "N", better: null, league: [1.6, 0.25],
    def: "Metros ganados hacia la portería por segundo, en posesiones de juego abierto que avanzan 20 m o más.",
    get: (t) => (t.directSec ? t.directProgM / t.directSec : null) },
  { key: "regain_to_shot", chapter: "posesion", label: "De la recuperación al tiro (mediana)", unit: "sec", avail: "N", better: null, league: [13, 2.5],
    def: "Segundos entre el inicio de una posesión ganada (recuperación, entrada o intercepción) y su tiro, mediana.",
    get: (t) => binMedian(t.regainShotBins, SEC_EDGES) },
  { key: "secs_to_box", chapter: "posesion", label: "Segundos hasta el área (mediana)", unit: "sec", avail: "N", better: null, league: [17, 3],
    def: "En posesiones de juego abierto que llegan al área: segundos desde el inicio hasta el primer toque en el área, mediana.",
    get: (t) => binMedian(t.boxSecBins, SEC_EDGES) },
  { key: "directness", chapter: "posesion", label: "Verticalidad", unit: "pct", avail: "G", better: null, league: [27, 4],
    def: "Avance hacia la portería sobre distancia recorrida por el balón, en todas las posesiones (directness).",
    get: (t) => share(t.seqProgression, t.seqDistance) },
  { key: "direct_long_share", chapter: "posesion", label: "Posesiones con juego directo", unit: "pct", avail: "E", better: null, league: [14, 3],
    def: "Posesiones de juego abierto con una fase de juego directo (un envío de 32 m o más hacia delante, a 30° o menos del eje de la portería: has_direct_long) sobre todas las de juego abierto.",
    get: (t) => share(t.directLongSeqs, t.opSeqs) },
  { key: "gk_short_share", chapter: "posesion", label: "Saques de puerta en corto", unit: "pct", avail: "N", better: null, league: [45, 18],
    def: "Saques de puerta (pase con Q124) que terminan antes de x = 35 m, sobre todos los saques de puerta. El umbral es una propuesta: falta fijarlo en football-metrics.",
    get: (t) => share(t.goalKicksShort, t.goalKicks) },

  // ── Defensa ───────────────────────────────────────────────────────────────
  { key: "xga_pm", chapter: "defensa", label: "xG en contra por partido", unit: "dec2", avail: "G", better: "down", league: [1.3, 0.3],
    def: "xG de los tiros del rival, por partido.", get: (t) => per(t.xga, t) },
  { key: "shots_ag_pm", chapter: "defensa", label: "Tiros en contra", unit: "dec1", avail: "G", better: "down", league: [12, 2.5],
    def: "Tiros del rival por partido.", get: (t) => per(t.shotsAg, t) },
  { key: "box_entries_ag_pm", chapter: "defensa", label: "Entradas al área permitidas", unit: "dec1", avail: "E", better: "down", league: [17, 4],
    def: "Posesiones del rival que entran en nuestra área, por partido.", get: (t) => per(t.boxEntriesAg, t) },
  { key: "ppda", chapter: "defensa", label: "PPDA", unit: "dec1", avail: "G", better: "down", league: [11, 2],
    def: "Pases del rival por acción defensiva propia (entrada, intercepción, regate sufrido, falta) en x ≥ 42 m. Menos = más presión.",
    get: (t) => (t.ppdaActs ? t.ppdaPasses / t.ppdaActs : null) },
  { key: "def_line", chapter: "defensa", label: "Altura de las acciones defensivas", unit: "m", avail: "G", better: null, league: [40, 2.5],
    def: "x media de todas las acciones defensivas (entrada, intercepción, despeje, pase bloqueado, recuperación). Sin tracking: es dónde se defiende, no dónde está la línea.",
    get: (t) => (t.lineN ? t.lineSum / t.lineN : null) },
  { key: "cb_line", chapter: "defensa", label: "Altura de los centrales", unit: "m", avail: "N", better: null, league: [28, 2.5],
    def: "x media de las acciones defensivas de los jugadores cuyo puesto de alineación es CB (gold.formation_slot_positions).",
    get: (t) => { const n = sum(t.cbBins); return n ? sum(t.cbBins.map((c, i) => c * (i * 5 + 2.5))) / n : null; } },
  { key: "high_to_pm", chapter: "defensa", label: "Recuperaciones altas", unit: "dec1", avail: "G", better: "up", league: [5, 1.3],
    def: "Recuperaciones en x ≥ 70 m, por partido (high_turnovers).", get: (t) => per(t.highTO, t) },
  { key: "high_to_shots", chapter: "defensa", label: "Tiros tras recuperación alta", unit: "dec1", avail: "G", better: "up", league: [1, 0.35],
    def: "Posesiones nacidas de una recuperación alta que acaban en tiro, por partido.", get: (t) => per(t.highTOShots, t) },
  { key: "opp_build_ended", chapter: "defensa", label: "Salidas rivales cortadas en su tercio", unit: "dec1", avail: "G", better: "up", league: [6, 1.5],
    def: "Posesiones del rival que terminan en su propio tercio, por partido.", get: (t) => per(t.oppBuildEnded, t) },
  { key: "aerial_rate", chapter: "defensa", label: "Duelos aéreos ganados", unit: "pct", avail: "G", better: "up", league: [50, 4],
    def: "Duelos aéreos ganados sobre disputados (Opta registra a los dos contendientes).",
    get: (t) => share(t.aerialW, t.aerialW + t.aerialL) },
  { key: "tackle_rate", chapter: "defensa", label: "Entradas ganadas", unit: "pct", avail: "G", better: "up", league: [63, 5],
    def: "Entradas con éxito sobre entradas.", get: (t) => share(t.tacklesW, t.tackles) },
  { key: "clearances_pm", chapter: "defensa", label: "Despejes", unit: "dec1", avail: "G", better: null, league: [21, 4],
    def: "Despejes por partido.", get: (t) => per(t.clearances, t) },
  { key: "box_def_pm", chapter: "defensa", label: "Acciones defensivas en el área propia", unit: "dec1", avail: "E", better: null, league: [9, 2],
    def: "Entradas, intercepciones, despejes, pases bloqueados y recuperaciones dentro del área propia, por partido. Sin veredicto: muchas dicen que defiende cerca de su portería, no que lo haga mal.",
    get: (t) => per(t.zDef[1] + t.zDef[2] + t.zDef[3], t) },

  // ── Transición ────────────────────────────────────────────────────────────
  { key: "counters_pm", chapter: "transicion", label: "Contraataques", unit: "dec1", avail: "G", better: "up", league: [3, 0.9],
    def: "Posesiones con fase de contraataque: robo en campo propio, ≥ 75% hacia portería, ≥ 16,5 m, ≤ 15 s o ≤ 5 pases.",
    get: (t) => per(t.counters, t) },
  { key: "counter_xg_pm", chapter: "transicion", label: "xG de contraataque", unit: "dec2", avail: "E", better: "up", league: [0.36, 0.12],
    def: "xG de las posesiones con fase de contraataque, por partido.", get: (t) => per(t.counterXg, t) },
  { key: "high_trans_pm", chapter: "transicion", label: "Transiciones altas", unit: "dec1", avail: "G", better: "up", league: [2, 0.8],
    def: "Posesiones con robo en campo rival y juego rápido hacia delante (≤ 20 s o ≤ 8 pases), por partido.",
    get: (t) => per(t.highTrans, t) },
  { key: "regain_secs", chapter: "transicion", label: "Segundos para recuperar (mediana)", unit: "sec", avail: "N", better: "down", league: [14, 3],
    def: "Tras perder el balón en juego abierto: segundos hasta que empieza la siguiente posesión propia, mediana.",
    get: (t) => binMedian(t.regainBins, REGAIN_EDGES) },
  { key: "counterpress_share", chapter: "transicion", label: "Recuperado en 5 s", unit: "pct", avail: "N", better: "up", league: [14, 3],
    def: "Pérdidas en juego abierto recuperadas en 5 segundos o menos (la misma ventana que counterpress_recoveries).",
    get: (t) => share(t.regainBins[0], sum(t.regainBins)) },
  { key: "opp_xg_after_loss", chapter: "transicion", label: "xG rival en 15 s tras pérdida", unit: "dec2", avail: "N", better: "down", league: [0.22, 0.06],
    def: "xG del rival en los 15 segundos siguientes a una pérdida propia (la ventana del contraataque), por partido.",
    get: (t) => per(t.oppXgAfterLoss, t) },
  { key: "regain_forward", chapter: "transicion", label: "Recuperaciones jugadas hacia delante", unit: "pct", avail: "N", better: null, league: [46, 5],
    def: "Posesiones ganadas cuya primera acción con balón progresa (pase o conducción hacia la portería rival).",
    get: (t) => share(t.regainsForward, t.regains) },
  { key: "regain_shot_15", chapter: "transicion", label: "Recuperaciones con tiro en 15 s", unit: "pct", avail: "E", better: "up", league: [6, 1.6],
    def: "Posesiones ganadas que acaban en tiro dentro de los 15 primeros segundos.",
    get: (t) => share(t.regainOutcome.shot, t.regains) },
  { key: "counter_share", chapter: "transicion", label: "Posesiones que son contraataque", unit: "pct", avail: "E", better: null, league: [3.2, 1],
    def: "Posesiones de juego abierto con fase de contraataque (has_counter_attack) sobre todas las de juego abierto.",
    get: (t) => share(t.counters, t.opSeqs) },
  { key: "regain_long_share", chapter: "transicion", label: "Recuperaciones jugadas en largo", unit: "pct", avail: "N", better: null, league: [17, 4],
    def: "Posesiones ganadas (recuperación, entrada o intercepción) cuyo primer pase mide 30 m o más (gold.action_length; un 'balón largo' de Opta, Q157, es otra cosa).",
    get: (t) => share(t.regainsLong, t.regains) },
  { key: "loss_near_share", chapter: "transicion", label: "Recuperado a menos de 5 m", unit: "pct", avail: "N", better: "up", league: [9, 2.5],
    def: "Pérdidas en juego abierto tras las que la siguiente posesión propia empieza a 5 m o menos de donde se perdió y en 10 s o menos: la presión tras pérdida medida en el sitio, no solo en el tiempo.",
    get: (t) => share(t.lossesNear, t.turnovers) },

  // ── Balón parado ──────────────────────────────────────────────────────────
  { key: "sp_xg_pm", chapter: "balon", label: "xG a balón parado", unit: "dec2", avail: "G", better: "up", league: [0.33, 0.09],
    def: "xG de tiros de jugada de estrategia (córner, falta, saque de banda al área; penaltis aparte), por partido.",
    get: (t) => per(sum(t.sp.slice(0, 4).map((r) => r[2])), t) },
  { key: "sp_xg_ag_pm", chapter: "balon", label: "xG a balón parado en contra", unit: "dec2", avail: "G", better: "down", league: [0.33, 0.09],
    def: "Lo mismo para el rival (de su fila de gold.team_match_stats).",
    get: (t) => per(sum(t.sp.slice(0, 4).map((r) => r[6])), t) },
  { key: "sp_share", chapter: "balon", label: "Parte del xG que es balón parado", unit: "pct", avail: "E", better: null, league: [26, 5],
    def: "xG a balón parado (sin penaltis) sobre todo el xG.",
    get: (t) => share(sum(t.sp.slice(0, 4).map((r) => r[2])), t.xg) },
  { key: "xg_per_100_corners", chapter: "balon", label: "xG por cada 100 córners", unit: "dec1", avail: "E", better: "up", league: [3, 0.7],
    def: "xG de las posesiones de córner por cada 100 córners lanzados: el valor de un córner en una unidad legible.",
    get: (t) => (t.sp[0][0] ? (100 * t.sp[0][2]) / t.sp[0][0] : null) },
  { key: "xg_per_100_corners_ag", chapter: "balon", label: "xG por cada 100 córners en contra", unit: "dec1", avail: "E", better: "down", league: [3, 0.7],
    def: "Lo mismo para los córners del rival.",
    get: (t) => (t.sp[0][4] ? (100 * t.sp[0][6]) / t.sp[0][4] : null) },
  { key: "sp_second_xg", chapter: "balon", label: "xG de la segunda jugada", unit: "dec2", avail: "N", better: "up", league: [0.08, 0.03],
    def: "xG de la fase de juego abierto que sigue a una fase de balón parado en la misma posesión (fin de fase: 20 s, despeje a campo propio o control rival).",
    get: (t) => per(t.spSecondXg, t) },

  // ── Marcador ──────────────────────────────────────────────────────────────
  { key: "time_winning", chapter: "marcador", label: "Minutos ganando", unit: "pct", avail: "G", better: "up", league: [30, 9],
    def: "Parte del tiempo de juego (por reloj) con el marcador a favor (gold.team_game_states).",
    get: (t) => share(t.st.w.min, t.st.w.min + t.st.d.min + t.st.l.min) },
  { key: "time_losing", chapter: "marcador", label: "Minutos perdiendo", unit: "pct", avail: "G", better: "down", league: [30, 9],
    def: "Parte del tiempo de juego con el marcador en contra.",
    get: (t) => share(t.st.l.min, t.st.w.min + t.st.d.min + t.st.l.min) },
  { key: "leads_kept", chapter: "marcador", label: "Ventajas convertidas en victoria", unit: "pct", avail: "N", better: "up", league: [68, 10],
    def: "Partidos en los que fue por delante en algún momento y acabó ganando, sobre partidos en los que fue por delante.",
    get: (t) => share(t.leadKept, t.led) },
  { key: "pts_dropped_lead", chapter: "marcador", label: "Puntos perdidos desde ventaja", unit: "dec2", avail: "N", better: "down", league: [0.75, 0.25],
    def: "En los partidos en los que fue por delante: 3 menos los puntos obtenidos, por partido con ventaja.",
    get: (t) => (t.led ? t.ptsDroppedWinning / t.led : null) },
  { key: "deficits_recovered", chapter: "marcador", label: "Desventajas que acaban puntuando", unit: "pct", avail: "N", better: "up", league: [27, 9],
    def: "Partidos en los que fue por detrás y acabó empatando o ganando, sobre partidos en los que fue por detrás.",
    get: (t) => share(t.recovered, t.trailed) },
  { key: "pts_gained_deficit", chapter: "marcador", label: "Puntos ganados desde desventaja", unit: "dec2", avail: "N", better: "up", league: [0.4, 0.17],
    def: "En los partidos en los que fue por detrás: puntos obtenidos, por partido con desventaja.",
    get: (t) => (t.trailed ? t.ptsGainedLosing / t.trailed : null) },
  { key: "lead_minutes", chapter: "marcador", label: "Duración media de una ventaja", unit: "dec1", avail: "N", better: "up", league: [32, 7],
    def: "Minutos por reloj desde que se pone por delante hasta que deja de estarlo (o acaba el partido), media por ventaja.",
    get: (t) => (t.leadSpells ? t.leadMinutes / t.leadSpells : null) },
];

export const METRIC = Object.fromEntries(METRICS.map((m) => [m.key, m])) as Record<string, LabMetric>;

/** Resumen block 0.3: two metrics per phase of the game. */
export const FINGERPRINT = [
  "possession", "direct_speed", "ppda", "def_line", "counters_pm", "regain_secs", "sp_xg_pm", "sp_xg_ag_pm",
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

export const SP_LABEL: Record<string, string> = {
  corner: "Córners",
  fk_indirect: "Faltas indirectas",
  fk_direct: "Faltas directas",
  throw_box: "Saques de banda al área",
  penalty: "Penaltis",
};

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

/** Normal CDF, for the invented league percentile. */
function phi(z: number): number {
  const t = 1 / (1 + 0.2316419 * Math.abs(z));
  const d = 0.3989423 * Math.exp((-z * z) / 2);
  const p = d * t * (0.3193815 + t * (-0.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274))));
  return z > 0 ? 1 - p : p;
}

/** Percentile among the 20 clubs, oriented so that higher is better. */
export function percentile(m: LabMetric, v: number | null): number | null {
  if (v === null) return null;
  const p = phi((v - m.league[0]) / m.league[1]);
  return Math.round(100 * (m.better === "down" ? 1 - p : p));
}

/** Rank 1..20, 1 = best (or highest, for a style trait). */
export function rank(m: LabMetric, v: number | null): number | null {
  if (v === null) return null;
  const p = phi((v - m.league[0]) / m.league[1]);
  const q = m.better === "down" ? 1 - p : p;
  return Math.min(20, Math.max(1, 1 + Math.round((1 - q) * 19)));
}
