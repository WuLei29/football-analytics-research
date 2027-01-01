/**
 * labels.ts — every string a reader sees, in Spanish, in one file.
 *
 * The site is Spanish only (WEB_PLAN.md decision 4). The design prototype is
 * written in English; its copy is translated here as each block is built. The
 * point of the single file is not translation for its own sake — it is that a
 * second language later costs one more file, not a sweep of every component.
 *
 * Rule: a component never contains a Spanish sentence. It imports one from
 * here. (Numbers go through `lib/format.ts` for the same reason.)
 */

/* --------------------------------------------------------------------------
 * The site itself
 * ------------------------------------------------------------------------ */

export const site = {
  /** Used in <title>, the masthead, and the Open Graph card (the author's choice, 1 Jan 2027). */
  name: "El mágico en datos",
  /** The home tab and the link preview: the name alone does not say "Espanyol" to a search. */
  title: "El mágico en datos · Cómo juega el Espanyol",
  /** The one-line description under the title and in page metadata. */
  tagline: "Cómo juega el RCD Espanyol, qué hace bien, qué hace mal y por qué, con datos de cada partido.",
} as const;

/* --------------------------------------------------------------------------
 * The landing page
 * ------------------------------------------------------------------------ */

/**
 * The landing, `/`, in the Pizarra world (24 Oct 2026). Since 29 Dec 2026 it
 * opens with what the site is for, in the author's words, and the season's
 * reading (`content/narratives.ts`). Every sentence here with a number in it
 * is built from the data, never typed. `headline` and `xgLine` are the season
 * page's h1.
 */
export const landing = {
  navLabel: "Navegación principal",
  /** The phone's menu button, to a screen reader, and its first row. */
  sectionMenu: "Menú de secciones",
  navHome: "Inicio",
  /** The nav's season pill, to a screen reader. */
  seasonMenu: (label: string) => `Temporada ${label}: cambiar de temporada`,
  /** "15º con 7 puntos." */
  headline: (position: number, points: number) =>
    `${position}º con ${points} ${points === 1 ? "punto" : "puntos"}.`,
  /** The second line, in blue: the same club, ranked by xG difference. */
  xgLine: (rank: number) => `En diferencia de xG,\u00a0${rank}º.`,
  /** "7 partidos de la temporada 2026/2027: 2 victorias, 1 empate y 4 derrotas; 10 goles a favor y 10 en contra." */
  record: (
    played: number,
    label: string,
    won: number,
    drawn: number,
    lost: number,
    gf: number,
    ga: number,
  ) =>
    `${played} ${played === 1 ? "partido" : "partidos"} de la temporada ${label}: ` +
    `${won} ${won === 1 ? "victoria" : "victorias"}, ${drawn} ${drawn === 1 ? "empate" : "empates"} ` +
    `y ${lost} ${lost === 1 ? "derrota" : "derrotas"}; ${gf} goles a favor y ${ga} en contra.`,
  /** The landing's h1: the second part in team blue. */
  h1: ["Entender al Espanyol,", "más allá del resultado."],
  lead:
    "Una página hecha por un perico para todos los pericos: cómo juega el equipo, qué hace bien, qué hace mal " +
    "y el porqué de sus resultados.",
  ctaLab: "Explorar el laboratorio",
  ctaMission: "Por qué esta página",
  readingHeading: (label: string) => `Mi lectura de la temporada ${label}`,
  readingThrough: (matchday: number) => `Escrita después de la jornada ${matchday}.`,

  figuresHeading: (label: string) => `La temporada ${label} en cifras`,
  /** "5 victorias, 6 empates y 6 derrotas · 19 goles a favor y 17 en contra" */
  recordShort: (won: number, drawn: number, lost: number, gf: number, ga: number) =>
    `${won} ${won === 1 ? "victoria" : "victorias"}, ${drawn} ${drawn === 1 ? "empate" : "empates"} ` +
    `y ${lost} ${lost === 1 ? "derrota" : "derrotas"} · ${gf} goles a favor y ${ga} en contra`,
  figurePosition: "posición",
  figurePoints: "puntos",
  figureXg: "diferencia de xG",
  rankOf: (rank: number, of: number) => `${rank}º de ${of}`,
  trendCaption: "xG a favor menos xG en contra, partido a partido: verde si genera más, rojo si concede más",
  trendTitle: (n: number) =>
    `Diferencia de xG de cada uno de los ${n} partidos: por encima de la línea, el Espanyol generó más que su rival.`,
  trendKeys: "Las flechas izquierda y derecha recorren los partidos.",
  ctaSeason: "Ver la temporada",
  ctaLatest: (title: string) => `Último partido: ${title}`,
  byline: "Análisis de",
  linkedin: "LinkedIn",
  github: "GitHub",
  status: (matchday: number, date: string) => `Datos hasta la jornada ${matchday} · ${date}`,
  /** Shown when the current season has no match yet and the page falls back. */
  previousSeasonNote: (label: string) => `La nueva temporada aún no ha empezado: esto es ${label}.`,

  indexHeading: "Cada nivel abre el siguiente",
  indexDek: "De la temporada al partido, del partido al jugador y, en el laboratorio, a tus propias preguntas.",
  soon: "Pronto",
  /** The current level in the numbered exits at the foot of a page. */
  exitsCurrent: "Estás aquí",
  chapters: {
    season: { title: "Temporada", dek: (seasons: number) => `Tabla, forma, xG y xT · ${seasons} temporadas` },
    match: { title: "Partido", dek: "Todos los partidos, con mapa de tiros y momentum" },
    player: { title: "Jugador", dek: (n: number) => `${n} jugadores · comparados por posición` },
    lab: { title: "Laboratorio", dek: "Elige los partidos, compara y busca jugadas" },
    method: { title: "Método", dek: "Cómo se calcula cada métrica" },
  },
  /** Thumbnail descriptions, for screen readers. */
  thumbSeason: "Diferencia de xG por partido",
  thumbMatch: "Tiros del último partido",
  thumbLab: "Dos muestras comparadas en cuatro métricas",

  /** The spot panel: the Laboratorio, working. */
  lab: {
    heading: "El laboratorio: los datos, en tus manos",
    lead:
      "Aquí no lees una conclusión, la buscas tú. Elige un tramo de partidos y mira qué ha cambiado. " +
      "Irá creciendo; esto ya se puede hacer:",
    tools: {
      team: { title: "Analizar un período", dek: "Los partidos que elijas, frente a los demás clubes de La Liga" },
      compare: { title: "Comparar dos períodos", dek: "Un entrenador y otro, una vuelta y la siguiente" },
      sequences: { title: "Buscar jugadas", dek: "Dibuja un camino en el campo y mira cuándo lo hace el equipo" },
    },
    switchLabel: "Comparación",
    presets: {
      entrenadores: "Sarabia y Manolo",
      vueltas: "Primera y segunda vuelta 2025/26",
      campo: "En casa y fuera",
    } as Record<string, string>,
    /** Lab names too short for someone who has not opened it yet. */
    rowLabels: { xgd_pm: "Diferencia de xG por partido" } as Record<string, string>,
    matches: (n: number) => `${n} ${n === 1 ? "partido" : "partidos"}`,
    difference: "Diferencia de A respecto a B:",
    key:
      "A la derecha, la diferencia: verde si A mejora, rojo si empeora, gris si es un rasgo de estilo. " +
      "La banda va del club más bajo al más alto de La Liga; la raya es la media.",
    openComparison: "Abrir esta comparación",
  },

  latestHeading: "El último partido, tiro a tiro",
  latestMeta: (matchday: number, date: string) => `Jornada ${matchday} · ${date}`,
  latestHint:
    "Pasa el cursor por un tiro del Espanyol, o llega a él con el teclado: " +
    "se dibuja la posesión que lo creó.",
  shotLabel: (minute: number, name: string, xg: string, outcome: string) =>
    `Minuto ${minute}, ${name}, xG ${xg}, ${outcome}. Dibujar la posesión.`,
  rivalShotsLabel: (abbr: string, n: number) => `${n} tiros de ${abbr}, en rojo`,
  unlinkedShotsLabel: (n: number) => `${n} tiros más del Espanyol, sin posesión dibujable`,
  chainCaption: (minute: number, name: string, xg: string, outcome: string) =>
    `${minute}' · ${name} · xG ${xg} · ${outcome}`,
  chainDetail: (events: number, passes: number, seconds: number) =>
    `Posesión de ${events} acciones y ${passes} ${passes === 1 ? "pase" : "pases"}, ${seconds} s`,
  chainXt: (xt: string) => ` · xT ${xt}`,
  noChain: "Este tiro no tiene una posesión dibujable (menos de tres acciones).",
  ownGoalNoChain: "Sin posesión dibujable: es del rival, o tiene menos de tres acciones.",
  openMatch: "Ver el partido completo",

  authorHeading: "Quién está detrás",
  /** The mission in short; the whole text is the methodology's first section. */
  authorBody: [
    "La misión es abrir la plataforma a todos los aficionados del Espanyol, una de las aficiones más exigentes " +
      "con su equipo, para que puedan dar un paso más en su seguimiento, antes y después de cada partido.",
    "Lo que ves es la última capa. Debajo hay una base de datos propia con los partidos de La Liga desde 2025/2026, " +
      "modelos de xG y VAEP entrenados para este proyecto y métricas propias. Está hecha para crecer.",
  ],
  missionLink: "Leer la misión completa",
  repoLink: "El código, en GitHub",
} as const;

/** The corner key under the two spot-panel shot maps (`ShotLegend`). */
export const shotLegend = {
  label: "Leyenda del mapa de tiros",
  goal: "Gol",
  onTarget: "A puerta",
  offTarget: "Fuera o bloqueado",
  size: "Tamaño = xG",
  ownGoal: "En propia",
  unlinked: "Sin posesión dibujable",
} as const;

/* --------------------------------------------------------------------------
 * Provenance. Shown in the footer and expanded on the methodology page.
 * WEB_PLAN.md §6: the source is named, the derivations are the author's.
 * ------------------------------------------------------------------------ */

export const provenance = {
  /** Keyed by `manifest.source.metrics_note`. */
  metricsNote: {
    derived_by_author:
      "Todas las métricas (xG, xT, VAEP, secuencias y fases) son derivaciones " +
      "propias del autor a partir de los datos de eventos.",
  } as Record<string, string>,
  sourceLine: (provider: string) => `Datos: ${provider}`,
  unaffiliated:
    "Proyecto personal sin relación con el RCD Espanyol ni con LaLiga. " +
    "Los escudos pertenecen a sus clubes. Sin fines comerciales.",
  buildLine: (stamp: string) => `Datos generados el ${stamp}`,
} as const;

/* --------------------------------------------------------------------------
 * Metric definitions.
 *
 * The two action-value metrics a reader can choose between (the sequence
 * browser). `short` is the one-line answer beside the list; `long` is the
 * paragraph under it; `inText` is the name inside a sentence. Wherever a
 * selector offers them it must draw these, so they are never explained two
 * different ways. The play's danger replaced its summed VAEP on 28 Dec 2026:
 * the sum says how a play ended, not how far it got (GOLD_LAYER §4.1.5).
 * ------------------------------------------------------------------------ */

export type SequenceMetric = "xt" | "danger";

/** What every list of plays opens sorted by (the author, 28 Dec 2026). */
export const DEFAULT_SEQUENCE_METRIC: SequenceMetric = "danger";

export const metricDefinitions: Record<
  SequenceMetric,
  { abbr: string; inText: string; name: string; short: string; long: string }
> = {
  xt: {
    abbr: "xT",
    inText: "xT",
    name: "Amenaza esperada",
    short: "xT: cuánto acercan el balón a la portería sus pases y conducciones, sumados.",
    long:
      "Cada zona del campo tiene un valor según la probabilidad de marcar " +
      "desde ella. Un pase o una conducción vale la diferencia entre la zona " +
      "de llegada y la de salida. Mide la construcción del juego, no el " +
      "remate: un tiro o una entrada no suman xT.",
  },
  danger: {
    abbr: "Peligro",
    inText: "peligro",
    name: "Peligro máximo",
    short: "Peligro: la probabilidad de marcar más alta que tuvo la jugada antes de tirar.",
    long:
      "El modelo VAEP estima, después de cada acción, la probabilidad de " +
      "marcar en las diez siguientes. El peligro de una jugada es la más alta " +
      "que alcanzó, sin contar los tiros: un mal último pase no borra lo que " +
      "se había creado, y una gran ocasión fallada cuenta igual que un gol.",
  },
};

/* --------------------------------------------------------------------------
 * Metric names.
 *
 * The keys are the ones the export writes; see `md/WEB_DATA.md` §5.1 for the
 * 24 team-profile metrics and §6 for the KPI strip. Every key that appears in
 * a data file must appear here, so a metric added to the export without a
 * Spanish name shows up as a missing label rather than as an English one.
 * ------------------------------------------------------------------------ */

/** The five KPI cards at the top of screen 01. */
export const kpiLabels: Record<string, string> = {
  points: "Puntos",
  xg_difference: "Diferencia de xG",
  possession_pct: "Posesión",
  goals_for: "Goles a favor",
  set_piece_goals_for: "Goles a balón parado",
  // secondary values
  points_per_match: "por partido",
  goals_per_match: "por partido",
  xg_difference_per_match: "por partido",
  set_piece_goal_share: "de los goles",
};

/** The four team-profile cards (WEB_DATA.md §5.1). */
export const profileCardLabels = {
  defensive: "Defensa",
  possession: "Posesión",
  progression: "Progresión",
  finishing: "Finalización",
} as const;

/** The 24 team-profile metrics, in the design's card order. */
export const metricLabels: Record<string, string> = {
  // Defensa
  defensive_line_height: "Altura defensiva",
  aerials_won: "Duelos aéreos ganados",
  aerial_win_rate: "% duelos aéreos",
  tackles_won: "Entradas ganadas",
  tackle_success_rate: "% entradas",
  fouls_committed: "Faltas cometidas",
  // Posesión
  possession_pct: "Posesión",
  pass_share_def_third: "Pases · primer tercio",
  pass_share_mid_third: "Pases · tercio medio",
  pass_share_att_third: "Pases · último tercio",
  touches_in_box: "Toques en el área",
  field_tilt: "Inclinación del campo",
  // Progresión
  progressive_passes: "Pases progresivos",
  progressive_passes_completed: "Pases prog. completados",
  crosses: "Centros",
  progressive_carries: "Conducciones progresivas",
  take_ons: "Regates intentados",
  take_on_success_rate: "% regates",
  // Finalización
  shot_accuracy: "% tiros a puerta",
  npxg_for: "npxG a favor",
  xg_per_shot: "xG por tiro",
  xg_open_play: "xG en juego abierto",
  xg_set_piece: "xG a balón parado",
  xg_fast_break: "xG en contraataque",
};

/** The unit of a profile metric that is neither a count nor a share. */
export const metricUnits: Record<string, string> = { defensive_line_height: "m" };

/**
 * What each profile metric counts, for the card its name opens. The
 * definitions are the football-metrics skill's; the thirds are 35 and 70 m.
 */
export const metricDefs: Record<string, string> = {
  defensive_line_height:
    "A cuántos metros de su portería defiende: la media de dónde hace sus entradas, intercepciones, despejes, pases bloqueados y recuperaciones. No es la línea de los centrales, que estos datos no registran.",
  aerials_won: "Duelos por alto ganados, por partido.",
  aerial_win_rate: "Duelos por alto ganados sobre los disputados.",
  tackles_won: "Entradas tras las que el balón se queda en el equipo, por partido.",
  tackle_success_rate: "De las entradas que tocan el balón, las que lo dejan en el equipo. No cuentan los intentos fallidos.",
  fouls_committed: "Faltas que comete el equipo, por partido.",
  possession_pct: "Parte del tiempo de juego en que el balón es del equipo, medida por reloj y no por número de pases.",
  pass_share_def_third: "De todos los pases del equipo, los que salen de su primer tercio, el más cercano a su portería.",
  pass_share_mid_third: "De todos los pases del equipo, los que salen del tercio medio.",
  pass_share_att_third: "De todos los pases del equipo, los que salen del último tercio, el más cercano a la portería rival.",
  touches_in_box: "Acciones con balón dentro del área rival, por partido.",
  field_tilt:
    "De todos los toques de los dos equipos en su último tercio, los que son de este. Más de 50 %: se juega más cerca de la portería rival.",
  progressive_passes: "Pases, lleguen o no, que acercan el balón a la portería rival al menos un 25 %, sin contar los del portero. Por partido. También los suman los equipos que juegan en largo.",
  progressive_passes_completed: "Los pases progresivos que llegan a un compañero, sin contar los del portero. Por partido.",
  crosses: "Centros al área, lleguen o no, por partido.",
  progressive_carries: "Conducciones que acercan el balón a la portería rival al menos un 25 %. Por partido.",
  take_ons: "Intentos de superar a un rival con el balón controlado, por partido.",
  take_on_success_rate: "Regates completados sobre intentados.",
  shot_accuracy: "Tiros que van a portería (gol o parada) sobre todos los tiros.",
  npxg_for: "Goles esperados por la calidad de sus tiros, sin contar penaltis. Por partido.",
  xg_per_shot: "Calidad media de cada tiro: los goles esperados que vale, penaltis incluidos.",
  xg_open_play: "Goles esperados de los tiros que no salen de un córner, una falta, un saque de banda al área ni un penalti. Por partido.",
  xg_set_piece: "Goles esperados de las jugadas de córner, falta y saque de banda al área, sin penaltis. Por partido.",
  xg_fast_break: "Goles esperados de los tiros que Opta marca como contraataque, por partido. Son parte del juego abierto.",
};

/** The four player-leader boxes on screen 01. */
export const leaderLabels: Record<string, string> = {
  goals: "Goles",
  vaep_no_shots_per_90: "VAEP sin tiros por 90",
  progressive_passes: "Pases progresivos",
  carries_into_final_third: "Conducciones al últ. tercio",
};

/**
 * Look a label up, and say so loudly when it is missing. Returning the raw key
 * would put `xg_fast_break` on the page and nobody would notice for weeks.
 */
export function label(dictionary: Record<string, string>, key: string): string {
  return dictionary[key] ?? `⟨${key}⟩`;
}

/* --------------------------------------------------------------------------
 * Visualisations (Phase 4).
 *
 * Marks carry no text, but everything around them does: the accessible title
 * of each figure, the legend under it, and the tooltip that follows the
 * cursor. Same rule as everywhere else — a component holds no Spanish.
 * ------------------------------------------------------------------------ */

/** Body part of a shot, from `shots[].body_part` (WEB_DATA §7). */
const bodyPartLabels: Record<string, string> = {
  right_foot: "Pie derecho",
  left_foot: "Pie izquierdo",
  head: "Cabeza",
  other: "Otra",
};

/** Outcome of a shot, from `shots[].outcome`. */
const shotOutcomeLabels: Record<string, string> = {
  goal: "Gol",
  saved: "Parada",
  off_target: "Fuera",
  woodwork: "Al palo",
  blocked: "Bloqueado",
};

export function shotBodyPart(key: string): string {
  return label(bodyPartLabels, key);
}

export function shotOutcome(key: string): string {
  return label(shotOutcomeLabels, key);
}

/** An own goal on a shot map (`own_goals[]`): `abbr` is the scorer's team. */
export function ownGoalLabel(minute: number, name: string, abbr: string): string {
  return `Gol en propia puerta · ${minute}' · ${name} · ${abbr}`;
}

/**
 * Type of a defensive action, from `defence.actions[].type` (WEB_DATA §7).
 * The keys are the seven Opta event types the export selects.
 *
 * `challenge` is Opta's "beaten while trying to tackle" -- the defender's
 * side of a take-on. It reads as "Regate sufrido" rather than "Duelo", which
 * would now collide with `viz.legend.duelLost` and with the aerial chip.
 */
const defensiveTypeLabels: Record<string, string> = {
  tackle: "Entrada",
  /** The player page only: went in and missed (README-PLAYER §3b). */
  attempted_tackle: "Entrada fallida",
  interception: "Intercepción",
  ball_recovery: "Recuperación",
  challenge: "Regate sufrido",
  aerial: "Duelo aéreo",
  blocked_pass: "Pase bloqueado",
  block: "Bloqueo",
  clearance: "Despeje",
  foul: "Falta",
};

export function defensiveActionType(key: string): string {
  return label(defensiveTypeLabels, key);
}

/**
 * `sequences[].actions[].type` — `silver.events.event_type` as a snake_case
 * key (WEB_DATA §7.3). Only the types that occur inside a possession chain
 * need a word; anything else falls through `label` as `⟨key⟩`.
 */
const sequenceActionTypeLabels: Record<string, string> = {
  pass: "Pase",
  offside_pass: "Pase en fuera de juego",
  carry: "Conducción",
  take_on: "Regate",
  goal: "Gol",
  own_goal: "Gol en propia puerta",
  attempt_saved: "Tiro a puerta",
  miss: "Tiro fuera",
  post: "Tiro al palo",
  clearance: "Despeje",
  ball_recovery: "Recuperación",
  interception: "Intercepción",
  tackle: "Entrada",
  blocked_pass: "Pase bloqueado",
  claim: "Blocaje",
  keeper_pick_up: "Recogida del portero",
  punch: "Despeje de puños",
  smother: "Salida a los pies",
  keeper_sweeper: "Salida del portero",
  ball_touch: "Toque",
  dispossessed: "Pérdida",
  foul: "Falta",
  aerial: "Duelo aéreo",
  challenge: "Duelo",
  shield_ball_opp: "Protección del balón",
  good_skill: "Recurso técnico",
  corner_awarded: "Córner concedido",
};

/**
 * `actions[].rivals[].type`: what the opponent did without taking the ball.
 * A missed tackle does not imply a dribble (Opta logs that as a take-on), so
 * it never says he was beaten.
 */
const sequenceRivalLabels: Record<string, string> = {
  attempted_tackle: "Entrada fallida de",
  challenge: "Regate a",
  tackle: "Entrada de",
  aerial: "Duelo aéreo con",
  deflection: "Rebote en",
  touch: "Toque de",
};

export const sequenceRival = (key: string, surname: string) => `${label(sequenceRivalLabels, key)} ${surname}`;

export function sequenceActionType(key: string): string {
  return label(sequenceActionTypeLabels, key);
}

/**
 * `gold.sequences.primary_phase` — the eleven phases of the `phases-of-play`
 * vocabulary plus `chaotic`, which is the classifier saying "none matched"
 * (GOLD_LAYER §4.1.6). Keys are the column's own values, so the export ships
 * the key and the translation happens here, once.
 */
const sequencePhaseLabels: Record<string, string> = {
  buildup: "Salida de balón",
  fast_buildup: "Salida rápida",
  midblock: "Zona media",
  fast_midblock: "Zona media rápida",
  attacking: "Último tercio",
  fast_attacking: "Último tercio rápido",
  set_piece: "Balón parado",
  counter_attack: "Contraataque",
  high_transition: "Transición alta",
  direct_long: "Juego directo",
  direct_fk_pk: "Falta directa o penalti",
  chaotic: "Jugada caótica",
};

/** `gold.sequences.outcome` — the closed enum of GOLD_LAYER §4.1.3. */
const sequenceOutcomeLabels: Record<string, string> = {
  goal: "Gol",
  own_goal: "Gol en propia puerta",
  own_goal_for: "Gol en propia del rival",
  shot_saved: "Tiro parado",
  shot_blocked: "Tiro bloqueado",
  shot_off_target: "Tiro fuera",
  shot_woodwork: "Tiro al palo",
  corner_won: "Córner",
  foul_won: "Falta a favor",
  offside: "Fuera de juego",
  ball_out: "Balón fuera",
  keeper_collected: "Atrapa el portero",
  corner_conceded: "Córner en contra",
  foul_committed: "Falta cometida",
  period_end: "Fin del periodo",
  interrupted: "Interrupción",
  retained: "Recuperada al instante",
  turnover: "Pérdida",
};

export function sequencePhase(key: string): string {
  return label(sequencePhaseLabels, key);
}

/**
 * The TIPO DE JUGADA — `gold.plays.play_type`, shipped as `sequences[].kind`
 * (WEB_DATA §7.6). One label per play, from the decision tree of
 * md/GOLD_PLAYS.md §3: how the play started (restart, then regain), then what
 * it did (an early long ball, then reaching the final third with ≤ 5 or ≥ 6
 * passes). The site's other sequence vocabulary, the FASES DEL JUEGO, is
 * `sequencePhase` above: segments, several per chain. Since 6 Dec 2026; it
 * replaced the export's ladder over the phase flags (21 Sep 2026).
 */
const sequenceKindLabels: Record<string, string> = {
  penalty: "Penalti",
  direct_free_kick: "Falta directa",
  corner: "Córner",
  free_kick: "Falta al área",
  throw_in: "Saque de banda al área",
  counter_attack: "Contraataque",
  high_regain: "Robo alto",
  direct_long: "Juego directo",
  direct_attack: "Ataque directo",
  positional: "Ataque posicional",
  no_arrival: "Sin llegada",
};

/** Every tipo de jugada key, in the tree's order (GOLD_PLAYS.md §3). */
export const PLAY_TYPE_ORDER = Object.keys(sequenceKindLabels);

export function sequenceKind(key: string): string {
  return label(sequenceKindLabels, key);
}

export function sequenceOutcome(key: string): string {
  return label(sequenceOutcomeLabels, key);
}

/**
 * `sequences[].end_action` (WEB_DATA §7.3, 20 Sep 2026) — HOW a `turnover`
 * lost the ball, from the chain's last action. Lower-case phrases: they are
 * printed after the outcome, "Pérdida · pase largo fallado".
 */
const sequenceEndActionLabels: Record<string, string> = {
  pass: "pase fallado",
  pass_long: "pase largo fallado",
  pass_cross: "centro fallado",
  pass_through: "pase en profundidad fallado",
  pass_head: "pase de cabeza fallado",
  clearance: "despeje perdido",
  take_on: "regate fallado",
  dispossessed: "robo",
  touch: "mal control",
  carry: "conducción perdida",
  loose_regain: "recuperación sin control",
  other: "acción fallida",
};

export function sequenceEndAction(key: string): string {
  return label(sequenceEndActionLabels, key);
}

/** Outcome and, when the export has one, how: "Pérdida · pase largo fallado". */
export function sequenceEnding(outcome: string, endAction: string | null | undefined): string {
  const what = sequenceOutcome(outcome);
  return endAction ? `${what} · ${sequenceEndAction(endAction)}` : what;
}

/**
 * A zone of the 30-zone grid in words (pitch-guide §6), for hover cards:
 * "Medio rival · banda derecha". Strips run from the team's own goal line;
 * channels are named from the attacking team's point of view (low y = right).
 */
const ZONE_STRIPS = ["Fondo propio", "Tercio defensivo", "Medio propio", "Medio rival", "Último tercio", "Fondo rival"];
const ZONE_CHANNELS_ES = ["banda derecha", "carril interior derecho", "centro", "carril interior izquierdo", "banda izquierda"];
export function zoneName(zoneId: number): string {
  const strip = ZONE_STRIPS[Math.floor(zoneId / 10) - 1];
  const channel = ZONE_CHANNELS_ES[(zoneId % 10) - 1];
  return strip && channel ? `${strip} · ${channel}` : `Zona ${zoneId}`;
}

export const viz = {
  pitchTitle: "Campo de fútbol",


  /** The hover card of one zone of a heat map: "34 toques" / "12 % del total". */
  zoneHover: {
    touches: (n: number) => (n === 1 ? "1 toque" : `${n} toques`),
    receptions: (n: number) => (n === 1 ? "1 recepción" : `${n} recepciones`),
    defence: (n: number) => (n === 1 ? "1 acción defensiva" : `${n} acciones defensivas`),
    share: (pct: string) => `${pct} del total`,
  },

  /** Legends. Each is a list of [swatch meaning, text]. */
  legend: {
    /* The three shot fills. The team is named once, in the row's gutter, so
       these stay short — "Gol Espanyol · Tiro a puerta Espanyol · Tiro fuera
       Espanyol" repeats the only word both rows already differ by. */
    shotGoal: "Gol",
    /** Filled at half strength: reached the frame but was not a goal. */
    shotOn: "A puerta",
    /** Hollow: off target, or blocked before the line. */
    shotOff: "Fuera",
    progressivePass: "Pase progresivo",
    carry: "Conducción",
    clearance: "Despeje",
    low: "Bajo",
    high: "Alto",
    nodeSize: "Tamaño = toques · enlace = 4+ combinaciones",
  defenceFilter: "FILTRAR",
  defenceFilterAll: "Todas",
  /** Chip caption: the type name with how many of them the match holds. */
  defenceChip: (type: string, n: number) => `${type} (${n})`,
  defenceEmpty: "Ningún tipo seleccionado.",

    /* The v1 sequence legend, in its original four terms plus the three marks
       the detailed view also draws (espanyol-viz-design §7 and §8). */
    finisher: "Finalización",
    pass: "Pase",
    cross: "Centro",
    shot: "Tiro",
    /* The two marks of the 20 Sep 2026 review: where the chain began, where
       the ball was won. The instruction sits under the legend in italics. */
    sequenceStart: "Inicio de la jugada",
    sequenceRegain: "Balón recuperado",
    /* 28 Dec 2026, shown only on a chain that has one. */
    offside: "Fuera de juego",
    looseBall: "Balón suelto",
    unlogged: "Sin acción registrada",
  },


  /** The panel beside the sequence pitch: what `gold.sequences` says about it. */
  sequencePanel: {
    heading: "La jugada",
    phase: "Fase",
    outcome: "Desenlace",
    /** The clock. "Inicio" is how the chain began (`trigger`). */
    start: "Minuto",
    trigger: "Inicio",
    duration: "Duración",
    events: "Acciones",
    xt: "xT",
    danger: "Peligro máx.",
    marks: "Marcas",
  },

  /** The selectable list of sequences beside the pitch. */
  sequenceList: {
    heading: "Jugadas",
    hint: "Selecciona una jugada para verla en el campo.",
    /** Collapsed row summary: "8 acciones · 14,6 s". `n` and `s` are formatted. */
    summary: (actions: string, seconds: string) => `${actions} acciones · ${seconds} s`,
    count: (n: number) => (n === 1 ? "1 jugada" : `${n} jugadas`),
    empty: "No hay jugadas que mostrar.",
  },

  /** Momentum marker labels, built from `momentum.markers[].label_key`. */
  marker: {
    goal: (minute: number) => `GOL ${minute}'`,
    sub: (minute: number) => `CAMBIO ${minute}'`,
    card: (minute: number) => `TARJETA ${minute}'`,
    period: (minute: number) => `DESCANSO ${minute}'`,
  } as Record<string, (minute: number) => string>,

} as const;

/* --------------------------------------------------------------------------
 * The /demo page (Phase 4).
 *
 * A catalogue of the drawing primitives with invented data. Not linked from
 * the nav; it exists so the pieces can be checked in isolation before screens
 * 01 and 02 assemble them.
 * ------------------------------------------------------------------------ */

export const demo = {
  metaTitle: "Piezas gráficas",
  title: { plain: "Las piezas, ", accent: "por separado" },
  dek:
    "Cada bloque gráfico del sitio, dibujado con datos inventados. Sirve para " +
    "revisar geometría, colores y escalas sin depender del exportador.",
  warning:
    "Los números de esta página son ficticios y deterministas: no vienen de la " +
    "base de datos.",
  blocks: {
    pitchH: "Campo horizontal",
    pitchHDek: "El ataque va hacia la derecha. La banda derecha queda abajo.",
    pitchV: "Campo vertical",
    pitchVDek: "El ataque va hacia arriba. La banda derecha queda a la derecha.",
    shots: "Mapa de tiros",
    shotsDek: "Los dos equipos. El área del círculo es el xG.",
    xtSurface: "Superficie de xT",
    xtSurfaceDek: "Reagrupada en las 30 zonas de gold.pitch_zones.",
    zones: "Mapa de zonas",
    zonesDek: "Las 30 zonas de gold.pitch_zones. Ejemplo: un lateral derecho.",
    network: "Red de pases",
    networkDek: "Posición media, toques y combinaciones del equipo publicado.",
    flows: "Flujos de pase",
    flowsDek: "Pases en juego abierto entre las 30 zonas, sin jugadores. Salida por la derecha.",
    progression: "Progresión",
    progressionDek: "Pases progresivos (curvos los picados) y conducciones (punteadas); claro = fallado.",
    defence: "Acciones defensivas",
    goal: "Portería",
    goalDek: "Los tiros a puerta que recibe un portero, por tercios. En la ficha de un jugador, los que hace él.",
    defenceDek: "Todas las acciones del equipo, más la línea defensiva media.",
    sequenceDetail: "Jugadas del partido",
    sequenceDetailDek: "Elige una jugada en la lista: pase, centro, conducción, regate y tiro.",
    rolling: "Tendencia de la temporada",
    rollingDek: "xG a favor y en contra en media de 5 partidos, y el partido que se señala.",
    momentum: "Momentum",
    momentumDek: "xT neto por minuto, suavizado con una ventana de 5 minutos.",
  },
} as const;

/* --------------------------------------------------------------------------
 * Screen 01 — season overview (Phase 5a).
 *
 * The prototype's copy is English; this is its translation, block by block
 * (WEB_PLAN.md §9.4). The eyebrow keeps the design's "01 ·" numbering because
 * it is part of the visual system, not a label.
 * ------------------------------------------------------------------------ */

export const season = {
  title: { plain: "La temporada, ", accent: "medida" },
  /** The italic dek to the right of the H1. `matches` arrives formatted. */
  dek: (team: string, label: string, matches: string) =>
    `Todo lo que el ${team} ha hecho en ${label}, medido sobre ${matches} ` +
    `partidos de datos de eventos: dónde está, hacia dónde va y qué tipo de ` +
    `equipo es.`,
  dekEmpty: (team: string, label: string) =>
    `El ${team} aún no ha jugado en ${label}. Esta página se rellena con la ` +
    `primera jornada cargada.`,

  tableHeading: "Clasificación",
  tableCaption: (competition: string) => `${competition} · orden final por puntos`,
  tableCaptionRunning: (competition: string) =>
    `${competition} · clasificación con los datos cargados`,
  /** Column heads of the league table, in the design's order. */
  tableColumns: {
    position: "#",
    club: "Club",
    played: "PJ",
    won: "G",
    drawn: "E",
    lost: "P",
    goalsFor: "GF",
    goalsAgainst: "GC",
    goalDifference: "DG",
    xgDifference: "DxG",
    points: "Pts",
  },

  formEmpty: "Todavía no hay partidos jugados.",

  rollingHeading: "Tendencia",

  profileHeading: "Perfil del equipo",
  /** The two cards: what the team does best and worst (SeasonStandouts). */
  standouts: {
    heading: "Lo mejor y lo peor",
    caption: (of: number, venue: "all" | "home" | "away") =>
      `Las más alejadas de la media de La Liga ${
        venue === "all" ? "en toda la temporada" : venue === "home" ? "en casa" : "fuera de casa"
      }, entre ${of} métricas del Laboratorio. La primera, la más alejada.`,
    few: (min: number) =>
      `Con menos de ${min} partidos no se dice qué hace mejor y peor: sería sobre todo azar. Elige más partidos.`,
    best: {
      title: "Lo que mejor hace",
      count: (out: number, all: number) =>
        all === 0 ? "Nada está por encima de la media."
        : out === 0 ? `Nada destaca de verdad: ${all === 1 ? "es una métrica" : `son ${all} métricas`} dentro de la media, donde el orden es casi azar.`
        : out === all ? `${all === 1 ? "Destaca de verdad" : `Las ${all} destacan de verdad`}.`
        : `${out === 1 ? "Solo una destaca" : `${out} destacan`} de verdad. El resto está en la media, donde el orden es casi azar.`,
      noMore: (n: number, of: number) => `No hay más: solo ${n} de las ${of} métricas ${n === 1 ? "está" : "están"} por encima de la media.`,
    },
    worst: {
      title: "Lo que más le cuesta",
      count: (out: number, all: number) =>
        all === 0 ? "Nada está por debajo de la media."
        : out === 0 ? `Nada va mal de verdad: ${all === 1 ? "es una métrica" : `son ${all} métricas`} dentro de la media, donde el orden es casi azar.`
        : out === all ? `${all === 1 ? "Está" : `Las ${all} están`} claramente por debajo de la media.`
        : `${out === 1 ? "Solo una está" : `${out} están`} claramente por debajo. El resto está en la media, donde el orden es casi azar.`,
      noMore: (n: number, of: number) => `No hay más: solo ${n} de las ${of} métricas ${n === 1 ? "está" : "están"} por debajo de la media.`,
    },
  },
  profileCaption: (compared: boolean) =>
    `Valor por partido${compared ? " y lo lejos que está de la media de La Liga" : ""}. Pasa el cursor o toca el nombre de una métrica para ver qué cuenta.`,
  profileNeutral: "Rasgo de estilo: ni mejor ni peor.",
  lessIsBetter: "Menos es mejor.",
  percentileEmpty: "—",

  leadersHeading: "Jugadores destacados",
  leadersCaption: "Totales de la temporada, de mayor a menor",
  leadersCaptionFilter: "Solo lo hecho en los partidos elegidos, de mayor a menor",

  /* The match filter (SeasonBoard, SeasonFilter), 29 Dec 2026. */
  filter: {
    label: "Partidos que se analizan",
    all: "Toda la temporada",
    half: { "primera-vuelta": "Primera vuelta", "segunda-vuelta": "Segunda vuelta" } as Record<string, string>,
    /** "J5", "J3–9", or "7 jornadas" when they are not in a row. */
    one: (day: number) => `J${day}`,
    range: (from: number, to: number) => `J${from}–${to}`,
    count: (n: number) => `${n} jornadas`,
    days: "Elegir jornadas",
    from: "De la",
    to: "a la",
    pick: "O marca las que quieras",
    clear: "Desmarcar todas",
    venue: "Campo",
    venues: { all: "Casa y fuera", home: "Casa", away: "Fuera" },
    /** Beside a name: "Eder Sarabia, en casa". */
    at: { home: "en casa", away: "fuera de casa" },
    atAlone: { home: "En casa", away: "Fuera de casa" },
    hint: "Elige entrenador, jornadas o campo: cambian las cifras, la clasificación, la tendencia, el perfil y los jugadores.",
    record: (n: number, record: string) => `${n} ${n === 1 ? "partido" : "partidos"}: ${record}.`,
    /** What the table counts. `days`: some matchdays are chosen. */
    tableOf: (days: boolean, venue: "all" | "home" | "away") =>
      `La clasificación cuenta solo ${
        venue === "all"
          ? "esas jornadas"
          : `lo que cada equipo ha hecho ${venue === "home" ? "en casa" : "fuera"}${days ? " en esas jornadas" : ""}`
      }.`,
    /** What the labels compare the figures with. */
    reference: (venue: "all" | "home" | "away") =>
      `Las etiquetas comparan, por partido, con la media de La Liga ${
        venue === "all" ? "en toda la temporada" : `en todos los partidos ${venue === "home" ? "en casa" : "fuera"}`
      }.`,
    few: (min: number) => `Con menos de ${min} partidos las cifras van sin etiqueta: sería sobre todo azar.`,
    empty: (venue: "home" | "away") =>
      `El equipo no jugó ${venue === "home" ? "en casa" : "fuera"} en esas jornadas. Elige otras, o cambia el campo.`,
  },
  tableCaptionFilter: (competition: string, what: string[]) => [competition, ...what].join(" · "),
  tableDays: (from: number, to: number) => (from === to ? `solo la jornada ${from}` : `solo las jornadas ${from} a ${to}`),
  tableDaysPicked: (n: number) => `${n} jornadas elegidas`,
  tableVenue: { home: "solo partidos en casa", away: "solo partidos fuera" },

  matchesLinkN: (n: string) => `Ver los ${n} partidos`,

  /* ---- Pizarra (24 Oct 2026) ------------------------------------------ */
  /** The h1 before matchday 1, when there is no position to state. */
  titleEmpty: (team: string, label: string) => `El ${team} en ${label}.`,
  figuresHeading: "Las cifras de la temporada",
  /** Under a figure: "1,0 por partido". */
  rankOf: (rank: number, of: number) => `${rank}º de ${of}`,
  spotHeading: "Partido a partido",
  spotDek: "Cada resultado con su xG y, debajo, la tendencia.",
  formHeadingN: (n: number, all: boolean) =>
    n === 1 ? "El primer partido" : all ? `Los ${n} partidos` : `Los últimos ${n}`,
  /** The result badge, in the letters of the table's G / E / P columns. */
  resultLetter: { W: "G", D: "E", L: "P" },
  resultWord: { W: "victoria", D: "empate", L: "derrota" },
  formLegend: "Verde: victoria · ámbar: empate · rojo: derrota · barras: xG a favor (verde) y en contra (rojo)",
  /** Accessible name of one form cell (it is a link to the match). */
  formCellLabel: (
    matchday: number,
    opponent: string,
    home: boolean,
    result: string,
    gf: number,
    ga: number,
    xgd: string,
  ) =>
    `Jornada ${matchday}, ${home ? "en casa" : "fuera"} ante ${opponent}: ` +
    `${result} ${gf}–${ga}, xG neto ${xgd}. Abrir el partido.`,
  /* The trend chart (SeasonTrend). */
  trendFor: "xG a favor",
  trendAgainst: "xG en contra",
  trendBarsKey: "Diferencia en cada partido",
  trendLegend: (window: number | null, team: string) =>
    `Líneas: ${window === null ? "cada partido" : `media de ${window} partidos`}. Barra verde: el ${team} creó más; roja: concedió más.`,
  trendChartLabel: (n: number) =>
    `xG a favor y en contra a lo largo de ${n} partidos. Las flechas izquierda y derecha los recorren.`,
  trendMatchdayShort: "J",
  trendMatchday: (n: number) => `Jornada ${n}`,
  trendForAgainst: "xG a favor – en contra",
  trendRolling: (window: number) => `Media de ${window} partidos`,
  trendRollingNone: (window: number) => `empieza en el partido ${window}`,
  trendMean: "Media de estos partidos",
  zoneLegend: "Barra verde: Champions (1–4) y Europa League (5) · roja: descenso",
} as const;

/* --------------------------------------------------------------------------
 * The plain match list (`/{equipo}/partidos/{season}`).
 * Not a designed screen: it borrows the form-strip row style and exists so
 * that every match page is reachable (WEB_PLAN.md §4).
 * ------------------------------------------------------------------------ */

export const matchList = {
  /* Pizarra (24 Oct 2026): the page moved out of the handoff. The old
     eyebrow, title, dek and column labels went with it. */
  home: "Casa",
  away: "Fuera",
  homeShort: "L",
  awayShort: "V",
  empty: "No hay partidos cargados en esta temporada.",
  /** The h1, two facts: how many matches, then the record in team blue. */
  title: (n: number, label: string) => (n === 1 ? `El partido de ${label}` : `Los ${n} partidos de ${label}`),
  titleEmpty: (label: string) => `Los partidos de ${label}`,
  recordLine: (w: number, d: number, l: number) =>
    `${w} ${w === 1 ? "victoria" : "victorias"}, ${d} ${d === 1 ? "empate" : "empates"}, ` +
    `${l} ${l === 1 ? "derrota" : "derrotas"}`,
  lead: (gf: number, ga: number, xgf: string, xga: string) =>
    `Goles ${gf}–${ga}, xG ${xgf}–${xga}. Abre cualquiera para ver sus tiros, ` +
    `el momentum, la red de pases y cada posesión.`,
  leadEmpty: "La temporada aún no ha empezado.",
  /* The spot panel. */
  latestHeading: "El último partido",
  latestMeta: (matchday: number, date: string, home: boolean) =>
    `Jornada ${matchday} · ${date} · ${home ? "en casa" : "fuera"}`,
  latestPitchLabel: (team: number, rival: number, ownGoals: string[]) =>
    [`Mapa de tiros del último partido: ${team} del Espanyol y ${rival} del rival.`, ...ownGoals.map((g) => `${g}.`)].join(" "),
  xgPair: "xG a favor – en contra",
  /* The list. */
  listHeading: "Todos los partidos",
  listDek: "Del más reciente al primero · barras: xG a favor (verde) y en contra (rojo), en una misma escala",
  matchdayShort: (n: number) => `J${n}`,
  thumbLabel: (opponent: string) => `Tiros del Espanyol ante ${opponent}`,
  /** Accessible name of one row (it is a link to the match). */
  rowLabel: (
    matchday: number,
    date: string,
    opponent: string,
    home: boolean,
    result: string,
    gf: number,
    ga: number,
    xgf: string,
    xga: string,
  ) =>
    `Jornada ${matchday}, ${date}, ${home ? "en casa" : "fuera"} ante ${opponent}: ` +
    `${result} ${gf}–${ga}, xG ${xgf}–${xga}. Abrir el partido.`,
} as const;

/* --------------------------------------------------------------------------
 * Screen 02 — match analysis (Pizarra since 24 Oct 2026; the handoff's
 * `match` keys went with the handoff).
 * ------------------------------------------------------------------------ */
export const matchPage = {
  /** The h1's second line: the result, read against the xG (the pair is in the lead). */
  verdict: (result: "W" | "D" | "L", xgd: number) => {
    if (result === "W") return xgd >= 0 ? "Victoria, también en xG" : "Victoria pese a perder el xG";
    if (result === "L") return xgd > 0 ? "Derrota pese a ganar el xG" : "Derrota, también en xG";
    return xgd > 0 ? "Empate con más xG" : xgd < 0 ? "Empate con menos xG" : "Empate, también en xG";
  },
  lead: (competition: string, matchday: number, venue: string | null, date: string, ht: string | null, xg: string) =>
    [`${competition}, jornada ${matchday}`, venue, date, ht ? `descanso ${ht}` : null, `xG ${xg}`]
      .filter(Boolean)
      .join(" · ") + ".",
  readingHeading: "La lectura",
  momentumHeading: "Momentum",
  momentumCaption: (window: number, team: string, rival: string) =>
    `xT por minuto, media de ${window} minutos. Arriba, ${team}; abajo, ${rival}.`,
  totalsHeading: "Datos del partido",
  totalsCaption: (home: string, away: string) =>
    `${home} a la izquierda, ${away} a la derecha. Cada barra reparte la fila entre los dos.`,
  shotsHeading: "Mapa de tiros",
  shotsCaption: "Cada equipo ataca hacia un lado. Cuanto más grande el círculo, más xG.",
  progressionHeading: "Progresión",
  progressionCaption: (n: number) => `Las ${n} acciones de más VAEP que acercan el balón a portería al menos un 25 %, en juego abierto. Curva, pase picado; una flecha recta también puede ir por alto.`,
  defenceHeading: "Acciones defensivas",
  defenceCaption: (n: number) => `Las ${n} acciones defensivas del equipo. La línea discontinua es su altura media.`,
  networkHeading: "Red de pases",
  networkCaption: (min: number, team: string) =>
    `${team}, atacando hacia arriba. El once inicial en su posición media: más círculo, más toques; más línea, más pases entre los dos (desde ${min}, en juego abierto).`,
  /** The switch above the network: who passes to whom, or where the ball goes. */
  networkModes: { network: "Red de pases", flows: "Flujos" },
  networkModesLabel: "Ver la red de pases o los flujos entre zonas",
  flowsHeading: "Flujos de pase",
  flowsCaption: (min: number, team: string) =>
    `${team}, atacando hacia arriba. Pases completados de una zona a otra (desde ${min}): más gruesa la flecha, más pases. Fondo: desde dónde se pasa.`,
  flowsNote: (passes: number, sameZone: number) =>
    `${passes} pases en juego abierto; ${sameZone} no salen de su zona y no se dibujan.`,
  flowsEmpty: (min: number) => `Ningún par de zonas llega a ${min} pases en juego abierto: el equipo apenas combinó`,
  xtHeading: "Superficie de xT",
  xtCaption: (team: string) =>
    `${team}, atacando hacia arriba. Cuánto peligro crean sus pases y conducciones desde cada zona, en juego abierto: más oscuro, más xT.`,
  /** The Espanyol / rival switch over a one-team chart. */
  sideLabel: (chart: string) => `${chart}: elegir equipo`,
  playersHeading: "Destacados del partido",
  playersCaption: "Los dos equipos, seis jugadores por métrica",
  backToList: "Todos los partidos",
  pickerLabel: "Cambiar de partido",
} as const;

/** Screen 02's maps (`MatchMap`) and sequence block (`MatchSequences`). */
export const matchExplorer = {
  mapLabel: {
    shots: (n: number) => `Mapa de tiros, ${n} marcas. Las flechas recorren los tiros por minuto; Intro abre la jugada.`,
    progression: (n: number) =>
      `Pases y conducciones progresivas, ${n} flechas. Las flechas del teclado las recorren por minuto; Intro abre la jugada.`,
    defence: (n: number) =>
      `Acciones defensivas, ${n} marcas. Las flechas las recorren por minuto; Intro abre la jugada.`,
  },
  filterLabel: "Tipo de acción",
  filterAll: (n: number) => `Todas · ${n}`,
  filterType: (type: string, n: number) => `${type} · ${n}`,
  /* The readout under the map. */
  idle: "Pasa el cursor por una marca, o entra en el mapa con Tab y recórrelo con las flechas.",
  open: "Clic o Intro: ver la jugada",
  opened: "Es la jugada abierta en el detalle",
  noChain: "Sin jugada dibujable: del rival, o de menos de tres acciones",
  /** How the play of a recovery or a pass ended; `later`: on a rebound or a second ball. */
  playEnd: (end: "shot" | "goal", later: boolean) =>
    `${end === "goal" ? "acaba en gol" : "acaba en tiro"}${later ? ", en la segunda jugada" : ""}`,
  shotTitle: (name: string, abbr: string) => `${name} · ${abbr}`,
  shotLine: (minute: number, xg: string, outcome: string, body: string) => `${minute}' · ${xg} xG · ${outcome} · ${body}`,
  ownGoalLine: (abbr: string) => `Cuenta para ${abbr} · no es un tiro, sin xG`,
  progressionTitle: { pass: "Pase progresivo", chipped: "Pase progresivo picado", carry: "Conducción progresiva" },
  progressionLine: (minute: number | null, vaep: string | null, failed: boolean, end: string | null) =>
    [minute == null ? null : `${minute}'`, vaep ? `VAEP ${vaep}` : null, failed ? "fallado" : null, end].filter(Boolean).join(" · "),
  defenceLine: (minute: number, won: boolean, end: string | null) =>
    [`${minute}'`, won ? "balón ganado" : "duelo perdido", end].filter(Boolean).join(" · "),
  /** A mark's accessible name: its readout in one sentence. */
  markLabel: (title: string, line: string, linked: boolean) => `${title}. ${line}.${linked ? " Abre la jugada." : ""}`,
  legend: {
    goal: "Gol",
    onTarget: "A puerta",
    offTarget: "Fuera o bloqueado",
    size: "Tamaño = xG",
    chipped: "Pase picado (curva)",
    pass: "Resto de pases",
    carry: "Conducción",
    failed: "Fallado (más claro)",
    endShot: (n: number) => `Acaba en tiro · ${n}`,
    endGoal: (n: number) => `Acaba en gol · ${n}`,
    won: "Ganada",
    lost: "Perdida",
    line: (m: string) => `Línea defensiva media, ${m} m`,
  },
  /* The chain card. */
  chainEmpty: "No hay jugadas de tres o más acciones en este partido.",
  chainMeta: (clock: string, ending: string) => `${clock} · ${ending}`,
  /**
   * The segunda jugada tag on a chain that continues an earlier chain of its
   * play (a rebound, a second ball): GOLD_PLAYS.md §2.
   */
  secondPlay: "Segunda jugada",
  chainActions: (n: number) => `Acción por acción (${n})`,
  chainActionLine: (clock: string | null, what: string, who: string | null) =>
    [clock, who ? `${what} · ${who}` : what].filter(Boolean).join(" · "),
  chainPitch: "La jugada dibujada en el campo",
  /* The sequence block (the spot panel). */
  sequencesHeading: (metric: string) => `Jugadas por ${metric}`,
  sequencesDek: (n: number) =>
    `Las ${n} posesiones de tres o más acciones. Elige una en la lista, o abre la de cualquier marca de los mapas de arriba.`,
  /** How to read a danger figure, over La Liga's plays of the season. */
  dangerScale: (half: string, top10: string, top1: string) =>
    (`Parece baja porque casi ninguna jugada acaba en gol: la mitad de las de La Liga no pasa del ${half}, ` +
      `el 10 % con más peligro empieza en el ${top10} y el 1 %, en el ${top1}.`).replaceAll(" %", "\u00a0%"),
  listHeading: "Jugadas",
  sortLabel: "Ordenar por",
  rowValue: (metric: string, value: string) => `${value} ${metric}`,
} as const;

/**
 * The hover cards and readouts of screen 02's momentum and pass network
 * (1 Nov 2026), and the legend-as-filter hint shared by every map.
 */
export const matchHover = {
  goalTitle: (minute: number) => `Gol · ${minute}'`,
  ownGoalTitle: (minute: number) => `Gol en propia puerta · ${minute}'`,
  goalScorer: (name: string, abbr: string) => `${name} · ${abbr}`,
  goalScore: (score: string) => `Marcador: ${score}`,
  goalXg: (xg: string) => `xG del tiro: ${xg}`,
  subTitle: (minute: number, abbr: string) => `Cambio · ${minute}' · ${abbr}`,
  subLine: (on: string, off: string | null) => (off ? `Entra ${on} · sale ${off}` : `Entra ${on}`),
  halfTitle: "Descanso",
  momentumLabel: (n: number) =>
    `Momentum del partido. ${n} marcas de gol y cambio: entra con Tab y recórrelas con las flechas.`,
  markerButton: (title: string, lines: string[]) => [title, ...lines].join(". "),

  edgeTitle: (a: string, b: string) => `${a} ↔ ${b}`,
  edgePasses: (n: number) => `${n} ${n === 1 ? "pase" : "pases"} entre los dos`,
  edgeDirection: (from: string, to: string, n: number) => `${from} → ${to}: ${n}`,
  edgeKeyPasses: (from: string, to: string, n: number) =>
    `${n} ${n === 1 ? "pase clave" : "pases clave"} de ${from} a ${to}`,
  edgeAssists: (from: string, to: string, n: number) =>
    `${n} ${n === 1 ? "asistencia" : "asistencias"} de ${from} a ${to}`,
  nodeTouches: (n: number) => `${n} toques`,
  flowTitle: (from: string, to: string) => `${from} → ${to}`,
  flowPasses: (n: number) => `${n} ${n === 1 ? "pase completado" : "pases completados"} en juego abierto`,
  flowsLabel: (arrows: number) =>
    `${arrows} flujos de pase entre zonas. Entra con Tab y recórrelos con las flechas, del más usado al menos.`,
  networkLabel: (players: number, pairs: number) =>
    `Red de pases: ${players} jugadores y ${pairs} parejas. Entra con Tab y recórrela con las flechas.`,
  networkIdle: "Pasa el cursor por una línea o un jugador para ver sus pases.",

  /* The legend as a filter. */
  filterHint: "Clic para filtrar",
  filterClear: "Clic para ver todo",
  filterOn: (what: string) => `Filtrado: ${what}`,
} as const;

/** The hover card of one action on the sequence pitch (`SequenceDetail`, 2 Nov 2026). */
export const sequenceHover = {
  title: (what: string, clock: string | null) => (clock ? `${what} · ${clock}` : what),
  step: (i: number, n: number) => `Acción ${i} de ${n}`,
  success: "Completado",
  fail: "Fallado",
  forward: (m: string, ahead: boolean) => (ahead ? `${m} m hacia delante` : `${m} m hacia atrás`),
  xg: (xg: string) => `xG del tiro: ${xg}`,
  offside: (who: string) => `Fuera de juego de ${who}`,
  /** The stretch before the action that no event covers (lib/viz/chain.ts). */
  gap: (m: string, loose: boolean) => (loose ? `Antes, ${m} m de balón suelto` : `Antes, ${m} m sin acción registrada`),
  start: (how: string) => `Inicio: ${how}`,
  end: (how: string) => `Final: ${how}`,
  hint: "Entra con Tab y recorre las acciones con las flechas.",
} as const;

/** The match dropdown in the header of screen 02 (`MatchPicker`). */
export const matchPicker = {
  label: "Cambiar de partido",
  /** "J3 · 14 sept · L Valencia 2–1" — one line per match, newest first. */
  option: (
    matchday: number,
    date: string,
    venue: string,
    opponent: string,
    goalsFor: number,
    goalsAgainst: number,
  ) => `J${matchday} · ${date} · ${venue} ${opponent} ${goalsFor}–${goalsAgainst}`,
} as const;

/** The eighteen match totals, in the design order (WEB_DATA.md §7.2). */
export const matchTotalLabels: Record<string, string> = {
  possession_pct: "% Posesión",
  xg: "xG",
  shots: "Tiros",
  shots_on_target: "Tiros a puerta",
  big_chances: "Ocasiones claras",
  passes_completed: "Pases completados",
  pass_completion_pct: "% Acierto en pases",
  final_third_entries: "Entradas al último tercio",
  touches_in_box: "Toques en área rival",
  crosses_into_box: "Centros al área",
  xt_created: "xT generado",
  vaep_open_play: "VAEP en juego abierto",
  yellow_cards: "Tarjetas amarillas",
  red_cards: "Tarjetas rojas",
  fouls_committed: "Faltas cometidas",
  duels_won: "Duelos ganados",
  recoveries: "Recuperaciones",
  corners: "Córners",
  xg_open_play: "xG en juego abierto",
  xg_set_piece: "xG a balón parado",
};

/** What the totals of the site's own count, for the card their name opens. */
export const matchTotalDefs: Record<string, string> = {
  crosses_into_box:
    "Completados / intentados. Centros en juego abierto que llegan al área desde fuera.",
  vaep_open_play:
    "Lo que sus pases, centros, conducciones y regates acercan a marcar, menos lo que arriesgan, en goles. Sin tiros ni saques.",
  xg_open_play: "Tiros de jugadas en movimiento, contraataques incluidos. Sin penaltis.",
  xg_set_piece: "Tiros de jugadas de córner, falta o saque de banda. Sin penaltis.",
};

/** The four player boxes at the foot of screen 02. */
export const matchPlayerBoxLabels: Record<string, string> = {
  recoveries: "Recuperaciones",
  passes_completed: "Pases completados",
  passes_into_final_third: "Pases al último tercio",
  xg_xa: "xG + xA",
};

/**
 * `gold.sequences.start_trigger` — how a possession began. The keys are the
 * column values, so a trigger the classifier adds later shows up as a missing
 * label rather than in English.
 */
const sequenceTriggerLabels: Record<string, string> = {
  recovery: "Recuperación",
  tackle: "Entrada",
  interception: "Intercepción",
  clearance: "Despeje",
  block: "Bloqueo",
  aerial: "Duelo aéreo",
  pass: "Pase",
  carry: "Conducción",
  take_on: "Regate",
  goal_kick: "Saque de puerta",
  throw_in: "Saque de banda",
  corner: "Córner",
  free_kick: "Falta",
  kick_off: "Saque inicial",
  keeper: "Recogida del portero",
  keeper_pickup: "Atrapada del portero",
  rebound: "Rechace",
  drop_ball: "Balón a tierra",
  penalty: "Penalti",
  ball_touch: "Toque",
  challenge: "Duelo",
  dispossessed: "Pérdida",
  error: "Error",
  offside: "Fuera de juego",
  period_start: "Inicio del periodo",
  other: "Otra acción",
  unknown: "Sin determinar",
};

/**
 * Also the words for `sequences[].start_kind` (WEB_DATA §7.3, 20 Sep 2026):
 * the same trigger vocabulary, with a `pass` start refined by the export into
 * the restart it really is — `throw_in`, `free_kick`, `goal_kick`, `corner`,
 * `kick_off`. Those keys were here before anything produced them.
 */
export function sequenceTrigger(key: string): string {
  return label(sequenceTriggerLabels, key);
}

/* --------------------------------------------------------------------------
 * Screen 03 — player profile (Phase 5b, README-PLAYER.md).
 * ------------------------------------------------------------------------ */

/** Primary formation-slot position (`gold.formation_slot_positions`). */
export const positionLabels: Record<string, string> = {
  GK: "Portero",
  CB: "Central",
  RB: "Lateral derecho",
  LB: "Lateral izquierdo",
  DM: "Mediocentro defensivo",
  CM: "Centrocampista",
  AM: "Mediapunta",
  RW: "Extremo derecho",
  LW: "Extremo izquierdo",
  ST: "Delantero",
};

/** A position group, singular: how his minutes split (`positions`). */
export const positionGroupLabels: Record<string, string> = {
  GK: "Portero",
  CB: "Central",
  RB: "Lateral derecho",
  LB: "Lateral izquierdo",
  MID: "Centrocampista",
  W: "Extremo",
  ST: "Delantero",
};

/**
 * The percentile heading names the PEER group, plural: a pooled mediapunta
 * reads "vs centrocampistas", a pooled full back "vs laterales".
 */
export const peerGroupLabels: Record<string, string> = {
  GK: "Porteros",
  CB: "Centrales",
  RB: "Laterales derechos",
  LB: "Laterales izquierdos",
  FB: "Laterales",
  MID: "Centrocampistas",
  AM: "Mediapuntas",
  W: "Extremos",
  ST: "Delanteros",
};

const footLabels: Record<string, string> = {
  left: "Izquierdo",
  right: "Derecho",
  both: "Ambos",
};

export function footLabel(key: string): string {
  return label(footLabels, key);
}

/** The four headline KPIs of the profile card (`PLAYER_KPIS`). */
/** The headline KPIs: the percentile cards' metrics, with their short names. */
export const playerKpiLabels: Record<string, string> = {
  goals_non_penalty_per_90: "Goles sin penalti /90",
  npxg_per_90: "npxG /90",
  xa_per_90: "xA /90",
  key_passes_per_90: "Pases clave /90",
  vaep_no_shots_per_90: "VAEP sin tiros /90",
  progressive_passes_per_90: "Pases progresivos /90",
  padj_ball_recoveries_per_90: "Recuperaciones /90",
  pass_completion_rate: "Pases %",
  ground_duel_win_rate: "Duelos suelo %",
  aerial_win_rate: "Duelos aéreos %",
  goals_prevented_per_90: "Goles evitados /90",
  save_pct: "Paradas %",
  clean_sheet_rate: "Porterías a cero %",
  gk_pass_completion_rate: "Pases %",
};

/** The card titles of the percentile block, per role (`PLAYER_SPINE`). */
export const spineCardLabels: Record<string, string> = {
  goalkeeping: "Portería",
  area: "Área y salidas",
  distribution: "Distribución",
  value: "Valor",
  defending: "Defensa",
  duels: "Duelos",
  passing: "Pase",
  impact: "Impacto",
  progression: "Progresión",
  creation: "Creación",
  passing_progression: "Pase y progresión",
  pressing: "Presión",
  carrying: "Conducción y regate",
  finishing: "Finalización",
  link_play: "Juego asociativo",
  movement: "Desmarque y regate",
};

/**
 * Every metric on a percentile card, with README-PLAYER §4's wording. The
 * possession-adjusted volumes carry no "/90" because the caption above the
 * cards already says "Por 90".
 */
export const spineMetricLabels: Record<string, string> = {
  save_pct: "Paradas %",
  goals_prevented_per_90: "Goles evitados /90",
  saves_per_90: "Paradas /90",
  goals_conceded_per_90: "Goles encajados /90",
  clean_sheet_rate: "Porterías a cero %",
  xg_faced_per_90: "xG en contra /90",
  claims_per_90: "Blocajes /90",
  claim_rate: "Blocajes %",
  punches_per_90: "Despejes de puños /90",
  keeper_sweeper_actions_per_90: "Salidas fuera del área /90",
  sweeper_avg_x: "Altura media de salida (m)",
  padj_clearances_per_90: "Despejes",
  passes_per_90: "Pases /90",
  gk_pass_completion_rate: "Pases %",
  long_pass_completion_rate: "Pases largos (≥30 m) %",
  gk_long_ball_pct: "Pases en largo, cuota",
  progressive_passes_per_90: "Pases progresivos /90",
  passes_received_per_90: "Pases recibidos /90",
  vaep_per_90: "VAEP /90",
  vaep_defensive_per_90: "VAEP defensivo /90",
  vaep_offensive_per_90: "VAEP ofensivo /90",
  // Outfield players: without shots (GOLD_LAYER §4.6.11). A keeper takes none.
  vaep_no_shots_per_90: "VAEP sin tiros /90",
  vaep_defensive_no_shots_per_90: "VAEP defensivo, sin tiros /90",
  vaep_offensive_no_shots_per_90: "VAEP ofensivo, sin tiros /90",
  errors_per_90: "Errores /90",
  penalties_saved: "Penaltis parados",
  padj_interceptions_per_90: "Intercepciones",
  shots_blocked_per_90: "Tiros bloqueados /90",
  padj_blocked_passes_per_90: "Pases bloqueados",
  padj_ball_recoveries_per_90: "Recuperaciones",
  padj_tackles_per_90: "Duelos en el suelo ganados",
  ground_duel_win_rate: "Duelos en el suelo %",
  dribbled_past_per_90: "Regateado /90",
  aerials_won_per_90: "Duelos aéreos ganados /90",
  aerial_win_rate: "Duelos aéreos %",
  fouls_committed_per_90: "Faltas cometidas /90",
  pass_completion_rate: "Pases %",
  long_balls_per_90: "Balones largos /90",
  long_ball_accuracy: "Balones largos %",
  passes_into_final_third_per_90: "Pases al último tercio /90",
  progressive_carries_per_90: "Conducciones progresivas /90",
  headed_shots_per_90: "Remates de cabeza /90",
  aerials_won_att_third_per_90: "Aéreos ganados, último tercio /90",
  def_actions_final_third_per_90: "Acciones def. último tercio /90",
  progressive_carries_into_final_third_per_90: "Cond. prog. al último tercio /90",
  receptions_final_third_per_90: "Recepciones último tercio /90",
  take_on_success_rate: "Regates %",
  crosses_per_90: "Centros /90",
  cross_completion_rate: "Centros %",
  passes_into_penalty_area_per_90: "Pases al área /90",
  xa_per_90: "xA /90",
  shot_creating_actions_per_90: "Acciones de creación de tiro /90",
  key_passes_per_90: "Pases clave /90",
  through_balls_per_90: "Pases filtrados /90",
  npxg_per_90: "npxG /90",
  xt_per_90: "xT /90",
  take_ons_per_90: "Regates /90",
  dispossessed_per_90: "Pérdidas /90",
  goals_non_penalty_per_90: "Goles sin penalti /90",
  carries_into_penalty_area_per_90: "Conducciones al área /90",
  progressive_receptions_per_90: "Recepciones progresivas /90",
  shots_per_90: "Tiros /90",
  touches_in_box_per_90: "Toques en el área /90",
  npxg_per_shot: "xG por tiro (sin penaltis)",
  receptions_in_box_per_90: "Recepciones en el área /90",
  fouls_won_per_90: "Faltas recibidas /90",
  xg_overperformance_per_90: "Goles − xG (sin penaltis) /90",
};

/** What each of them counts, for the card its name opens (football-metrics §3). */
export const spineMetricDefs: Record<string, string> = {
  save_pct: "De los tiros a puerta que recibe, los que para.",
  goals_prevented_per_90: "Goles que evita según la calidad de los tiros que recibe. En negativo, encaja más de los esperados.",
  saves_per_90: "Tiros a puerta que para.",
  goals_conceded_per_90: "Goles que encaja con él en el campo.",
  clean_sheet_rate: "De los partidos que juega enteros, los que acaba sin encajar.",
  xg_faced_per_90: "Goles esperados de los tiros del rival con él en el campo.",
  claims_per_90: "Veces que sale a atrapar un balón colgado al área.",
  claim_rate: "De las veces que sale a atrapar un balón colgado, las que se queda con él.",
  punches_per_90: "Balones que despeja con los puños.",
  keeper_sweeper_actions_per_90: "Veces que deja la portería para llegar antes que un rival al balón.",
  sweeper_avg_x: "A cuántos metros de su portería hace esas salidas, de media.",
  padj_clearances_per_90: "Balones que aleja de la zona de peligro. Ajustado a la posesión, como si el rival tuviera el balón la mitad del tiempo.",
  passes_per_90: "Pases que intenta, lleguen o no.",
  gk_pass_completion_rate: "De sus pases, los que llegan a un compañero.",
  long_pass_completion_rate: "De sus pases de 30 metros o más, los que llegan a un compañero.",
  gk_long_ball_pct: "De todos sus pases, los que Opta marca como envío largo.",
  progressive_passes_per_90: "Pases, lleguen o no, que acercan el balón a la portería rival al menos un 25 %.",
  passes_received_per_90: "Pases de un compañero que recibe.",
  vaep_per_90: "Lo que sus acciones acercan al equipo a marcar, menos lo que lo acercan a encajar, en goles.",
  vaep_defensive_per_90: "La parte del VAEP que viene de alejar al rival del gol. En negativo, sus acciones arriesgan más de lo que protegen.",
  vaep_offensive_per_90: "La parte del VAEP que viene de acercar al equipo al gol.",
  vaep_no_shots_per_90: "Lo que sus acciones acercan al equipo a marcar, menos lo que lo acercan a encajar, en goles. Sin contar sus tiros.",
  vaep_defensive_no_shots_per_90: "La parte del VAEP que viene de alejar al rival del gol. En negativo, sus acciones arriesgan más de lo que protegen. Sin tiros.",
  vaep_offensive_no_shots_per_90: "La parte del VAEP que viene de acercar al equipo al gol. Sin contar sus tiros.",
  errors_per_90: "Fallos que Opta marca como error.",
  penalties_saved: "Penaltis que para, de los que le lanzan.",
  padj_interceptions_per_90: "Pases del rival que corta. Ajustado a la posesión, como si el rival tuviera el balón la mitad del tiempo.",
  shots_blocked_per_90: "Tiros del rival que bloquea antes de que lleguen a portería.",
  padj_blocked_passes_per_90: "Pases del rival que tapa de cerca. Ajustado a la posesión, como si el rival tuviera el balón la mitad del tiempo.",
  padj_ball_recoveries_per_90: "Balones sueltos que gana para su equipo. Ajustado a la posesión, como si el rival tuviera el balón la mitad del tiempo.",
  padj_tackles_per_90: "Entradas en las que toca el balón. Ajustado a la posesión, como si el rival tuviera el balón la mitad del tiempo.",
  ground_duel_win_rate: "De sus duelos defensivos en el suelo, aquellos en los que toca el balón. Pierde los que falla y los regates que le hacen.",
  dribbled_past_per_90: "Veces que un rival le supera con un regate.",
  aerials_won_per_90: "Duelos por alto que gana.",
  aerial_win_rate: "De los duelos por alto que disputa, los que gana.",
  fouls_committed_per_90: "Faltas que comete.",
  pass_completion_rate: "De sus pases, los que llegan a un compañero.",
  long_balls_per_90: "Envíos que Opta marca como largos, lleguen o no.",
  long_ball_accuracy: "De esos envíos largos, los que llegan a un compañero.",
  passes_into_final_third_per_90: "Pases que entran en el último tercio desde fuera, lleguen o no.",
  progressive_carries_per_90: "Conducciones que acercan el balón a la portería rival al menos un 25 %.",
  headed_shots_per_90: "Tiros con la cabeza.",
  aerials_won_att_third_per_90: "Duelos por alto que gana en el último tercio, el más cercano a la portería rival.",
  def_actions_final_third_per_90: "Entradas, intercepciones, despejes, pases bloqueados y recuperaciones en el último tercio.",
  progressive_carries_into_final_third_per_90: "Conducciones progresivas que entran en el último tercio desde fuera.",
  receptions_final_third_per_90: "Pases que recibe en el último tercio.",
  take_on_success_rate: "De los regates que intenta, los que le salen.",
  crosses_per_90: "Centros que pone, lleguen o no, con los de córner y falta.",
  cross_completion_rate: "De sus centros, los que llegan a un compañero.",
  passes_into_penalty_area_per_90: "Pases que entran en el área desde fuera, lleguen o no.",
  xa_per_90: "Goles esperados de los tiros que salen de sus pases.",
  shot_creating_actions_per_90: "Veces que una acción suya es una de las dos anteriores al tiro de un compañero.",
  key_passes_per_90: "Pases tras los que un compañero tira y no marca. Las asistencias van aparte.",
  through_balls_per_90: "Pases que Opta marca como filtrados, a la espalda de la defensa.",
  npxg_per_90: "Goles esperados por la calidad de sus tiros, sin penaltis.",
  xt_per_90: "Cuánto acercan el balón a zonas de gol sus pases y conducciones.",
  take_ons_per_90: "Regates que intenta, le salgan o no.",
  dispossessed_per_90: "Veces que un rival le quita el balón. No cuentan los pases fallados.",
  goals_non_penalty_per_90: "Goles que marca, sin penaltis.",
  carries_into_penalty_area_per_90: "Conducciones que entran en el área desde fuera.",
  progressive_receptions_per_90: "Pases progresivos que recibe.",
  shots_per_90: "Tiros que hace, vayan o no a puerta.",
  touches_in_box_per_90: "Acciones con balón dentro del área rival.",
  npxg_per_shot: "Calidad media de cada tiro: los goles esperados que vale, sin penaltis.",
  receptions_in_box_per_90: "Pases que recibe dentro del área rival.",
  fouls_won_per_90: "Faltas que le hacen.",
  xg_overperformance_per_90: "Goles que marca de más, o de menos, que los esperados por sus tiros. Sin penaltis.",
};

/** The modes of the event map (`?vista=`). */
export type PlayerMapMode =
  | "pases"
  | "progresivos"
  | "conducciones"
  | "toques"
  | "recepciones"
  | "tiros"
  | "defensivas"
  | "pases-clave"
  | "porteria";

/** In the order of play (the author, 1 Jan 2027): defend, have the ball, pass, shoot. */
export const PLAYER_MAP_MODES: PlayerMapMode[] = [
  "defensivas",
  "toques",
  "recepciones",
  "pases",
  "progresivos",
  "conducciones",
  "pases-clave",
  "tiros",
];

/** A goalkeeper takes no shots: the goal they defend comes first instead. */
export const KEEPER_MAP_MODES: PlayerMapMode[] = [
  "porteria",
  ...PLAYER_MAP_MODES.filter((m) => m !== "tiros"),
];

export const playerMapModes: Record<PlayerMapMode, { pill: string; title: string }> = {
  pases: { pill: "Pases", title: "Mapa de pases" },
  progresivos: { pill: "Progresivos", title: "Pases progresivos" },
  conducciones: { pill: "Conducciones", title: "Conducciones" },
  toques: { pill: "Toques", title: "Mapa de toques" },
  recepciones: { pill: "Recepciones", title: "Recepciones" },
  tiros: { pill: "Tiros", title: "Mapa de tiros" },
  defensivas: { pill: "A. Defensivas", title: "Acciones defensivas" },
  "pases-clave": { pill: "Pases clave", title: "Pases clave y asistencias" },
  porteria: { pill: "Portería", title: "Tiros a puerta recibidos" },
};

export const player = {
  /* Pizarra header (24 Oct 2026). */
  /** The h1's second line: "Lateral derecho, dorsal 2". */
  roleLine: (position: string | null, shirt: number | null) =>
    [position, shirt === null ? null : `dorsal ${shirt}`].filter(Boolean).join(", "),
  /** "24 años · 1,284 minutos en la temporada." */
  lead: (age: number | null, minutes: string) =>
    [age === null ? null : `${age} años`, `${minutes} minutos en la temporada`].filter(Boolean).join(" · ") + ".",
  /** Under the lead, with a second position: "Minutos por posición: central 54 %, lateral izquierdo 31 %". */
  positionSplit: (shares: [position: string, pct: number][]) =>
    `Minutos por posición: ${shares.map(([position, pct]) => `${position.toLowerCase()} ${pct} %`).join(", ")}.`,
  /** The status corner: "LaLiga 2025/2026 · datos hasta la jornada 38". */
  status: (season: string, matchday: number | null) =>
    matchday === null ? `LaLiga ${season}` : `LaLiga ${season} · datos hasta la jornada ${matchday}`,
  tabsLabel: "Jugadores de la plantilla",
  /** The player picker (replaces the pill strip, 16 Oct 2026). */
  pickerLabel: "Cambiar de jugador",

  /** The match filter: what the card, the map and the sequences cover. */
  filter: {
    label: "Partidos",
    season: "Temporada completa",
    last5: "Últimos 5",
    home: "Como local",
    away: "Como visitante",
    pick: "O elige partidos",
    /** Clears every box, so a few matches are picked from nothing. */
    clearAll: "Desmarcar todos",
    /** Under the cleared list: the page keeps its view until a box is ticked. */
    blankHint: "Marca uno o más: la página cambia con el primero",
    count: (n: number) => (n === 1 ? "1 partido" : `${n} partidos`),
    /** The button when exactly one match is selected: "J5 · L LEV 3–0". */
    one: (matchday: number, venue: string, abbr: string, gf: number, ga: number) =>
      `J${matchday} · ${venue} ${abbr} ${gf}–${ga}`,
    scope: "Ficha, mapa y jugadas · los niveles son siempre de toda la temporada",
  },

  bio: {
    age: "Edad",
    born: "Nacimiento",
    height: "Altura",
    foot: "Pie",
    nationality: "Nacionalidad",
    position: "Posición",
    matches: "Partidos",
    starts: "Titularidades",
    minutes: "Minutos",
    subbedOff: "Sustituido",
    cards: "Tarjetas",
    penalties: "Penaltis",
  },
  heightCm: (cm: string) => `${cm} cm`,
  /** "5 · 1": yellow, then red. */
  cards: (yellow: string, red: string) => `${yellow} · ${red}`,
  /** "3/4": scored of taken. */
  penalties: (scored: string, taken: string) => `${scored}/${taken}`,
  /** Under a KPI: what the figure is made of, by `kpi.sub`. */
  kpiSub: {
    total: (n: string) => `${n} en total`,
    share: (n: string, of: string) => `${n} de ${of}`,
    adjusted: "ajustadas por posesión",
  },
  kpiUnranked: "Sin comparar todavía",
  /** Under a filtered figure: the level is a season's. */
  kpiSeason: (value: string, level: string | null) =>
    `Temporada: ${value}` + (level === null ? "" : ` · ${level.toLowerCase()}`),
  /** The line under the four cards. */
  kpiPeers: (group: string) => `La etiqueta los compara con los ${group.toLowerCase()} de La Liga esta temporada.`,

  /**
   * The caption of the event-map card, a sentence like the match page's
   * captions. `shown`/`total` are formatted; `capped` when a cap cut the list.
   */
  /** Ends every caption of the pitch, which stands upright on a phone. */
  attacks: { horizontal: " · ataca hacia la derecha", vertical: " · ataca hacia arriba" },
  mapCaption: (
    mode: PlayerMapMode,
    shown: string,
    total: string,
    capped: boolean,
    display: "heat" | "events" = "heat",
  ) => {
    const how = display === "heat" ? "por zona" : "uno a uno";
    switch (mode) {
      case "pases":
        return (capped ? `Los ${shown} más recientes de ${total} pases` : `${total} pases`);
      case "progresivos":
        return (capped
          ? `Los ${shown} de más VAEP de ${total} pases progresivos en juego abierto`
          : `${total} pases progresivos en juego abierto`);
      case "conducciones":
        // Its own caption (`carries.caption`): it names the length.
        return `${total} conducciones`;
      case "porteria":
        return `${total} tiros a puerta recibidos`;
      case "toques":
        return `${total} toques con balón, ${how}`;
      case "recepciones":
        return `${total} pases recibidos, ${how}`;
      case "tiros":
        return `${total} tiros`;
      case "defensivas":
        return `${total} acciones defensivas` + (display === "heat" ? `, ${how}` : "");
      case "pases-clave":
        return `${total} pases clave y asistencias`;
    }
  },
  mapModesLabel: "Qué dibuja el mapa",
  /** The map's accessible name: what it draws and how to walk it. */
  mapLabel: (title: string, n: number) =>
    `${title}, ${n} marcas. Las flechas del teclado las recorren por orden; Intro abre la jugada.`,
  /** The readout line of a defensive action. */
  legendWon: "balón ganado",
  legendLost: "duelo perdido",
  mapEmpty: "Ninguna acción de este tipo en los partidos elegidos.",
  /** The heat / one-by-one switch of Toques, Recepciones and Defensivas. */
  mapDisplay: {
    label: "Ver",
    heat: "Mapa de calor",
    events: "Eventos",
    /** Pases / Progresivos: the season's pass groups, or every pass. */
    groups: "Grupos",
    allPasses: "Todos",
  },
  /** The carries map (30 Dec 2026): every one from 5 m, by minimum length. */
  carries: {
    label: "Longitud",
    option: (m: number) => `${m} m o más`,
    caption: (m: number, total: string, progressive: string) =>
      `${total} conducciones de ${m} m o más, ${progressive} progresivas`,
    rest: "Resto de conducciones",
    progressive: "Conducción progresiva",
  },
  /** The goal view: Tiros > Portería, and a goalkeeper's own mode. */
  goal: {
    label: "Ver",
    field: "Campo",
    goal: "Portería",
    kindLabel: "Tipo de tiro",
    kinds: { all: "Todos", foot: "Pie", head: "Cabeza", first: "Primer toque" },
    kindNote: "Primer toque: con el pie y sin control previo.",
    thirds: ["Izquierda", "Centro", "Derecha"],
    /** "3 de 8": goals (or saves) of the shots on target to that third. */
    of: (n: string, total: string) => `${n} de ${total}`,
    none: "Sin tiros",
    league: (share: string) => `LaLiga ${share}`,
    title: (keeper: boolean) => (keeper ? "Tiros a puerta recibidos" : "Dónde van sus tiros"),
    caption: (keeper: boolean) =>
      keeper
        ? "La portería vista desde el campo, como la ve quien tira. En cada tercio, paradas de los tiros a puerta recibidos."
        : "La portería vista desde el campo, como la ve quien tira. En cada tercio, goles de sus tiros a puerta.",
    /** The one figure with every shot behind it. `diff`: % over La Liga's rate in the same thirds. */
    summary: (keeper: boolean, n: number, shots: string, diff: number) => ({
      fact: `${n} ${keeper ? (n === 1 ? "parada" : "paradas") : n === 1 ? "gol" : "goles"} en ${shots} tiros a puerta.`,
      versus: diff === 0
        ? "Lo mismo que la media de La Liga con tiros a los mismos tercios."
        : `Un ${Math.abs(diff)}\u00a0% ${diff > 0 ? "más" : "menos"} que la media de La Liga con tiros a los mismos tercios.`,
    }),
    small: "Pocos tiros: un gol más o menos cambia mucho el porcentaje.",
    /** What is not in the thirds, joined with " · ". */
    aside: {
      penalties: (n: number) => (n === 1 ? "1 penalti, aparte" : `${n} penaltis, aparte`),
      blocked: (n: number) => (n === 1 ? "1 tiro bloqueado antes de llegar, sin dibujar" : `${n} tiros bloqueados antes de llegar, sin dibujar`),
      saves: (n: number) =>
        n === 1
          ? "1 parada más que Opta no cuenta como tiro a puerta"
          : `${n} paradas más que Opta no cuenta como tiro a puerta`,
      ownGoals: (n: number) => (n === 1 ? "1 gol en propia, aparte" : `${n} goles en propia, aparte`),
    },
    mapLabel: (title: string, n: number) =>
      `${title}, ${n} marcas. Las flechas del teclado las recorren por orden.`,
    legend: {
      goal: "Gol",
      saved: "Parado",
      woodwork: "Al palo",
      off: "Fuera (más lejos de lo dibujado)",
      save: "Parada",
      conceded: "Gol encajado",
    },
    hoverRule: "Pasa el cursor por un tiro, o entra con Tab y recórrelos con las flechas.",
    hoverRuleOpen: "Pasa el cursor por un tiro, o entra con Tab y recórrelos con las flechas; un clic o Intro abre su jugada.",
    empty: "Ningún tiro de este tipo en los partidos elegidos.",
    faced: (saved: boolean) => (saved ? "Parada" : "Gol encajado"),
  },
  /**
   * The pass groups display (12 Nov 2026, src/export/pass_groups.py): the
   * player's most repeated kinds of open-play pass, one arrow each.
   */
  groups: {
    caption: (progressive: boolean, groups: number, covered: string, eligible: string, share: string) =>
      `Sus ${groups} tipos de pase${progressive ? " progresivo" : ""} más repetidos: ${covered} de ${eligible} ` +
      `pases${progressive ? " progresivos" : ""} en juego abierto (${share})`,
    openCaption: (rank: number, n: string) => `Tipo ${rank + 1}: sus ${n} pases, uno a uno`,
    title: (rank: number, n: string) => `Tipo ${rank + 1} · ${n} pases`,
    line: (completed: string, progressive: string, metres: string) =>
      `${completed} completados · ${progressive} progresivos · ${metres} m de media`,
    open: "Clic o Intro: ver sus pases",
    idle: "Pasa el cursor por un tipo, o entra en el mapa con Tab y recórrelo con las flechas; un clic o Intro muestra sus pases.",
    back: "← Todos los tipos",
    width: "Grosor = pases del tipo · % = completados",
    rule: "Pases parecidos en origen y dirección, sin balón parado",
    backdrop: "El tipo, sobre sus pases",
  },
  /** The hover card of one mark on the event map. */
  hover: {
    /** "J5 · LEV (L) · 57'". */
    context: (matchday: number, abbr: string, home: boolean, minute: number | null) =>
      `J${matchday} · ${abbr} (${home ? "L" : "V"})` + (minute === null ? "" : ` · ${minute}'`),
    pass: "Pase",
    progressivePass: "Pase progresivo",
    keyPass: "Pase clave",
    assist: "Asistencia",
    carry: "Conducción",
    progressiveCarry: "Conducción progresiva",
    metres: (m: string) => `${m} m`,
    completed: "Completado",
    failed: "Fallado",
    carryLost: "Perdió el balón al final",
    xt: (value: string) => `xT ${value}`,
    vaep: (value: string) => `VAEP ${value}`,
    reception: "Recepción",
    progressiveReception: "Recepción progresiva",
    inBox: "En el área",
    /** Under a touch: the hover title is its type. */
    touch: "Toque con balón",
  },
  /** Legend items in the match page's style: the mark's name, nothing else. */
  legend: {
    restPasses: "Resto de pases",
    failed: "Fallado",
    progressiveRule: "Progresivo: acerca el balón ≥ 25 % a la portería",
    receptionZones: "Recepciones por zona",
    receptionDot: "Recepción progresiva",
    receptionRing: "En el área",
    /** Events display: every reception, the non-progressive ones quiet. */
    receptionAll: "Resto de recepciones",
    touchDot: "Toque",
    assist: "Asistencia",
    keyPass: "Pase clave",
    /** Under every map whose marks can open their chain. */
    hoverRule:
      "Pasa el cursor por una acción, o entra en el mapa con Tab y recórrelo con las flechas; un clic o Intro abre su jugada.",
  },

  percentileHeading: (group: string) => `Comparado con La Liga · ${group}`,
  /** What a label is, said with the block's own peers. */
  percentileCaption: (peerN: number | null, group: string, matches: number) =>
    `Cada etiqueta dice lo lejos que está su cifra de la media de los ${group.toLowerCase()} de La Liga` +
    `${peerN === null ? "" : `: ${peerN} jugadores`} con al menos unos ${matches} partidos completos esta temporada. No es un puesto: ` +
    `muchos están casi empatados. En la barra, la raya es la media y, cuanto más llena, mejor. Con pocos minutos, la etiqueta ` +
    `se acerca a la media. Cifras por 90 minutos; el nombre de cada métrica abre qué cuenta.`,
  /** Before the five labels. */
  levelScale: "De peor a mejor:",
  /** In a metric's definition: the figure it is read against, and the place. */
  versus: (mean: string, percentile: number) => `Media de su posición: ${mean}. Percentil ${percentile}.`,
  utilityChip: (pct: string, position: string) => `Polivalente · ${pct} % como ${position}`,
  percentileIneligible: (minutes: string, missing: string, matches: number) =>
    `Todavía pocos minutos: lleva ${minutes}' y le faltan ${missing}' para llegar a unos ${matches} partidos ` +
    `completos, el mínimo para compararlo con el resto de la liga.`,
  /** Ends the caption: the cards rank him in one role with all his minutes. */
  otherPositions: (minutes: string) => `Sus cifras incluyen ${minutes} minutos en otras posiciones.`,
  /** The second position, from its own minutes (`positions.as_second`). */
  asSecond: {
    heading: (position: string) => `Cuando juega de ${position.toLowerCase()}`,
    caption: (minutes: string, matches: number, group: string) =>
      `Solo sus ${minutes} minutos en esa posición (${matches} ${matches === 1 ? "partido" : "partidos"}), junto a la ` +
      `media de los ${group.toLowerCase()} de LaLiga. Por 90 minutos. Son pocos partidos para una etiqueta: dan una idea, no una nota.`,
    league: (value: string) => `Media: ${value}`,
  },
  /** How far a metric can be trusted (`lib/player/trust.ts`): label, reasons, and the box under the cards. */
  trust: {
    noisy: "Muy variable",
    noisyNote:
      "Muy variable: las diferencias entre jugadores dependen más de la suerte que de su habilidad. Mostramos la cifra, sin nivel.",
    looseNote:
      "Orientativo: esta métrica cambia bastante de unos partidos a otros.",
    clubNote: "Depende mucho del estilo del equipo.",
    early: (matchday: number) => `La liga va por la jornada ${matchday}: las comparaciones aún son provisionales.`,
    heading: "¿Qué significa «Muy variable»?",
    body:
      "Son métricas en las que las diferencias entre jugadores se deben más a la suerte que a su habilidad. Lo " +
      "comprobamos partiendo en dos, al azar, los partidos de cada jugador: en estas métricas, quien destaca en una " +
      "mitad muchas veces no destaca en la otra. La cifra es real, pero no dice quién es mejor. La idea viene de",
    source: "un estudio de Gradient Sports",
    sourceUrl: "https://www.gradientsports.com/blog/luck-team-or-player-when-to-trust-a-football-metric",
    own: "; el cálculo es propio, con La Liga 2025/26.",
  },
  /** In the definition of a metric whose reading is flipped. */
  lowerIsBetter: "Menos es mejor.",

  sequencesHeading: (surname: string) => `Jugadas con ${surname}`,
  aggregates: {
    sequences: "Jugadas",
    dangerous: "Entre las de más peligro",
    shots: "Acaban en tiro",
    /** Under a share: how many plays it is, and La Liga's share. */
    versus: (n: string, of: string, league: string) => [`${n} de ${of}`, `LaLiga ${league}`],
    note:
      "De más peligro: las que superan al 90 % de las jugadas de La Liga. Cuentan todas en las que toca el balón, " +
      "así que un delantero sale más alto que un central.",
    passes: "Pases por jugada (media)",
  },
  /** "Las 10 mejores de sus 1,107 jugadas de tres o más acciones, por xT. …" */
  sequencesCaption: (shown: number, total: string, metric: string) =>
    `Las ${shown} mejores de sus ${total} jugadas de tres o más acciones, ` +
    `por ${metric}. Elige una para leerla; en azul claro, él.`,
  /** A play's danger against every La Liga play of the season (`danger_pct`). */
  dangerVersus: (share: string) => `Más peligro que el ${share} de las jugadas de La Liga`.replace(" %", "\u00a0%"),
  sequencesEmpty: "No hay jugadas de tres o más acciones con él en estos partidos.",
  sequencesLoading: "Cargando las jugadas de estos partidos…",
  sequencesError: "No se pudieron cargar las jugadas de estos partidos.",
  /** The bar over the browser when a chain was opened from the event map. */
  pinned: {
    note: (context: string) => `Jugada abierta desde el mapa · ${context}`,
    back: "Volver a las 10 mejores",
  },
  /** "J9 · OVI (V)": which match a chain in the list is from. */
  sequenceContext: (matchday: number, abbr: string, home: boolean) =>
    `J${matchday} · ${abbr} (${home ? "L" : "V"})`,

  /** The placeholder page built before the export has written any squad.json. */
  pendingTitle: "Perfiles de jugador",
  pendingHeading: { plain: "Perfiles de jugador, ", accent: "en preparación" },
  pendingDek:
    "Los perfiles de jugador todavía no se han generado para esta temporada. " +
    "Aparecerán con la próxima actualización de datos.",

  demoWarning:
    "Jugador ficticio: todos los números de esta página salen de datos " +
    "inventados y deterministas, no de la base de datos.",
} as const;

/* --------------------------------------------------------------------------
 * The sequence lab (screen 04, md/SEQUENCE_LAB.md)
 * ------------------------------------------------------------------------ */

const BOARD_THIRDS = ["Tercio propio", "Tercio medio", "Último tercio"];
const BOARD_LANES = ["banda derecha", "centro", "banda izquierda"];

export const sequenceLab = {
  title: "Laboratorio de secuencias",
  back: "← Laboratorio",
  heading: { plain: "Dibuja una jugada, ", accent: "mira cuántas veces la hace" },
  dek:
    "Marca zonas en la pizarra, en orden, y di qué pasa en cada una. Debajo salen " +
    "las jugadas del Espanyol que siguen ese camino y cuánto lo hace cada equipo de La Liga.",
  loading: "Cargando las jugadas de la temporada…",
  error: "No se pudieron cargar las jugadas de esta temporada.",
  season: "Temporada",
  presetsLabel: "Ejemplos",
  presets: {
    keeper: "Portero en largo y descarga",
    wing: "Salida por banda y centro",
    regain: "Robo alto y tiro",
  },

  board: "Pizarra",
  boardPitch: "Pizarra: el Espanyol ataca hacia la derecha",
  boardHint: "Flechas para moverte, Intro para marcar la zona, Retroceso para quitar el último paso.",
  gridLabel: "División del campo",
  grids: { 3: "Tercios", 9: "9 zonas", 30: "30 zonas" } as Record<number, string>,
  thirdName: (col: number) => BOARD_THIRDS[col],
  /** A cell of the 3 or 9 grid; the 30 use `zoneName`. */
  cellName: (grid: number, col: number, row: number) =>
    grid === 3 ? BOARD_THIRDS[col] : `${BOARD_THIRDS[col]} · ${BOARD_LANES[row]}`,
  cellInSteps: (steps: number[]) => (steps.length ? `, en el paso ${steps.join(" y ")}` : ""),
  attack: "Ataque",
  empty: "Toca una zona para empezar.",
  full: (max: number) => `Máximo ${max} pasos. Elige uno para cambiar sus zonas.`,
  adding: "Toca otra zona para añadir un paso.",
  editing: (n: number) => `Editando el paso ${n}: toca zonas para añadirlas o quitarlas.`,
  steps: "Pasos",
  step: (n: number) => `Paso ${n}`,
  zones: (n: number) => `${n} zonas`,
  editStep: (n: number) => `Editar las zonas del paso ${n}`,
  doneStep: "Listo",
  editZones: "Zonas",
  removeStep: (n: number) => `Quitar el paso ${n}`,
  actionOf: (n: number) => `Acción del paso ${n}`,
  anyAction: "Cualquier acción",
  actions: {
    pass: "Pase",
    long: "Pase largo",
    cross: "Centro",
    through: "Pase en profundidad",
    switch: "Cambio de juego",
    pull_back: "Pase de la muerte",
    carry: "Conducción",
    take_on: "Regate",
    shot: "Tiro",
    regain: "Recuperación",
  } as Record<string, string>,
  keeper: "Portero",
  keeperOf: (n: number) => `El paso ${n} lo hace el portero`,
  options: {
    consecutive: ["Consecutivos", "Sin otro pase, regate o tiro entre un paso y el siguiente"],
    fromStart: ["Desde el inicio", "El primer paso es como empieza la jugada"],
    mirror: ["Cualquier banda", "Vale también la misma jugada por el otro lado"],
  } as Record<"consecutive" | "fromStart" | "mirror", [string, string]>,
  clearBoard: "Borrar la pizarra",

  filters: "Filtros",
  filterNames: {
    types: "Tipo de jugada",
    phases: "Fases del juego",
    endings: "Cómo acaba",
    contains: "Incluye",
    thirds: "Empieza en",
    venue: "Campo",
    state: "Marcador",
    players: "Jugadores",
    matches: "Partidos",
  },
  endings: { goal: "Gol", shot: "Tiro", corner_won: "Córner a favor", foul_won: "Falta a favor", loss: "Pérdida" } as Record<string, string>,
  contains: {
    cross: "Un centro",
    long: "Un pase largo",
    through: "Un pase en profundidad",
    switch: "Un cambio de juego",
    pull_back: "Un pase de la muerte",
    box: "Llega al área",
  } as Record<string, string>,
  venues: { home: "En casa", away: "Fuera" } as Record<string, string>,
  states: { winning: "Ganando", drawing: "Empatando", losing: "Perdiendo" } as Record<string, string>,
  matchOption: (matchday: number, opponent: string, home: boolean) => `J${matchday} · ${opponent} (${home ? "L" : "V"})`,
  removeFilter: (name: string) => `Quitar el filtro ${name}`,
  clearFilters: "Quitar filtros",

  results: "Lo que hace el Espanyol",
  found: (n: string) => (n === "1" ? "1 jugada encontrada" : `${n} jugadas encontradas`),
  figures: {
    plays: "Jugadas",
    perMatch: "Por partido",
    per90: "Por 90 min",
    shot: "Acaban con tiro",
    goals: "Goles",
    xg: "xG por jugada",
  },

  selector: "Las jugadas",
  selectorDek: (shown: string, total: string, metric: string) =>
    shown === total ? `Todas, ordenadas por ${metric}. Elige una para verla en el campo.` : `Las ${shown} con más ${metric} de ${total}. Elige una para verla en el campo.`,
  none: "Ninguna jugada del Espanyol sigue este camino. Quita un paso, añade zonas o usa una división más grande.",
  playLoading: "Cargando la jugada…",
  playError: "No se pudo cargar esta jugada.",

  league: "Comparado con La Liga",
  metricLabel: "Qué se compara",
  metrics: { frequency: "Frecuencia", shot: "% con tiro", xg: "xG por jugada" } as Record<string, string>,
  unit: {
    match: "veces por partido",
    state: (state: string) => `veces por cada 90 minutos ${state.toLowerCase()}`,
    shot: "de las jugadas encontradas acaban con tiro",
    xg: "xG por jugada encontrada",
  },
  rank: (rank: number, of: number) => `${rank}.º de ${of}`,
  mean: (value: string) => `Media de la liga: ${value}`,
  tooFew:
    "Pocas jugadas para comparar: con tan pocas, el orden de los equipos cambia de una mitad de la temporada a la otra.",
  mostlyLuck:
    "Sin puesto: con este número de jugadas, las diferencias entre equipos son sobre todo azar. La frecuencia sí es comparable.",
  ownOnly: "Los filtros de jugadores y partidos solo valen para el Espanyol; aquí no se aplican, tampoco a él.",
  noPlays: "sin jugadas",
} as const;
