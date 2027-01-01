/**
 * methodology.ts — the prose of /metodologia.
 *
 * Kept out of `lib/labels.ts` because it is text, not labels (as
 * `narratives.ts`). Every measured figure is passed in from
 * `model/vaep.json`; only facts that a data refresh cannot change are typed
 * here. Definitions follow the `football-metrics` skill, and the plays and
 * phases `md/GOLD_PLAYS.md` and `phases-of-play`.
 *
 * Credit rule: say what is the author's (the VAEP and xG models, the
 * possessions, phases and plays) and what is not (the VAEP method, the xT
 * grid, the event data).
 */

import { SCALING_ARTICLE } from "@/lib/links";

export interface AnatomyCopy {
  actions: Record<string, string>;
  score: string;
  concede: string;
  noXt: string;
  previous: string;
  next: string;
  stripTitle: string;
  stripNote: string;
  pitchTitle: (n: number) => string;
  step: (i: number, n: number, minute: number, second: number) => string;
  barLabel: (i: number, name: string, score: string, vaep: string) => string;
}

export const anatomyCopy: AnatomyCopy = {
  actions: {
    pass: "Pase",
    cross: "Centro",
    carry: "Conducción",
    take_on: "Regate",
    clearance: "Despeje",
    shot: "Tiro",
    goal: "Gol",
    keeper_pick_up: "Recogida del portero",
    other: "Acción",
  },
  score: "Marcar pronto",
  concede: "Encajar pronto",
  noXt: "no la mide",
  previous: "Anterior",
  next: "Siguiente",
  stripTitle: "Probabilidad de marcar después de cada acción",
  stripNote:
    "Una barra por acción: elige una, o recórrelas con las flechas. La altura usa una escala de raíz " +
    "cuadrada para que se vea el inicio de la jugada, que se mueve por debajo del 1 %.",
  pitchTitle: (n) => `La jugada completa, ${n} acciones, del portero al gol. El ataque va hacia la derecha.`,
  step: (i, n, minute, second) => `Acción ${i} de ${n} · ${minute}:${String(second).padStart(2, "0")}`,
  barLabel: (i, name, score, vaep) => `Acción ${i}, ${name}: probabilidad de marcar ${score}, VAEP ${vaep}`,
};

export const methodology = {
  title: "Metodología",
  description: "Cómo se calcula cada métrica del sitio, qué modelos hay detrás y qué no pueden ver los datos.",
  h1: ["De los datos al análisis,", "paso a paso"] as const,
  dek:
    "Qué mide cada métrica, cómo se calcula, qué es trabajo propio y qué viene de otros. " +
    "También dónde fallan los modelos.",
  indexLabel: "Contenido de la página",
  index: [
    ["mision", "La misión"],
    ["vaep", "VAEP"],
    ["xg", "xG"],
    ["xt", "xT"],
    ["posesiones", "Posesiones y jugadas"],
    ["comparar", "Comparaciones"],
    ["datos", "Los datos"],
    ["limites", "Límites"],
  ] as const,

  /** The author's own text (29 Dec 2026; the data engineering, 1 Jan 2027). The landing carries it in short. */
  mission: {
    heading: "Para qué existe esta página",
    lead:
      "En esta página, hecha por un perico para todos los pericos, intentamos entender cómo juega el RCD Espanyol " +
      "a partir de los datos y del visionado de los partidos: qué hace bien, qué hace mal y el porqué de sus resultados.",
    body: [
      "La misión es abrir la plataforma a todos los aficionados del Espanyol, una de las aficiones más exigentes con " +
        "su equipo, para que puedan dar un paso más en su seguimiento, tanto antes como después de cada partido. " +
        "Queremos ayudarles a entender mejor el juego y a sacar conclusiones más allá de los 90 minutos y del " +
        "resultado, que siendo aficionado, y más de este equipo, muchas veces cuesta disfrutar de manera racional.",
      "Para ello enfocamos el análisis en los datos de eventos agregados de la temporada, el detalle de partidos y " +
        "jugadores, y un laboratorio, el punto de valor de la plataforma, donde el aficionado explora él mismo los " +
        "datos. Es un ente vivo que irá creciendo, pero ya permite analizar a fondo cualquier período de partidos " +
        "del Espanyol, comparar períodos entre sí (por ejemplo, Manolo y Sarabia, o la primera vuelta y la segunda " +
        "de 2025/2026) y buscar secuencias para entender cómo crea peligro el equipo.",
      "Detrás hay dos oficios que aquí van juntos: saber de fútbol, para hacer la pregunta adecuada, y la " +
        "ingeniería de datos, para poder contestarla.",
      "Hoy, con IA, hacer una web es fácil. Lo difícil es lo que hay debajo: ordenar las acciones de cada partido, " +
        "comprobarlas y convertirlas en métricas de las que fiarse. Esa es la base de este proyecto. Cubre La Liga " +
        "2025/2026 entera y la 2026/2027 a medida que avanza, con modelos propios de xG y VAEP.",
      "Por ahora las métricas son generales. A la par que descubrimos con datos el Espanyol de Sarabia, iremos " +
        "creando las nuestras y definiendo la idiosincrasia de este equipo.",
    ],
    labLink: "Abrir el laboratorio",
  },

  vaep: {
    heading: "VAEP: cuánto vale cada acción",
    lead:
      "Un gol lo marca uno, pero la jugada la hacen varios. El VAEP reparte ese mérito: pone precio a cada " +
      "acción con balón, sea un pase, una conducción, una entrada o un despeje.",
    how: (state: number, horizon: number) => [
      `El modelo mira las últimas ${state} acciones y responde a dos preguntas: qué probabilidad tiene el equipo ` +
        `de marcar en las próximas ${horizon}, y qué probabilidad tiene de encajar.`,
      "Lo que cambian esas dos respuestas con cada acción es su valor. Suma quien acerca un gol a favor o aleja uno en contra; resta quien hace lo contrario.",
    ],
    formula: "VAEP = lo que sube la opción de marcar + lo que baja la de encajar",
    anatomyHeading: "Una jugada, por dentro",
    anatomyDek: (opponent: string, matchday: number, season: string, n: number) =>
      `Espanyol–${opponent}, jornada ${matchday} de ${season}: ${n} acciones, del portero al gol. ` +
      "Recórrela y mira cuándo cambia de verdad.",
    ownHeading: "Qué tiene de propio",
    own:
      "El método lo propusieron Tom Decroos y sus colegas de KU Leuven en 2019. El modelo de este sitio está " +
      "entrenado, calibrado y probado desde cero para este proyecto.",
    ownFacts: {
      matches: "partidos para entrenarlo y probarlo",
      actions: "millones de acciones",
      features: "variables para describir cada momento",
      calibration: "partidos de La Liga para ajustarlo a estos datos",
    },
    storyHeading: "El primer modelo parecía bueno y no lo era",
    story: (before: string, after: string, held: number) => [
      "La primera versión del sitio usaba un modelo público ya entrenado. Sus notas generales eran buenas. " +
        "Al quitar los goles de la prueba, acertaba casi como una moneda al aire: solo había aprendido a reconocer un gol cuando ya había pasado.",
      `Hubo que rehacerlo. En esa misma prueba el modelo actual pasa de ${before} a ${after}, donde 0,50 es azar y 1 es perfecto. ` +
        `Repite el ${after} en ${held} partidos reservados que no se usaron ni para entrenarlo ni para ajustarlo.`,
    ],
    storyBefore: "Modelo anterior",
    storyAfter: "Modelo propio",
    storyMetric: "Acierto al anticipar un gol, sin contar los goles (AUC)",
    storyChance: "azar",
    testsHeading: "Cómo sé que funciona",
    tests: {
      failed: "de los pases que acaban en robo restan a quien los falla",
      interception: "de esas recuperaciones suman a quien roba",
      calibration: (concede: string) =>
        `es lo que prevé por cada vez que el gol llega de verdad, en los partidos reservados; 1 sería clavarlo (${concede} al encajar)`,
    },
    checkHeading: "Sin sumar un solo tiro, ordena La Liga",
    check: (vaep: string, xg: string, xt: string, season: string) =>
      `Sumé el VAEP de los 20 clubes en ${season}, a favor menos en contra, quitando todos los tiros y las acciones del portero. ` +
      `Su correlación con los puntos es ${vaep}. La de la diferencia de xG es ${xg}; la del xT, ${xt}.`,
    checkCaveat:
      "Explica lo que ha pasado, no adivina lo que viene: para anticipar los puntos de la segunda vuelta, en esa temporada no mejoró al xG.",
    checkTitle: "VAEP sin tiros y puntos, los 20 clubes",
    checkX: "VAEP neto sin tiros",
    checkY: "Puntos",
    checkPoint: (name: string, net: string, points: number) => `${name}: VAEP ${net}, ${points} puntos`,
    limitsHeading: "Lo que no hace bien",
    limits: [
      "Solo ve el balón. Un desmarque que abre el hueco o un defensa bien colocado no suman nada.",
      "Las faltas confunden: Opta las apunta a los dos equipos y el modelo resta también a quien la recibe. Por eso no salen en los bloques de valor del laboratorio.",
      "Un gol vale mucho. En muestras cortas, quien marca sube aunque haya hecho poco más.",
      "Los porteros suman por acciones que un jugador de campo no tiene. No se comparan con el resto.",
    ],
    labLink: "Verlo en el laboratorio",
  },

  xg: {
    heading: "xG: cuánto vale cada tiro",
    body: [
      "La probabilidad de que un tiro acabe en gol, según desde dónde y cómo se hace: distancia, ángulo, parte del cuerpo, tipo de jugada. Un tiro de 0,20 acaba en gol una de cada cinco veces.",
      "El modelo es propio, entrenado con unos 82.000 tiros de los datos abiertos de StatsBomb. Las faltas directas tienen su propio modelo. Los penaltis valen siempre 0,79.",
      "No ve dónde están el portero ni los defensas, así que en un tiro concreto puede equivocarse bastante. Funciona mejor sumando muchos.",
    ],
  },
  xt: {
    heading: "xT: cuánto acerca un pase",
    body: [
      "El campo se divide en 96 zonas y cada una vale según lo fácil que es acabar marcando desde ella. Un pase o una conducción vale la diferencia entre la zona de llegada y la de salida. Si falla, cuenta cero.",
      "Los valores de la rejilla son los que publicó Karun Singh, autor de la idea. Aquí se aplican a cada acción; no es un modelo propio.",
      "Es fácil de explicar, pero no sabe nada del contexto ni valora tiros, regates o defensa. Para eso está el VAEP.",
    ],
  },
  sequences: {
    heading: "Posesiones, fases y tipos de jugada",
    body: [
      "Opta entrega acciones sueltas. Un clasificador propio las une en posesiones: empiezan cuando el equipo controla el balón y acaban cuando lo pierde o se para el juego.",
    ],
    phasesHeading: "Fases del juego",
    phases:
      "Dicen por dónde pasa cada tramo de la posesión: tercio propio, medio o último, con calma (tres o más pases o conducciones en la zona) o rápido. Una posesión puede tener varias.",
    playsHeading: "Tipo de jugada",
    plays:
      "Una sola etiqueta para la jugada entera, según cómo empieza y qué hace:",
    playsNote:
      "Si el rival toca el balón sin llegar a quedárselo, la jugada continúa. Lo que viene después es la segunda jugada.",
  },
  compare: {
    heading: "Cómo se compara",
    whyHeading: "Por qué etiquetas, y no puestos ni percentiles",
    /** Points between places of a finished season: `check.clubs` of `model/vaep.json`. */
    why: (season: string, middle: number, top: number) => [
      `Un puesto solo dice el orden. En ${season}, del 10.º al 18.º había ${middle} puntos; del 1.º al 3.º, ${top}. ` +
        "Con los percentiles pasa lo mismo. Por eso cada etiqueta dice lo lejos que está una cifra de la media. " +
        "La cifra está siempre a la vista.",
      "Marc Lamberts explica las distintas escalas y sus límites. Los nombres y los cortes son nuestros.",
    ],
    /** The two scales; the labels themselves come from `lib/lab/zones.ts` and `lib/player/level.ts`. */
    scales: { clubs: "Clubes", players: "Jugadores" },
    body: [
      "Cada jugador se compara con los de su misma posición en La Liga, por la distancia de cada cifra a la media de todos ellos: portero, central, lateral derecho e izquierdo, mediocentro, mediapunta, extremo y delantero. Hace falta haber jugado al menos el 25 % de los minutos de su equipo.",
      "Las cifras «por 90» son por cada 90 minutos jugados. La posesión se mide con el reloj: el tiempo que cada equipo tiene el balón, no los pases que da.",
    ],
    trustHeading: "«Muy variable»: cuándo fiarse de una cifra",
    // The take-ons example is printed by `python -m src.export.player_reliability` (2025/26).
    trust: [
      "No todas las métricas dicen lo mismo de un jugador. Cuántos regates intenta es un rasgo suyo; cuántos le salen depende mucho de la suerte. Un extremo intenta unos 63 por temporada, y harían falta unos 140 para que la habilidad pesara lo mismo que la suerte.",
      "Para distinguirlas, partimos en dos mitades al azar los partidos de cada jugador, 1.000 veces, y miramos si las dos cuentan lo mismo. Si apenas coinciden, la métrica aparece como «Muy variable», sin nivel. Si coinciden a medias, la cifra se acerca más a la media antes de darle un nivel. Con los clubes hacemos lo mismo.",
      "La idea de separar la suerte de la habilidad es de Gradient Sports. El nombre, la prueba de las dos mitades y los resultados son propios. También acercamos a la media las muestras cortas, con un cálculo nuestro.",
    ],
  },
  data: {
    heading: "De dónde salen los datos",
    body: (matches: string, events: string) => [
      `Los eventos son de Opta: ${events} acciones de ${matches} partidos de La Liga, cada una con su jugador, minuto y posición.`,
      "Una base de datos los guarda en tres capas: tal como llegan, ordenados en tablas y resumidos en las cifras que ves aquí. Todo se puede volver a calcular desde el origen.",
      "Es una arquitectura medallion (bronce, plata y oro) sobre una base de datos relacional, pensada para escalar: " +
        "una temporada o una competición nueva no cambian el esquema. Sobre ella se apoyan los modelos, las " +
        "secuencias de posesión, las fases de juego y estas visualizaciones.",
    ],
    trainingCredit: "El VAEP se entrenó con un conjunto público de acciones que reúne partidos de cinco proveedores, sobre todo StatsBomb y Wyscout.",
    sourcesHeading: "Fuentes y lecturas",
    sources: [
      ["Decroos y otros (2019), «Actions Speak Louder than Goals»", "https://arxiv.org/abs/1802.07127"],
      ["Karun Singh, «Introducing Expected Threat (xT)»", "https://karun.in/blog/expected-threat.html"],
      ["Gradient Sports (2026), «Luck, Team or Player?»", "https://www.gradientsports.com/blog/luck-team-or-player-when-to-trust-a-football-metric"],
      ["Marc Lamberts (2026), «Scaling methods in football data»", SCALING_ARTICLE],
      ["StatsBomb Open Data", "https://github.com/statsbomb/open-data"],
      ["Acciones SPADL para entrenar el VAEP, en Hugging Face", "https://huggingface.co/datasets/luxury-lakehouse/spadl-vaep-action-values"],
    ] as const,
  },
  limits: {
    heading: "Lo que los datos no ven",
    items: [
      ["Los jugadores sin balón.", "Solo se registra lo que pasa donde está el balón. No hay posiciones de los otros 21."],
      ["La presión.", "Opta no la apunta. El PPDA y la altura de las acciones defensivas la aproximan."],
      ["Quién recibe.", "El receptor de un pase se deduce de la acción siguiente. Casi siempre acierta, no siempre."],
      ["Las conducciones.", "Tampoco vienen en los datos: se reconstruyen entre una acción y la siguiente del mismo equipo."],
    ] as const,
  },
};
