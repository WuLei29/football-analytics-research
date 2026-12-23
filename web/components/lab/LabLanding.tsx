/**
 * LabLanding — the Laboratorio's front door: one card per tool.
 *
 * Renders: the title, a line on what the lab is, and a card per tool, each
 * with a small drawing of what it shows, what it answers, what you choose
 * and a way in: "Análisis de un equipo" (one sample against La Liga),
 * "Comparar dos muestras" (A against B), and "Laboratorio de secuencias",
 * which is not built and is shown inert with "Próximamente" so the landing
 * already has the shape it will grow into; under them, the VAEP strip.
 * Props: `model`, for the strip.
 * Data:  `model/vaep.json` (WEB_DATA §10b), real.
 *
 * Why a landing (author's review of 13 Nov 2026): the first demo put both
 * modes behind a "La Liga / Otra muestra" switch in one sample bar, and it
 * was not clear when you were analysing and when comparing. A chooser in the
 * manner of a data-lab home separates them and leaves room for the next
 * tools. Copy inline, like the rest of the lab demo (DATA_LAB §8).
 */

import Link from "next/link";
import type { ReactNode } from "react";

import { Pitch } from "@/components/viz/Pitch";
import type { VaepModel } from "@/lib/data/types";
import { dec, num } from "@/lib/format";
import { routes } from "@/lib/routes";
import { project, zoneRect } from "@/lib/viz/pitch"; // zone ids: strip·10 + channel (11..65)

interface Tool {
  key: string;
  title: string;
  question: string;
  text: string;
  choices: string[];
  href: string | null;
  cta: string;
  art: ReactNode;
}

function TeamArt() {
  const hot: [number, number][] = [[32, 0.55], [33, 0.8], [41, 0.45], [43, 0.7], [44, 0.9], [52, 0.5], [53, 0.65], [23, 0.35], [25, 0.4]];
  return (
    <div className="flex flex-col gap-3">
      <Pitch title="" lineColor="var(--color-ink)" lineOpacity={0.3}
        underlay={<g fill="var(--color-team)">{hot.map(([id, o]) => { const r = zoneRect("horizontal", id); return <rect key={id} x={r.x} y={r.y} width={r.width} height={r.height} fillOpacity={o * 0.7} />; })}</g>} />
      <div className="flex flex-col gap-1.5" aria-hidden="true">
        {[[82, "var(--color-good)"], [58, "var(--color-fair-fill)"], [31, "var(--color-bad)"]].map(([w, c]) => (
          <span key={String(w)} className="h-1.5 rounded-pill bg-chalk"><span className="block h-full rounded-pill" style={{ width: `${w}%`, background: String(c) }} /></span>
        ))}
      </div>
    </div>
  );
}

function CompareArt() {
  const rows: [number, number][] = [[68, 40], [30, 55], [74, 62], [45, 22]];
  return (
    <svg viewBox="0 0 100 64" className="w-full" aria-hidden="true">
      {rows.map(([a, b], i) => {
        const y = 10 + i * 15;
        return (
          <g key={i}>
            <line x1="6" y1={y} x2="94" y2={y} stroke="var(--color-chalk)" strokeWidth="2.4" strokeLinecap="round" />
            <line x1="50" y1={y - 3} x2="50" y2={y + 3} stroke="var(--color-slate)" strokeWidth="0.4" />
            <line x1={a} y1={y} x2={b} y2={y} stroke="var(--color-slate)" strokeOpacity="0.5" strokeWidth="0.8" />
            <circle cx={b} cy={y} r="3" fill="var(--color-slate)" />
            <circle cx={a} cy={y} r="3" fill="var(--color-team)" />
          </g>
        );
      })}
      <g fontSize="4.4" fontWeight="700" fill="#fff" textAnchor="middle">
        <text x={rows[0][0]} y="11.6">A</text>
        <text x={rows[0][1]} y="11.6">B</text>
      </g>
    </svg>
  );
}

function SequenceArt() {
  const chain: [number, number][] = [[18, 40], [30, 22], [47, 30], [60, 14], [78, 24], [93, 33]];
  const pts = chain.map(([x, y]) => project("horizontal", x, y));
  return (
    <Pitch title="" lineColor="var(--color-ink)" lineOpacity={0.3}>
      <polyline points={pts.map((p) => `${p.x},${p.y}`).join(" ")} fill="none" stroke="var(--color-slate)" strokeWidth="0.8" strokeDasharray="1.6 1.4" />
      {pts.map((p, i) => <circle key={i} cx={p.x} cy={p.y} r={i === pts.length - 1 ? 2.4 : 1.6} fill={i === pts.length - 1 ? "var(--color-slate)" : "#fff"} stroke="var(--color-slate)" strokeWidth="0.6" />)}
    </Pitch>
  );
}

const TOOLS: Tool[] = [
  {
    key: "team",
    title: "Análisis de un equipo",
    question: "¿Cómo juega y cómo le va, comparado con La Liga?",
    text: "Elige una o varias temporadas y qué partidos leer. Cada cifra se pone frente a los 20 clubes: puesto en la liga y escudos en los mapas.",
    choices: ["Temporadas (una o varias)", "Toda la muestra, una vuelta, los últimos partidos o un entrenador", "En casa o fuera", "Partido a partido"],
    href: routes.labDemoTeam(),
    cta: "Analizar el Espanyol",
    art: <TeamArt />,
  },
  {
    key: "compare",
    title: "Comparar dos muestras",
    question: "¿Qué ha cambiado de un tramo a otro?",
    text: "Dos muestras del mismo equipo frente a frente, con los mismos controles para cada una. Las diferencias más grandes salen primero.",
    choices: ["Primera y segunda vuelta", "Un entrenador y otro", "En casa y fuera", "Una temporada y otra"],
    href: routes.labDemoCompare(),
    cta: "Comparar",
    art: <CompareArt />,
  },
  {
    key: "sequences",
    title: "Laboratorio de secuencias",
    question: "¿Cómo son sus jugadas, de principio a fin?",
    text: "Las posesiones de la muestra, filtradas por cómo empiezan, por dónde pasan y cómo acaban, abiertas acción por acción.",
    choices: ["Tipo de jugada", "Zona de inicio y de final", "Jugadores que intervienen"],
    href: null,
    cta: "Próximamente",
    art: <SequenceArt />,
  },
];

/** The VAEP strip (22 Dec 2026): the model is the author's own work, and the
    lab is where it is used, so the front door says so. Real figures. */
function ModelStrip({ model }: { model: VaepModel }) {
  const facts: [string, string][] = [
    [num(model.training.matches), "partidos para entrenarlo y probarlo"],
    [num(model.coverage.valued_actions), "acciones valoradas en esta base de datos"],
    [dec(model.check.corr_points.vaep, 2), `de correlación con los puntos de La Liga ${model.check.season.replace("-", "/")}, sin contar ningún tiro`],
  ];
  return (
    <section aria-labelledby="modelo" className="grid gap-6 rounded-panel bg-spot p-5 sm:p-7 lg:grid-cols-[1fr_1.35fr] lg:items-center">
      <div className="flex flex-col items-start gap-3">
        <h2 id="modelo" className="text-[26px] leading-tight font-semibold tracking-[-0.02em] text-ink">
          Un modelo propio: <span className="text-team">VAEP</span>
        </h2>
        <p className="max-w-[48ch] text-[15px] text-spot-text">
          Pone precio a cada acción con balón, no solo a los tiros: cuánto acerca un gol a favor y cuánto aleja uno en contra.
        </p>
        <Link href={`${routes.methodology()}#vaep`} className="rounded-pill bg-team px-4 py-2 text-[14px] font-semibold text-white hover:bg-team-deep">
          Cómo funciona →
        </Link>
      </div>
      <dl className="grid gap-3 sm:grid-cols-3">
        {facts.map(([value, label]) => (
          <div key={label} className="flex flex-col-reverse justify-end gap-2 rounded-row bg-white p-4">
            <dt className="text-[13px] text-slate">{label}</dt>
            <dd className="text-[30px] leading-none font-light tracking-[-0.03em] text-ink">{value}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

export function LabLanding({ model }: { model: VaepModel }) {
  return (
    <div className="flex flex-col gap-8">
      <header className="flex flex-col gap-3">
        <h1 className="text-[44px] leading-[1.05] font-semibold tracking-tight text-ink sm:text-[60px]">Laboratorio</h1>
        <p className="max-w-[62ch] text-[18px] text-slate">
          Herramientas para leer al equipo por tramos: elige qué quieres saber y con qué partidos.
        </p>
        <p className="self-start rounded-row bg-panel px-4 py-2.5 text-[14px] font-medium text-bad">
          Demostración de maqueta: las cifras de dentro son inventadas, salvo las de VAEP, marcadas como «Datos reales».
        </p>
      </header>

      <ul className="grid gap-5 md:grid-cols-2 xl:grid-cols-3">
        {TOOLS.map((t) => {
          const body = (
            <>
              <div aria-hidden="true" className={`rounded-row p-4 ${t.href ? "bg-white" : "bg-white/60 opacity-70"}`}>{t.art}</div>
              <div className="flex flex-1 flex-col gap-2">
                <span className="flex items-center gap-2">
                  <h2 className="text-[22px] font-semibold text-ink">{t.title}</h2>
                  {!t.href && <span className="rounded-pill bg-panel-deep px-2.5 py-0.5 text-[12px] font-semibold text-slate">Próximamente</span>}
                </span>
                <p className="text-[15px] font-medium text-ink">{t.question}</p>
                <p className="text-[14px] text-slate">{t.text}</p>
                <ul className="mt-1 flex flex-wrap gap-1.5">
                  {t.choices.map((c) => <li key={c} className="rounded-pill bg-white px-2.5 py-1 text-[12px] text-slate">{c}</li>)}
                </ul>
              </div>
              <span className={`mt-2 self-start rounded-pill px-4 py-2 text-[14px] font-semibold ${t.href ? "bg-team text-white group-hover:bg-team-deep" : "bg-panel-deep text-slate"}`}>
                {t.cta}{t.href ? " →" : ""}
              </span>
            </>
          );
          return (
            <li key={t.key} className="flex">
              {t.href ? (
                <Link href={t.href} className="group flex w-full flex-col gap-4 rounded-panel bg-panel p-5 transition-shadow hover:shadow-[var(--shadow-raised)] focus-visible:ring-2 focus-visible:ring-team sm:p-6">
                  {body}
                </Link>
              ) : (
                <div className="flex w-full flex-col gap-4 rounded-panel bg-panel p-5 sm:p-6" aria-disabled="true">{body}</div>
              )}
            </li>
          );
        })}
      </ul>

      <ModelStrip model={model} />
    </div>
  );
}
