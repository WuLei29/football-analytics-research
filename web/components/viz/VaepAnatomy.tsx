"use client";

/**
 * VaepAnatomy — one real move, action by action, with the two probabilities
 * the VAEP model gives after each one.
 *
 * Renders: the pitch with the whole move (the chosen action in full ink, the
 * ones before it solid, the ones to come faint), a white readout with who did
 * what, P(score), P(concede), the action's VAEP and its xT, and a strip of
 * bars, one per action, whose height is P(score) after it. The bars are the
 * controls.
 * Props: `actions`, `copy` (the words), `start` (index open on load).
 * Data:  `model/vaep.json` -> `anatomy.actions` (WEB_DATA §10b).
 *
 * The pitch is one image: the bars carry the interaction, one tab stop, arrow
 * keys, Home and End, each with a full `aria-label`; the readout is
 * `aria-live`. P(score) is drawn on a square-root scale because the build-up
 * lives under 1% and the finish near 95%: on a linear one the first fourteen
 * bars are the same empty line. The strip says so.
 *
 * Colours: team for the club's chance, rival ink for the opponent's; the VAEP
 * figure is a verdict, green or red.
 */

import { useRef, useState, type KeyboardEvent } from "react";

import type { AnatomyAction } from "@/lib/data/types";
import { dec, pct, signed } from "@/lib/format";
import type { AnatomyCopy } from "@/content/methodology";
import { project } from "@/lib/viz/pitch";

import { Pitch } from "./Pitch";

const share = (p: number) => pct(100 * p, 1);

export function VaepAnatomy({ actions, copy, start }: { actions: AnatomyAction[]; copy: AnatomyCopy; start: number }) {
  const [at, setAt] = useState(start);
  const buttons = useRef<(HTMLButtonElement | null)[]>([]);
  const a = actions[at];
  const what = (x: AnatomyAction) => copy.actions[x.type] ?? copy.actions[x.kind] ?? copy.actions.other;
  const name = (x: AnatomyAction) => `${what(x)}${x.surname ? ` · ${x.surname}` : ""}`;

  function go(i: number) {
    const next = Math.max(0, Math.min(actions.length - 1, i));
    setAt(next);
    buttons.current[next]?.focus();
  }
  function onKey(e: KeyboardEvent) {
    const to = { ArrowRight: at + 1, ArrowLeft: at - 1, Home: 0, End: actions.length - 1 }[e.key];
    if (to === undefined) return;
    e.preventDefault();
    go(to);
  }

  return (
    <div className="grid gap-5 lg:grid-cols-[1.45fr_1fr]">
      <Pitch title={copy.pitchTitle(actions.length)} lineColor="var(--color-spot-line)">
        {actions.map((x, i) => {
          const from = project("horizontal", x.x, x.y);
          const end = x.end_x === null || x.end_y === null ? null : project("horizontal", x.end_x, x.end_y);
          const on = i === at;
          const opacity = on ? 1 : i < at ? 0.5 : 0.16;
          return (
            <g key={i} opacity={opacity} stroke="var(--color-team)" fill="none" strokeLinecap="round">
              {end && (
                <line x1={from.x} y1={from.y} x2={end.x} y2={end.y} strokeWidth={on ? 1 : 0.5}
                  strokeDasharray={x.kind === "carry" ? "1.2 1.2" : undefined}
                  markerEnd={x.kind === "carry" ? undefined : "url(#viz-arrow-team)"} />
              )}
              <circle cx={from.x} cy={from.y} r={on ? 1.5 : 0.8} fill={on ? "var(--color-team)" : "var(--viz-ground, white)"} strokeWidth="0.4" />
            </g>
          );
        })}
      </Pitch>

      <div className="flex flex-col gap-4 rounded-row bg-white p-5" aria-live="polite">
        <div>
          <p className="text-[13px] text-slate">{copy.step(at + 1, actions.length, a.minute, a.second)}</p>
          <p className="text-[22px] font-semibold tracking-[-0.02em] text-ink">{name(a)}</p>
        </div>
        <dl className="grid grid-cols-2 gap-x-4 gap-y-4">
          <Figure label={copy.score} value={share(a.p_score)} color="var(--color-team)" />
          <Figure label={copy.concede} value={share(a.p_concede)} color="var(--color-rival-ink)" />
          <Figure label="VAEP" value={signed(a.vaep, 3)} color={a.vaep >= 0 ? "var(--color-good)" : "var(--color-bad)"} />
          <Figure label="xT" value={a.xt === null ? copy.noXt : signed(a.xt, 3)} color="var(--color-ink)" small={a.xt === null} />
        </dl>
        <div className="mt-auto flex gap-2">
          <button type="button" onClick={() => setAt(at - 1)} disabled={at === 0}
            className="rounded-pill bg-panel-deep px-4 py-2 text-[14px] font-semibold text-ink hover:bg-chalk disabled:opacity-40">{copy.previous}</button>
          <button type="button" onClick={() => setAt(at + 1)} disabled={at === actions.length - 1}
            className="rounded-pill bg-team px-4 py-2 text-[14px] font-semibold text-white hover:bg-team-deep disabled:opacity-40">{copy.next}</button>
        </div>
      </div>

      <div className="lg:col-span-2">
        <p className="mb-2 text-[14px] font-medium text-ink">{copy.stripTitle}</p>
        <div role="group" aria-label={copy.stripTitle} onKeyDown={onKey} className="flex h-32 items-end gap-1 rounded-row bg-white px-3 pt-3">
          {actions.map((x, i) => (
            <button key={i} type="button" ref={(el) => { buttons.current[i] = el; }}
              tabIndex={i === at ? 0 : -1} aria-pressed={i === at} onClick={() => setAt(i)}
              aria-label={copy.barLabel(i + 1, name(x), share(x.p_score), signed(x.vaep, 3))}
              title={name(x)}
              className="group flex h-full min-w-0 flex-1 items-end">
              <span className={`block w-full rounded-t-[4px] ${i === at ? "bg-team" : "bg-spot-line group-hover:bg-team/70"}`}
                style={{ height: `${Math.max(3, 100 * Math.sqrt(x.p_score))}%` }} />
            </button>
          ))}
        </div>
        <p className="mt-1.5 text-[12px] text-spot-text">{copy.stripNote}</p>
      </div>
    </div>
  );
}

function Figure({ label, value, color, small = false }: { label: string; value: string; color: string; small?: boolean }) {
  return (
    <div className="flex flex-col-reverse justify-end gap-1">
      <dt className="text-[13px] text-slate">{label}</dt>
      <dd className={small ? "text-[15px] leading-[28px] font-medium" : "text-[28px] leading-none font-light tracking-[-0.03em]"} style={{ color }}>{value}</dd>
    </div>
  );
}
