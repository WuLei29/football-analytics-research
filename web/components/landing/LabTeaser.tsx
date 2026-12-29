"use client";

/**
 * LabTeaser — the landing's signature: the Laboratorio, already working.
 *
 * Renders: on a white card inside the spot panel, a pill switch between the
 * lab's ready-made comparisons (one coach against another, first half of the
 * season against the second, home against away); the two samples with their
 * match counts; one row per metric with both values, their places on a track
 * and the difference; the key; and the way into that same comparison.
 * Props: `team` (slug), `comparisons` (`labTeaser`, lib/lab/teaser.ts, computed at build
 *        time) and `initial`, the one open at first.
 * Data:  teams/{team}/lab.json (WEB_DATA §10c), already summed.
 *
 * It took the spot from the latest match on 29 Dec 2026: the lab is what the
 * site offers that no other does. The marks are the lab's own: A in team
 * blue, B in `sample-b` mauve, the difference green or red when A is better or
 * worse and slate on a style trait. The pale band is the range of the clubs
 * of La Liga over whole seasons and the tick its mean.
 */

import Link from "next/link";
import { useState } from "react";

import { Arrow } from "@/components/shell/Arrow";
import { landing } from "@/lib/labels";
import type { TeaserComparison, TeaserRow, TeaserSample } from "@/lib/lab/teaser";
import { routes } from "@/lib/routes";

const A = "var(--color-team)";
const B = "var(--color-sample-b)";

export function LabTeaser({ team, comparisons, initial }: { team: string; comparisons: TeaserComparison[]; initial: string }) {
  const [key, setKey] = useState(initial);
  const open = comparisons.find((c) => c.key === key) ?? comparisons[0];
  if (!open) return null;

  return (
    <div className="flex flex-col gap-5 rounded-row bg-white p-4 sm:p-6">
      <div role="group" aria-label={landing.lab.switchLabel} className="flex flex-wrap gap-1.5">
        {comparisons.map((c) => (
          <button
            key={c.key}
            type="button"
            aria-pressed={c.key === open.key}
            onClick={() => setKey(c.key)}
            className={`rounded-pill px-4 py-2 text-left text-[14px] font-semibold transition-colors ${
              c.key === open.key ? "bg-team text-white" : "bg-spot text-team hover:bg-spot-deep"
            }`}
          >
            {landing.lab.presets[c.key] ?? c.label}
          </button>
        ))}
      </div>

      <div className="flex flex-wrap gap-x-8 gap-y-2" aria-live="polite">
        <Sample letter="A" ink={A} sample={open.a} />
        <Sample letter="B" ink={B} sample={open.b} />
      </div>

      <ul className="flex flex-col gap-4 sm:gap-3.5">
        {open.rows.map((row) => (
          <Row key={row.key} row={row} names={[open.a.name, open.b.name]} />
        ))}
      </ul>

      <div className="flex flex-wrap items-center justify-between gap-x-6 gap-y-4">
        <p className="max-w-[52ch] text-[13px] text-slate">{landing.lab.key}</p>
        <Link
          href={routes.labCompare(team, open.key)}
          className="rounded-full bg-team px-5 py-3 text-[15px] font-semibold text-white transition-colors hover:bg-team-deep"
        >
          {landing.lab.openComparison} <Arrow className="ml-1" />
        </Link>
      </div>
    </div>
  );
}

function Sample({ letter, ink, sample }: { letter: string; ink: string; sample: TeaserSample }) {
  return (
    <p className="flex items-center gap-2 text-[15px]">
      <span aria-hidden="true" className="flex size-6 items-center justify-center rounded-full text-[12px] font-semibold text-white" style={{ background: ink }}>
        {letter}
      </span>
      <span className="font-semibold">{sample.name}</span>
      <span className="text-slate">{landing.lab.matches(sample.matches)}</span>
    </p>
  );
}

function Row({ row, names }: { row: TeaserRow; names: [string, string] }) {
  const { at } = row;
  const verdict = row.better === null ? "text-slate" : row.better ? "text-good" : "text-bad";
  return (
    <li className="grid grid-cols-[60px_1fr_60px] items-center gap-x-3 gap-y-0.5 sm:grid-cols-[minmax(150px,1.1fr)_64px_minmax(120px,2fr)_64px_72px]">
      <span className="col-span-2 text-[14px] text-slate sm:col-span-1">{landing.lab.rowLabels[row.key] ?? row.label}</span>
      <span className={`text-right text-[14px] font-semibold sm:order-last ${verdict}`}>
        <span className="sr-only">{landing.lab.difference} </span>
        {row.delta}
      </span>
      <span className="text-[17px] text-team sm:text-right">
        <span className="sr-only">{names[0]}: </span>
        {row.a}
      </span>
      {/* Positions in HTML, not SVG: the discs stay round at any width. */}
      <span aria-hidden="true" className="relative mx-1.5 block h-5">
        <span className="absolute inset-x-0 top-1/2 h-px bg-chalk" />
        <span className="absolute top-1/2 h-1.5 -translate-y-1/2 rounded-pill bg-chalk" style={{ left: `${at.lo}%`, right: `${100 - at.hi}%` }} />
        <span className="absolute top-1/2 h-3 w-px -translate-y-1/2 bg-slate" style={{ left: `${at.mean}%` }} />
        <Disc at={at.b} ink={B} />
        <Disc at={at.a} ink={A} />
      </span>
      <span className="text-right text-[17px] text-sample-b sm:text-left">
        <span className="sr-only">{names[1]}: </span>
        {row.b}
      </span>
    </li>
  );
}

function Disc({ at, ink }: { at: number; ink: string }) {
  return (
    <span
      className="absolute top-1/2 size-3.5 -translate-x-1/2 -translate-y-1/2 rounded-full ring-2 ring-white transition-[left] duration-300 motion-reduce:transition-none"
      style={{ left: `${at}%`, background: ink }}
    />
  );
}
