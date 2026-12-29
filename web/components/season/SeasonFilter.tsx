"use client";

/**
 * SeasonFilter — which matches screen 01 covers: a named group, any matchdays,
 * and home or away.
 *
 * Renders: one row of pills (the whole season, then each coach or half with
 * its matchdays), the matchday menu, and a home / away switch that combines
 * with either. The menu holds two selects for a run of matchdays ("De la J3 a
 * la J9") and a checklist of every match, newest first, for any other group.
 * Props: `presets`; `matches`, the season's; `selection`; `days`, the matchdays
 *        it resolves to (null for all); `daysName`, how they read ("J3–9");
 *        `onChange`.
 * Data:  `filter.json` -> `presets`, `overview.json` -> `matches[]`.
 *
 * The checklist works as the player page's (`player/MatchFilter`): ticking
 * starts from what is on screen, and "Desmarcar todas" is a draft held here,
 * because the page cannot draw an empty choice; the first box ticked becomes
 * the selection. Picking every matchday is the season again.
 */

import { useState } from "react";

import { Dropdown } from "@/components/shell/Dropdown";
import { cleanDays, WHOLE_SEASON, type SeasonSelection, type Venue } from "@/lib/data/seasonFilter";
import { shortDate } from "@/lib/format";
import { matchList, matchPicker, player, season as copy } from "@/lib/labels";
import type { OverviewMatch, SeasonPreset } from "@/lib/data/types";

const VENUES: Venue[] = ["all", "home", "away"];
const pill = (on: boolean) =>
  `rounded-full px-4 py-2 text-[14px] font-semibold whitespace-nowrap transition-colors ${on ? "bg-team text-white" : "bg-panel-deep text-ink hover:bg-chalk"}`;

export function SeasonFilter({
  presets,
  matches,
  selection,
  days,
  daysName,
  onChange,
}: {
  presets: SeasonPreset[];
  matches: OverviewMatch[];
  selection: SeasonSelection;
  days: number[] | null;
  daysName: string | null;
  onChange: (next: SeasonSelection) => void;
}) {
  const [blank, setBlank] = useState(false);
  const f = copy.filter;
  const played = matches.map((m) => m.matchday);
  const custom = selection.preset === null && selection.days !== null;

  const pick = (wanted: Iterable<number>) => {
    setBlank(false);
    onChange({ ...selection, preset: null, days: cleanDays(wanted, played) });
  };
  const toggle = (day: number) => {
    if (blank) return pick([day]);
    const next = new Set(days ?? played);
    if (next.has(day)) {
      if (next.size === 1) return; // the last one stays
      next.delete(day);
    } else next.add(day);
    pick(next);
  };

  const from = days?.[0] ?? played[0];
  const to = days?.at(-1) ?? played.at(-1)!;
  const between = (a: number, b: number) => pick(played.filter((d) => d >= Math.min(a, b) && d <= Math.max(a, b)));

  const options = [
    { key: null, name: f.all, days: played },
    ...presets.map((p) => ({ key: p.key, name: p.label ?? f.half[p.key], days: p.matchdays })),
  ];

  return (
    <div className="flex flex-wrap items-center gap-x-6 gap-y-3">
      <div role="group" aria-label={f.label} className="flex flex-wrap items-center gap-2">
        {options.map((o) => {
          const on = !custom && selection.preset === o.key;
          return (
            <button
              key={o.key ?? "all"}
              type="button"
              aria-pressed={on}
              onClick={() => {
                setBlank(false);
                onChange({ ...WHOLE_SEASON, preset: o.key, venue: selection.venue });
              }}
              className={pill(on)}
            >
              {o.name}{" "}
              <span className={`ml-0.5 text-[13px] font-normal tabular-nums ${on ? "text-white/80" : "text-slate"}`}>
                {f.range(o.days[0], o.days.at(-1)!)}
              </span>
            </button>
          );
        })}

        <Dropdown
          label={custom && daysName ? `${f.days}: ${daysName}` : f.days}
          width={340}
          tone={custom ? "team" : "panel"}
          trigger={<span>{custom ? daysName : f.days}</span>}
        >
          <div className="p-3">
            <div className="flex items-center gap-2 px-2 text-[14px]">
              {([[f.from, from, (d: number) => between(d, to)], [f.to, to, (d: number) => between(from, d)]] as const).map(
                ([text, value, set]) => (
                  <label key={text} className="flex items-center gap-2 text-slate">
                    {text}
                    <select
                      value={value}
                      onChange={(e) => set(Number(e.target.value))}
                      className="cursor-pointer rounded-full bg-panel-deep px-3 py-1.5 font-semibold text-ink tabular-nums"
                    >
                      {played.map((d) => (
                        <option key={d} value={d}>
                          {f.one(d)}
                        </option>
                      ))}
                    </select>
                  </label>
                ),
              )}
            </div>

            <div className="mt-3 mb-1 flex items-baseline justify-between gap-3 px-2 text-[13px]">
              <p className="text-slate">{f.pick}</p>
              <button
                type="button"
                onClick={() => setBlank(true)}
                disabled={blank}
                className="rounded-full font-semibold text-team underline-offset-4 hover:underline focus-visible:underline disabled:text-slate disabled:no-underline"
              >
                {f.clear}
              </button>
            </div>
            {blank && (
              <p aria-live="polite" className="mb-1 rounded-[12px] bg-spot px-2 py-1.5 text-[13px] text-spot-text">
                {player.filter.blankHint}
              </p>
            )}
            <ul className="max-h-[300px] overflow-y-auto">
              {[...matches].reverse().map((m) => (
                <li key={m.match_id}>
                  <label className="flex cursor-pointer items-center gap-2.5 rounded-[12px] px-2 py-1.5 transition-colors hover:bg-panel">
                    <input
                      type="checkbox"
                      checked={!blank && (days === null || days.includes(m.matchday))}
                      onChange={() => toggle(m.matchday)}
                      className="size-4 shrink-0 cursor-pointer accent-[var(--color-team)]"
                    />
                    <span className="min-w-0 flex-1 truncate text-[14px] text-ink">
                      {matchPicker.option(
                        m.matchday,
                        shortDate(m.date),
                        m.is_home ? matchList.homeShort : matchList.awayShort,
                        m.opponent_short_name,
                        m.goals_for,
                        m.goals_against,
                      )}
                    </span>
                  </label>
                </li>
              ))}
            </ul>
          </div>
        </Dropdown>
      </div>

      <div role="group" aria-label={f.venue} className="flex gap-1 rounded-full bg-panel-deep p-1">
        {VENUES.map((v) => (
          <button
            key={v}
            type="button"
            aria-pressed={selection.venue === v}
            onClick={() => onChange({ ...selection, venue: v })}
            className={`rounded-full px-3.5 py-1 text-[14px] font-semibold whitespace-nowrap transition-colors ${
              selection.venue === v ? "bg-team text-white" : "text-ink hover:bg-chalk"
            }`}
          >
            {f.venues[v]}
          </button>
        ))}
      </div>
    </div>
  );
}
