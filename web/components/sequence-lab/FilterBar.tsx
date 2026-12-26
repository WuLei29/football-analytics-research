"use client";

/**
 * FilterBar — the sequence lab's filters (md/SEQUENCE_LAB.md §4).
 *
 * Renders: one dropdown of checkboxes per filter, its count on the trigger,
 * and under them the choices in force as pills that remove themselves.
 * Props: the filters, the club-only choices (`players`, `matches`), the
 *        season's meta and own plays for the options, and one setter.
 * Data:  `league/{season}/plays.json` and `teams/{team}/{season}/plays.json`.
 *
 * "Tipo de jugada" (one per play) and "Fases del juego" (several) stay two
 * menus with their own words (GOLD_PLAYS §1).
 */

import { Dropdown } from "@/components/shell/Dropdown";
import { sequenceKind, sequenceLab as copy, sequencePhase } from "@/lib/labels";
import type { LeaguePlaysMeta, OwnPlays } from "@/lib/sequence-lab/file";
import { CONTAINS, ENDINGS, type Filters } from "@/lib/sequence-lab/match";

export interface FilterChoice {
  filters: Filters;
  players: number[];
  matches: number[];
}

type MenuKey = keyof Filters | "players" | "matches";
interface Menu {
  key: MenuKey;
  /** One choice at most: picking another replaces it. */
  single?: boolean;
  options: { value: string; label: string }[];
}

export function FilterBar({
  meta,
  own,
  value,
  onChange,
}: {
  meta: LeaguePlaysMeta;
  own: OwnPlays;
  value: FilterChoice;
  onChange: (v: FilterChoice) => void;
}) {
  const of = (keys: readonly string[], label: (k: string) => string) => keys.map((k) => ({ value: k, label: label(k) }));
  const menus: Menu[] = [
    { key: "types", options: of(meta.types, sequenceKind) },
    { key: "phases", options: of(meta.phases, sequencePhase) },
    { key: "thirds", options: of(["1", "2", "3"], (k) => copy.thirdName(Number(k) - 1)) },
    { key: "contains", options: of(CONTAINS, (k) => copy.contains[k]) },
    { key: "endings", options: of(ENDINGS, (k) => copy.endings[k]) },
    { key: "venue", single: true, options: of(["home", "away"], (k) => copy.venues[k]) },
    { key: "state", single: true, options: of(["winning", "drawing", "losing"], (k) => copy.states[k]) },
    { key: "players", options: own.players.map((p) => ({ value: String(p.player_id), label: p.name })) },
    {
      key: "matches",
      options: own.matches.map((m) => ({ value: String(m.match_id), label: copy.matchOption(m.matchday, m.opponent, m.is_home) })),
    },
  ];

  const picked = (key: MenuKey): string[] => {
    if (key === "players" || key === "matches") return value[key].map(String);
    const v = value.filters[key];
    return typeof v === "string" ? (v ? [v] : []) : v;
  };

  function toggle(menu: Menu, option: string) {
    const now = picked(menu.key);
    const next = now.includes(option) ? now.filter((v) => v !== option) : menu.single ? [option] : [...now, option];
    if (menu.key === "players" || menu.key === "matches") onChange({ ...value, [menu.key]: next.map(Number) });
    else onChange({ ...value, filters: { ...value.filters, [menu.key]: menu.single ? (next[0] ?? "") : next } });
  }

  const active = menus.flatMap((menu) => picked(menu.key).map((v) => ({ menu, v, label: menu.options.find((o) => o.value === v)?.label ?? v })));

  return (
    <div role="group" aria-label={copy.filters}>
      <div className="flex flex-wrap gap-2">
        {menus.map((menu) => {
          const now = picked(menu.key);
          const name = copy.filterNames[menu.key];
          return (
            <Dropdown
              key={menu.key}
              label={now.length ? `${name}: ${now.length}` : name}
              width={270}
              trigger={
                <>
                  {name}
                  {now.length > 0 && (
                    <span className="flex h-5 min-w-5 items-center justify-center rounded-full bg-team px-1.5 text-[12px] text-white">{now.length}</span>
                  )}
                </>
              }
            >
              <div className="max-h-[320px] overflow-y-auto p-2">
                {menu.options.map((o) => (
                  <label key={o.value} className="flex cursor-pointer items-center gap-3 rounded-[12px] px-3 py-2 text-[15px] transition-colors hover:bg-panel">
                    <input
                      type="checkbox"
                      checked={now.includes(o.value)}
                      onChange={() => toggle(menu, o.value)}
                      className="size-4 shrink-0 cursor-pointer accent-team"
                    />
                    {o.label}
                  </label>
                ))}
              </div>
            </Dropdown>
          );
        })}
      </div>

      {active.length > 0 && (
        <div className="mt-3 flex flex-wrap items-center gap-2">
          {active.map(({ menu, v, label }) => (
            <button
              key={`${menu.key}-${v}`}
              type="button"
              aria-label={copy.removeFilter(label)}
              onClick={() => toggle(menu, v)}
              className="flex items-center gap-2 rounded-full bg-team px-3 py-1.5 text-[14px] font-semibold text-white transition-colors hover:bg-team-deep"
            >
              {label}
              <svg viewBox="0 0 10 10" width="8" height="8" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" aria-hidden="true">
                <path d="M1 1l8 8M9 1L1 9" />
              </svg>
            </button>
          ))}
          <button
            type="button"
            onClick={() =>
              onChange({
                filters: { types: [], phases: [], endings: [], contains: [], thirds: [], venue: "", state: "" },
                players: [],
                matches: [],
              })
            }
            className="rounded-full px-3 py-1.5 text-[14px] font-semibold text-team transition-colors hover:bg-panel-deep"
          >
            {copy.clearFilters}
          </button>
        </div>
      )}
    </div>
  );
}
