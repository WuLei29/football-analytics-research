/**
 * StatTable — a table that never scrolls sideways (31 Dec 2026).
 *
 * Renders: from `md`, a plain table: the row's name and one column per figure.
 *          On a phone every row is a small block: the name on its own line,
 *          then its figures in `phone` columns, each with its label over it.
 *          In a comparison a row has one line per sample, A over B.
 * Props:   `columns`, the figures' names; a footer is a row with `muted`; `rows`, name and lines of cells; `grid`,
 *          the column template from `md`, a literal Tailwind class.
 * Data:    none of its own.
 *
 * One markup for both sizes, with table roles written out: `display: grid`
 * takes the native ones away. The phone's labels are hidden from screen
 * readers, which already hear the column header.
 */

import type { ReactNode } from "react";

export interface StatColumn {
  key: string;
  label: ReactNode;
  /** The label on a phone, when the column's is too long. */
  short?: ReactNode;
}

export interface StatRow {
  key: string;
  name: ReactNode;
  /** One per sample; `label` is read aloud before the line's figures. */
  lines: { key: string; label?: string; cells: ReactNode[] }[];
  muted?: boolean;
}

const PHONE = { 1: "grid-cols-1", 2: "grid-cols-2", 3: "grid-cols-3", 4: "grid-cols-4" } as const;

export function StatTable({ label, first, columns, rows, grid, phone = 3, align = "left" }: {
  label: string;
  first: ReactNode;
  columns: StatColumn[];
  rows: StatRow[];
  grid: string;
  phone?: keyof typeof PHONE;
  align?: "left" | "right";
}) {
  const side = align === "right" ? "md:text-right" : "";
  const line = `grid gap-x-2 gap-y-2 ${PHONE[phone]} md:items-start md:gap-x-4 ${grid}`;
  return (
    <div role="table" aria-label={label} className="text-[14px] tabular-nums">
      <div role="row" className={`text-[13px] font-medium text-slate max-md:sr-only md:pb-2 ${line}`}>
        <span role="columnheader">{first}</span>
        {columns.map((c) => <span key={c.key} role="columnheader" className={side}>{c.label}</span>)}
      </div>
      {rows.map((row, k) => row.lines.map((l, i) => (
        <div key={`${row.key}-${l.key}`} role="row"
          className={`${line} ${i ? "pb-2.5" : `${k ? "border-t pt-2.5" : "md:border-t md:pt-2.5"} border-chalk ${row.lines.length > 1 ? "pb-1.5" : "pb-2.5"}`} ${row.muted ? "text-slate" : "text-ink"}`}>
          <span role="rowheader" className={`col-span-full min-w-0 md:col-span-1 ${row.muted ? "" : "font-medium"} ${i ? "sr-only md:not-sr-only md:text-transparent md:select-none" : ""}`}>
            {row.name}{l.label && <span className="sr-only">, {l.label}</span>}
          </span>
          {l.cells.map((cell, c) => (
            <span key={columns[c].key} role="cell" className={`min-w-0 ${side}`}>
              <span aria-hidden="true" className="block text-[12px] text-slate md:hidden">{columns[c].short ?? columns[c].label}</span>
              {cell}
            </span>
          ))}
        </div>
      )))}
    </div>
  );
}
