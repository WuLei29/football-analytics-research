"use client";

/**
 * DefinedTerm — a metric's name whose definition opens under it.
 *
 * Renders: the name with a dotted underline and, on hover, tap or keyboard
 * focus, a white card with the definition. Escape hides it again (WCAG
 * 1.4.13). `display: none` when closed, so a card near the edge never widens
 * the page.
 * Props: `label`; `children`, the definition; `className` for the name;
 *        `centred`, for a name in the middle of its row, whose card would
 *        otherwise run off a phone; `end`, for a name in the last column: the
 *        card hangs from the caller's `relative` box, right edges flush.
 * Data:  none; the caller brings the text.
 *
 * Also a block's heading (the match page, 1 Jan 2027): the caption that used to
 * sit under it, so two panels side by side need no grey to end level.
 *
 * Built in the lab (`LabParts.MetricName`, 13 Nov 2026) and lifted here when
 * the season's team profile needed it too (29 Dec 2026).
 */

import { useId, type ReactNode } from "react";

export function DefinedTerm({ label, children, className = "", centred = false, end = false }: {
  label: string;
  children: ReactNode;
  className?: string;
  centred?: boolean;
  end?: boolean;
}) {
  const id = useId();
  return (
    <span className={`group/def inline-block ${end ? "" : "relative"} ${className}`}>
      <span
        tabIndex={0}
        aria-describedby={id}
        onKeyDown={(e) => { if (e.key === "Escape") e.currentTarget.blur(); }}
        className="cursor-help rounded-sm underline decoration-chalk decoration-dotted underline-offset-4 outline-none group-hover/def:decoration-team focus-visible:ring-2 focus-visible:ring-team"
      >
        {label}
      </span>
      <span
        role="tooltip"
        id={id}
        className={`pointer-events-none absolute top-full ${end ? "right-0" : centred ? "left-1/2 -translate-x-1/2" : "left-0"} z-40 mt-2 hidden w-[min(300px,calc(100vw-64px))] flex-col items-start gap-1.5 rounded-row bg-white px-3.5 py-3 text-left text-[13px] leading-snug font-normal tracking-normal text-slate shadow-float ring-1 ring-ink/[0.07] group-hover/def:flex group-focus-within/def:flex`}
      >
        {children}
      </span>
    </span>
  );
}
