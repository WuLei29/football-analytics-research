"use client";

/**
 * useMarkCursor — the keyboard and pointer model of an interactive map
 * (espanyol-viz-design §1 rule 8), without its drawing.
 *
 * Every mark is an element carrying `data-i`, its index; the SVG gets
 * `svgRef` and `handlers`, delegated, so two thousand marks bind a handful of
 * listeners. Tab enters on one mark, the arrow keys walk the rest in order,
 * Home / End jump, Enter or Space opens, Escape calls `onEscape`.
 *
 * `at` names what is drawn (mode, filter…): when it changes the hover, the
 * focus and the tab stop drop, with no effect needed.
 *
 * Lifted out of `player/EventMap` on 30 Dec 2026 for the goal view.
 * `match/MatchMap` still holds its own copy.
 */

import { useRef, useState, type FocusEvent, type KeyboardEvent, type MouseEvent } from "react";

interface Cursor {
  at: string;
  active: number | null;
  focus: number;
  keyboard: boolean;
}

export function useMarkCursor({
  at,
  count,
  onOpen,
  onEscape,
}: {
  at: string;
  count: number;
  onOpen: (i: number) => void;
  /** Return true when Escape did something. */
  onEscape?: () => boolean;
}) {
  const [cursor, setCursor] = useState<Cursor>({ at, active: null, focus: 0, keyboard: false });
  const live: Cursor = cursor.at === at ? cursor : { at, active: null, focus: 0, keyboard: false };
  const svgRef = useRef<SVGSVGElement>(null);

  const indexOf = (e: { target: EventTarget }) => {
    const el = (e.target as Element).closest?.("[data-i]");
    return el ? Number(el.getAttribute("data-i")) : null;
  };
  const focusMark = (i: number) => {
    setCursor({ at, active: i, focus: i, keyboard: true });
    svgRef.current?.querySelector<SVGGElement>(`[data-i="${i}"]`)?.focus();
  };

  const handlers = {
    onMouseOver: (e: MouseEvent) => {
      const i = indexOf(e);
      if (i !== null) setCursor((cur) => ({ ...(cur.at === at ? cur : live), at, active: i, keyboard: false }));
    },
    onMouseLeave: () => setCursor((cur) => ({ ...(cur.at === at ? cur : live), at, active: null })),
    onClick: (e: MouseEvent) => {
      const i = indexOf(e);
      if (i !== null) onOpen(i);
    },
    onFocus: (e: FocusEvent) => {
      const i = indexOf(e);
      if (i !== null) setCursor({ at, active: i, focus: i, keyboard: (e.target as Element).matches(":focus-visible") });
    },
    onBlur: () => setCursor((cur) => ({ ...cur, keyboard: false })),
    onKeyDown: (e: KeyboardEvent) => {
      const i = indexOf(e);
      if (i === null) return;
      let next: number | null = null;
      if (e.key === "ArrowRight" || e.key === "ArrowDown") next = Math.min(count - 1, i + 1);
      else if (e.key === "ArrowLeft" || e.key === "ArrowUp") next = Math.max(0, i - 1);
      else if (e.key === "Home") next = 0;
      else if (e.key === "End") next = count - 1;
      else if (e.key === "Escape") {
        if (onEscape?.()) e.preventDefault();
        return;
      } else if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        onOpen(i);
        return;
      }
      if (next !== null) {
        e.preventDefault();
        focusMark(next);
      }
    },
  };

  return { live, svgRef, handlers };
}
