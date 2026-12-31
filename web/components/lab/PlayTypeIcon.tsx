/**
 * PlayTypeIcon — a small drawing per tipo de jugada (31 Dec 2026, the author).
 *
 * Renders: an inline SVG in `currentColor`, hidden from screen readers: it
 * always sits beside the type's name, never instead of it.
 * Props: `type`, a key of `PLAY_TYPES`; `className` for size and colour.
 * Data:  none.
 *
 * One hand with `shell/Arrow` and the pitches: round caps, no fills but the
 * ball. The team attacks to the right. Set pieces draw the restart, open play
 * draws the path: few passes against many, a long ball against a carry.
 */

import type { ReactNode } from "react";
import type { PlayType } from "@/lib/lab/data";

const ball = (cx: number, cy: number, r = 2.2) => <circle cx={cx} cy={cy} r={r} fill="currentColor" stroke="none" />;

const DRAWING: Record<PlayType, ReactNode> = {
  // The goal from the front, the ball on the spot.
  penalty: <><path d="M3.5 14V4.5h17V14" />{ball(12, 18.5, 2.5)}</>,
  // Over the wall.
  direct_free_kick: <><path d="M10 14v6.5M14 14v6.5M4 15.5C5.5 6 14 3 20 9.5M20.5 4.8v5.2h-5.2" />{ball(4, 19)}</>,
  // The flag, and the ball at its foot.
  corner: <><path d="M6 21V3l9.5 3.8L6 10.6M3 21h18" />{ball(13.5, 17.2, 2.4)}</>,
  // Into the box.
  free_kick: <><path d="M12.5 3.5H21v17h-8.5zM3.8 15.5C4.5 9.5 8 7.5 16 11.5" />{ball(4, 19)}{ball(18, 12.5, 1.8)}</>,
  // A player with the ball over the head, on the touchline.
  throw_in: <><circle cx="7.5" cy="7" r="2.2" /><path d="M8 12.5v4.5l-2.5 4M8 17l3 4M8 13l6-6" />{ball(16.5, 4.8, 2.5)}</>,
  // At speed.
  counter_attack: <path d="M9 12h12M15.5 6.5 21 12l-5.5 5.5M3 7.5h6M3 16.5h6M3 12h2" />,
  // The ball won beside the rival's box.
  high_regain: <><path d="M21 4h-4v16h4" /><circle cx="8.5" cy="12" r="5.5" />{ball(8.5, 12)}</>,
  // One long ball.
  direct_long: <><path d="M4.5 15.5C7 4.5 16 4 20 13M20.8 7.8 20.2 13.4l-5-2" />{ball(3.8, 18.8)}</>,
  // Few passes.
  direct_attack: <><path d="M4 18.5 11 9.5 20.5 7M16 4l4.8 2.9-2.6 5" />{ball(4, 18.5)}{ball(11, 9.5)}</>,
  // Many passes.
  positional: <><path d="M3.5 17 7.5 7l4.5 10 4.5-10 4 10" />{ball(3.5, 17, 2)}{ball(7.5, 7, 2)}{ball(12, 17, 2)}{ball(16.5, 7, 2)}{ball(20.5, 17, 2)}</>,
  // Lost before the last third.
  no_arrival: <path d="M3 12h5M10.5 9l6 6M16.5 9l-6 6M21 4v16" />,
};

export function PlayTypeIcon({ type, className = "" }: { type: PlayType; className?: string }) {
  return (
    <svg viewBox="0 0 24 24" width="20" height="20" aria-hidden="true" className={`shrink-0 ${className}`}
      fill="none" stroke="currentColor" strokeWidth={1.75} strokeLinecap="round" strokeLinejoin="round">
      {DRAWING[type]}
    </svg>
  );
}
