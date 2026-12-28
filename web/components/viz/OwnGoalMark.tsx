/**
 * OwnGoalMark — an own goal on a shot map: a ring with a dot, always the same
 * size, because an own goal is no shot and has no xG.
 *
 * Renders: SVG marks only; the caller owns the button, the label and the card.
 * Props: `x`, `y` in SVG units, `r` the ring's radius, `ink` the colour.
 * Data:  `matches/{match_id}.json` -> `own_goals[]` (md/WEB_DATA.md §7.1) or
 *        the lab's `matches[].own_goals`.
 *
 * It stands at the end the team that BENEFITS attacks, in the colour of the
 * team whose player scored it (the author, 28 Dec 2026). The shape is what
 * tells it from a rival shot, so it never relies on the colour alone.
 */
export function OwnGoalMark({ x, y, r = 1.7, ink }: { x: number; y: number; r?: number; ink: string }) {
  return (
    <>
      <circle cx={x} cy={y} r={r} fill="white" stroke={ink} strokeWidth={r * 0.28} />
      <circle cx={x} cy={y} r={r * 0.42} fill={ink} />
    </>
  );
}

/** The same mark for a key, in a 12 x 12 box. */
export function OwnGoalGlyph({ ink, className }: { ink: string; className?: string }) {
  return (
    <svg viewBox="0 0 12 12" width="12" height="12" aria-hidden="true" className={className}>
      <OwnGoalMark x={6} y={6} r={4.6} ink={ink} />
    </svg>
  );
}
