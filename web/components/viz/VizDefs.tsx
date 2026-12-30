/**
 * VizDefs — the SVG `<defs>` shared by every chart on a page.
 *
 * Renders: a zero-sized SVG holding the arrowhead markers, and nothing visible.
 * Props: none.
 * Data:  none.
 *
 * Markers are referenced by id (`url(#viz-arrow-team)`), and an id has to be
 * unique in the document — so they are declared once per page rather than once
 * per chart. Render this component near the top of any page that draws a
 * `SequenceDetail` (the match and player pages, /demo).
 *
 * `markerUnits` defaults to `strokeWidth`, so an arrowhead scales with the line
 * that carries it, without a second marker size. Two inks since the Pizarra
 * move (24 Oct 2026): team for the shot, slate for the passes; the handoff's
 * gold head went with the gold.
 *
 * The head is 4 stroke-widths long rather than the prototype's 5: with thirty
 * progression arrows on one pitch the heads were the loudest thing in the
 * figure, and they read as direction, not as data.
 */

export function VizDefs() {
  return (
    <svg width={0} height={0} style={{ position: "absolute" }} aria-hidden="true">
      <defs>
        <Arrowhead id="viz-arrow-team" fill="var(--color-team)" />
        <Arrowhead id="viz-arrow-slate" fill="var(--color-slate)" />
        {/* PassFlows: a fixed-size head in pitch units, so a busy flow gets a
            thicker shaft but not a bigger head (12 Nov 2026). */}
        <Arrowhead id="viz-arrow-flow" fill="var(--color-team)" size={2.1} />
        <Arrowhead id="viz-arrow-flow-rival" fill="var(--color-rival)" size={2.1} />
        <Arrowhead id="viz-arrow-flow-b" fill="var(--color-sample-b)" size={2.1} />
      </defs>
    </svg>
  );
}

/** `size` set: the head is that many SVG user units, whatever the stroke. */
function Arrowhead({ id, fill, size }: { id: string; fill: string; size?: number }) {
  return (
    <marker
      id={id}
      viewBox="0 0 10 10"
      refX={9}
      refY={5}
      markerWidth={size ?? 4}
      markerHeight={size ?? 4}
      markerUnits={size ? "userSpaceOnUse" : "strokeWidth"}
      orient="auto-start-reverse"
    >
      <path d="M0,1 L9,5 L0,9 z" fill={fill} />
    </marker>
  );
}
