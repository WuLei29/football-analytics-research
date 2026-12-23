/**
 * /demo/laboratorio — the Laboratorio landing: choose what to analyse.
 *
 * Renders: `LabLanding` (one card per tool: team analysis, comparison, and
 * the sequence lab still to come). The shell is `layout.tsx`.
 * Data:  none.
 *
 * Not in the nav and not linked from anywhere: a layout demo with invented
 * numbers, to settle the flow before anything is computed in gold.
 */

import { LabLanding } from "@/components/lab/LabLanding";
import { getVaepModel } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Laboratorio de demostración", description: site.tagline };

export default async function DemoLabPage() {
  return <LabLanding model={await getVaepModel()} />;
}
