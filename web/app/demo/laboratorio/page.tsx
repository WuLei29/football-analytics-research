/**
 * /demo/laboratorio — the Laboratorio landing: choose what to analyse.
 *
 * Renders: `LabLanding` (one card per tool: team analysis, comparison, and
 * the sequence lab still to come). The shell is `layout.tsx`.
 * Data:  none.
 *
 * Real data since 23 Dec 2026. Still under /demo and out of the nav until the
 * author reviews what the numbers say.
 */

import { LabLanding } from "@/components/lab/LabLanding";
import { getVaepModel } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Laboratorio", description: site.tagline };

export default async function DemoLabPage() {
  return <LabLanding model={await getVaepModel()} />;
}
