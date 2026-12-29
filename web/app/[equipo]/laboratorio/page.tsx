/**
 * /{equipo}/laboratorio — the Laboratorio's front door: choose what to analyse.
 *
 * Renders: `LabLanding` (one card per tool: team analysis, comparison and the
 * sequence lab). The shell is `layout.tsx`.
 * Data:  `model/vaep.json` (WEB_DATA §10b) for the model strip.
 *
 * Under /demo until 29 Dec 2026, when the author put it in the nav.
 */

import { LabLanding } from "@/components/lab/LabLanding";
import { getVaepModel } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Laboratorio", description: site.tagline };

export default async function LabPage({ params }: { params: Promise<{ equipo: string }> }) {
  const { equipo } = await params;
  return <LabLanding team={equipo} model={await getVaepModel()} />;
}
