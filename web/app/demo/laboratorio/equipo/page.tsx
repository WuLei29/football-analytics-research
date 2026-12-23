/**
 * /demo/laboratorio/equipo — team analysis: one sample against La Liga.
 *
 * Renders: `LabWorkbench` in "team" mode. Data: invented (`lib/lab/demo.ts`).
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { getManifest, getTeamVaep } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Análisis de un equipo · Laboratorio", description: site.tagline };

export default async function DemoLabTeamPage() {
  const manifest = await getManifest();
  return <LabWorkbench mode="team" vaep={await getTeamVaep(manifest.default.team)} />;
}
