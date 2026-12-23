/**
 * /demo/laboratorio/comparar — two samples, A against B.
 *
 * Renders: `LabWorkbench` in "compare" mode. Data: invented (`lib/lab/demo.ts`).
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { getManifest, getTeamVaep } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Comparar dos muestras · Laboratorio", description: site.tagline };

export default async function DemoLabComparePage() {
  const manifest = await getManifest();
  return <LabWorkbench mode="compare" vaep={await getTeamVaep(manifest.default.team)} />;
}
