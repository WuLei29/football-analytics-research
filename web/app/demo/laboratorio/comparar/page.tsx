/**
 * /demo/laboratorio/comparar — two samples, A against B.
 *
 * Renders: `LabWorkbench` in "compare" mode. Data: lab.json + vaep.json
 * (WEB_DATA §10b, §10c), read at build time.
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { getManifest, getTeamLab, getTeamVaep } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Comparar dos muestras · Laboratorio", description: site.tagline };

export default async function DemoLabComparePage() {
  const manifest = await getManifest();
  const team = manifest.default.team;
  return <LabWorkbench mode="compare" team={team} file={await getTeamLab(team)} vaep={await getTeamVaep(team)} />;
}
