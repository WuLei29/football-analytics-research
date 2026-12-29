/**
 * /{equipo}/laboratorio/comparar — two samples, A against B.
 *
 * Renders: `LabWorkbench` in "compare" mode. Data: lab.json + vaep.json
 * (WEB_DATA §10b, §10c), read at build time.
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { getTeamLab, getTeamVaep } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Comparar dos muestras · Laboratorio", description: site.tagline };

export default async function LabComparePage({ params }: { params: Promise<{ equipo: string }> }) {
  const { equipo: team } = await params;
  return <LabWorkbench mode="compare" team={team} file={await getTeamLab(team)} vaep={await getTeamVaep(team)} />;
}
