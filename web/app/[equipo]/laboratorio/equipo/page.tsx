/**
 * /{equipo}/laboratorio/equipo — team analysis: one sample against La Liga.
 *
 * Renders: `LabWorkbench` in "team" mode. Data: lab.json + vaep.json
 * (WEB_DATA §10b, §10c), read at build time.
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { getTeamLab, getTeamVaep } from "@/lib/data/load";
import { site } from "@/lib/labels";

export const metadata = { title: "Análisis de un equipo · Laboratorio", description: site.tagline };

export default async function LabTeamPage({ params }: { params: Promise<{ equipo: string }> }) {
  const { equipo: team } = await params;
  return <LabWorkbench mode="team" team={team} file={await getTeamLab(team)} vaep={await getTeamVaep(team)} />;
}
