/**
 * /{equipo}/laboratorio/equipo — team analysis: one sample against La Liga.
 *
 * Renders: `LabWorkbench` in "team" mode. Data: none at build
 * time; the browser fetches lab.json and vaep.json (`useLabFiles`), and the
 * page only tells it to start early.
 */

import { preload } from "react-dom";

import { LabWorkbench } from "@/components/lab/LabDemo";
import { site } from "@/lib/labels";
import { labFiles } from "@/lib/routes";

export const metadata = { title: "Análisis de un equipo · Laboratorio", description: site.tagline };

export default async function LabTeamPage({ params }: { params: Promise<{ equipo: string }> }) {
  const { equipo: team } = await params;
  for (const url of labFiles(team)) preload(url, { as: "fetch", crossOrigin: "anonymous" });
  return <LabWorkbench mode="team" team={team} />;
}
