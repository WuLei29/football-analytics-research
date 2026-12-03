/**
 * /demo/laboratorio/equipo — team analysis: one sample against La Liga.
 *
 * Renders: `LabWorkbench` in "team" mode. Data: invented (`lib/lab/demo.ts`).
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { site } from "@/lib/labels";

export const metadata = { title: "Análisis de un equipo · Laboratorio", description: site.tagline };

export default function DemoLabTeamPage() {
  return <LabWorkbench mode="team" />;
}
