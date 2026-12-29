/**
 * /{equipo}/laboratorio/* — the shell of the Laboratorio (md/DATA_LAB.md §8)
 * and of the sequence lab, one of its tools.
 *
 * Renders: the docked nav (a full-width bar fixed to the top, not the
 * floating pill: the work pages have menus and long controls, and the pill
 * floated over what they opened; author's review of 13 Nov 2026), the page,
 * and the footer. No exits.
 * Data:  `manifest.json` for the nav and the footer's source line.
 *
 * One static folder per published club: `generateStaticParams` here serves
 * every page below it.
 */

import type { ReactNode } from "react";

import { BoardFooter } from "@/components/shell/BoardFooter";
import { PillNav } from "@/components/shell/PillNav";
import { VizDefs } from "@/components/viz/VizDefs";
import { getManifest } from "@/lib/data/load";
import { DOCKED_NAV_HEIGHT } from "@/lib/routes";

export async function generateStaticParams() {
  const manifest = await getManifest();
  return manifest.teams.map((team) => ({ equipo: team.slug }));
}

export default async function LabLayout({ children, params }: { children: ReactNode; params: Promise<{ equipo: string }> }) {
  const { equipo } = await params;
  const manifest = await getManifest();
  return (
    <div className="pizarra">
      <PillNav docked active="lab" team={equipo} season={manifest.default.season} seasonLabel={manifest.default.season.replace("-", "/")} />
      <main className="mx-auto max-w-[1440px] px-4 sm:px-8 lg:px-10" style={{ paddingTop: DOCKED_NAV_HEIGHT + 32 }}>
        {/* The arrowheads `SequenceDetail` references (the set-piece explorer, 4.7, and the sequence lab), once. */}
        <VizDefs />
        <div className="mx-auto max-w-[1360px]">
          {children}
          <BoardFooter source={manifest.source} generatedAt={manifest.generated_at} photoCredit={false} />
        </div>
      </main>
    </div>
  );
}
