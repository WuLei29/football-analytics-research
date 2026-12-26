/**
 * /demo/secuencias — the sequence lab under review (md/SEQUENCE_LAB.md §7).
 *
 * Renders: the docked nav (as the Laboratorio: long controls and menus),
 * `SequenceLab` and the footer.
 * Data:  `manifest.json` at build time; the plays are fetched in the browser
 *        because every search is the reader's own (WEB_DATA §10).
 */

import { SequenceLab } from "@/components/sequence-lab/SequenceLab";
import { BoardFooter } from "@/components/shell/BoardFooter";
import { PillNav } from "@/components/shell/PillNav";
import { VizDefs } from "@/components/viz/VizDefs";
import { getManifest, getTeam } from "@/lib/data/load";
import { sequenceLab, site } from "@/lib/labels";
import { DOCKED_NAV_HEIGHT } from "@/lib/routes";

export const metadata = { title: sequenceLab.title, description: site.tagline };

export default async function DemoSequencesPage() {
  const manifest = await getManifest();
  const { slug, team_id } = await getTeam(manifest.default.team);
  return (
    <div className="pizarra">
      <PillNav docked team={slug} season={manifest.default.season} seasonLabel={manifest.default.season.replace("-", "/")} />
      <main className="mx-auto max-w-[1440px] px-4 sm:px-8 lg:px-10" style={{ paddingTop: DOCKED_NAV_HEIGHT + 32 }}>
        <VizDefs />
        <div className="mx-auto max-w-[1360px]">
          <SequenceLab team={{ slug, team_id }} seasons={manifest.seasons.map((s) => ({ slug: s.slug, label: s.label }))} />
          <BoardFooter source={manifest.source} generatedAt={manifest.generated_at} photoCredit={false} />
        </div>
      </main>
    </div>
  );
}
