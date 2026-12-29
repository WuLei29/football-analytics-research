/**
 * /{equipo}/laboratorio/secuencias — screen 04, the sequence lab
 * (md/SEQUENCE_LAB.md).
 *
 * Renders: the way back to the Laboratorio and `SequenceLab`. The shell
 * (docked nav, arrowheads, footer) is the Laboratorio's `layout.tsx`.
 * Data:  `manifest.json` at build time; the plays are fetched in the browser
 *        because every search is the reader's own (WEB_DATA §10).
 */

import Link from "next/link";

import { SequenceLab } from "@/components/sequence-lab/SequenceLab";
import { getManifest, getTeam } from "@/lib/data/load";
import { sequenceLab, site } from "@/lib/labels";
import { routes } from "@/lib/routes";

export const metadata = { title: sequenceLab.title, description: site.tagline };

export default async function LabSequencesPage({ params }: { params: Promise<{ equipo: string }> }) {
  const { equipo } = await params;
  const manifest = await getManifest();
  const { slug, team_id } = await getTeam(equipo);
  return (
    <>
      <Link href={routes.lab(slug)} className="mb-3 inline-block text-[14px] font-semibold text-team hover:underline">
        {sequenceLab.back}
      </Link>
      <SequenceLab team={{ slug, team_id }} seasons={manifest.seasons.map((s) => ({ slug: s.slug, label: s.label }))} />
    </>
  );
}
