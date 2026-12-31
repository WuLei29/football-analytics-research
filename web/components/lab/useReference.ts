"use client";

/**
 * useReference — the clubs a lab sample is compared with (lib/lab/reference.ts).
 *
 * Returns: a `Reference`: at once for a whole season, whose sums are in
 *          lab.json; `loading`, then `ready` or `failed`, for the same
 *          matchdays or one venue.
 * Props:   the opened lab, the VAEP file, the sample (null for none), and what
 *          the reader compares it with.
 * Data:    league/{season}/lab-matches.json and vaep-matches.json (WEB_DATA
 *          §10c), fetched once a visit and only when a sample needs them.
 */

import { useEffect, useMemo, useState } from "react";

import type { TeamVaep } from "@/lib/data/types";
import type { Lab, SampleSpec } from "@/lib/lab/data";
import {
  isWhole, loadLeagueMatches, pendingReference, stretchOf, stretchReference, wholeReference, type Against, type LeagueFiles, type Reference,
} from "@/lib/lab/reference";

export function useReference(lab: Lab, vaep: TeamVaep, spec: SampleSpec | null, against: Against): Reference | null {
  const stretch = useMemo(() => spec && stretchOf(lab, spec, against), [lab, spec, against]);
  const [got, setGot] = useState<{ key: string; files: Record<string, LeagueFiles> | null } | null>(null);
  const key = stretch && !isWhole(stretch) ? stretch.seasons.join(" ") : "";

  useEffect(() => {
    if (!key) return;
    let live = true;
    const seasons = key.split(" ");
    Promise.all(seasons.map(loadLeagueMatches)).then(
      (files) => { if (live) setGot({ key, files: Object.fromEntries(seasons.map((s, i) => [s, files[i]])) }); },
      () => { if (live) setGot({ key, files: null }); },
    );
    return () => { live = false; };
    // `stretch` too: choosing again retries a file that failed.
  }, [key, stretch]);

  return useMemo(() => {
    if (!stretch) return null;
    if (isWhole(stretch)) return wholeReference(lab, vaep, stretch);
    if (!got || got.key !== key) return pendingReference(stretch, "loading");
    return got.files ? stretchReference(stretch, got.files) : pendingReference(stretch, "failed");
  }, [lab, vaep, stretch, got, key]);
}
