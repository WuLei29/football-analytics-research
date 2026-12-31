"use client";

/**
 * useLabFiles — the two files the lab works on, fetched apart from the page.
 *
 * Returns: the club's `TeamLab` and `TeamVaep`; "loading" until both are here;
 *          "failed" if one is missing or from another version of the export,
 *          with `retry`.
 * Props:   the club's slug.
 * Data:    teams/{team}/lab.json and vaep.json (WEB_DATA §10b, §10c), once a
 *          visit: Equipo and Comparar share them. They were inside the HTML of
 *          both pages until 30 Dec 2026 (1.2 MB each).
 */

import { useCallback, useEffect, useState } from "react";

import { SCHEMA_VERSION, type Envelope, type TeamLab, type TeamVaep } from "@/lib/data/types";
import { labFiles } from "@/lib/routes";

export interface LabFiles {
  lab: TeamLab;
  vaep: TeamVaep;
}

const visits = new Map<string, Promise<LabFiles>>();

async function read<T extends Envelope>(url: string): Promise<T> {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  const file = (await r.json()) as T;
  if (file.schema_version !== SCHEMA_VERSION) throw new Error(`${url}: schema_version ${file.schema_version}`);
  return file;
}

function load(team: string): Promise<LabFiles> {
  let pending = visits.get(team);
  if (!pending) {
    const [lab, vaep] = labFiles(team);
    pending = Promise.all([read<TeamLab>(lab), read<TeamVaep>(vaep)]).then(([l, v]) => ({ lab: l, vaep: v }));
    // A failed fetch is not kept: `retry` asks again.
    pending.catch(() => visits.delete(team));
    visits.set(team, pending);
  }
  return pending;
}

export function useLabFiles(team: string): { files: LabFiles | "loading" | "failed"; retry: () => void } {
  const [files, setFiles] = useState<LabFiles | "loading" | "failed">("loading");
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    let live = true;
    load(team).then((f) => { if (live) setFiles(f); }, () => { if (live) setFiles("failed"); });
    return () => { live = false; };
  }, [team, attempt]);
  const retry = useCallback(() => { setFiles("loading"); setAttempt((n) => n + 1); }, []);
  return { files, retry };
}
