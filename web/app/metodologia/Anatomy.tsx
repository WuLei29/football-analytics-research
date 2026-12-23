"use client";

/**
 * Anatomy — the client edge of /metodologia: joins the exported move to its
 * words. The copy holds functions, which cannot be passed from a server page.
 *
 * Renders: `VaepAnatomy`, open on the first action worth 0.04 or more, where
 * the move stops being circulation.
 * Props / Data: `actions`, `model/vaep.json` -> `anatomy` (WEB_DATA §10b).
 */

import { VaepAnatomy } from "@/components/viz/VaepAnatomy";
import { anatomyCopy } from "@/content/methodology";
import type { AnatomyAction } from "@/lib/data/types";

const TURNING_POINT = 0.04;

export function Anatomy({ actions }: { actions: AnatomyAction[] }) {
  const start = Math.max(0, actions.findIndex((a) => a.vaep >= TURNING_POINT));
  return <VaepAnatomy actions={actions} copy={anatomyCopy} start={start} />;
}
