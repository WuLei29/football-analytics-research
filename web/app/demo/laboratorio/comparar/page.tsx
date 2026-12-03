/**
 * /demo/laboratorio/comparar — two samples, A against B.
 *
 * Renders: `LabWorkbench` in "compare" mode. Data: invented (`lib/lab/demo.ts`).
 */

import { LabWorkbench } from "@/components/lab/LabDemo";
import { site } from "@/lib/labels";

export const metadata = { title: "Comparar dos muestras · Laboratorio", description: site.tagline };

export default function DemoLabComparePage() {
  return <LabWorkbench mode="compare" />;
}
