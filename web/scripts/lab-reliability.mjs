/**
 * lab-reliability.mjs — which lab metrics tell the clubs apart (md/DATA_LAB.md §9.6, §9.7).
 *
 * Run from web/:  npm run lab:reliability            (400 random splits)
 *                 npm run lab:reliability -- 2000
 *                 npm run lab:reliability -- 2000 --write
 *
 * `--write` saves what the zones read (`lib/lab/reliability.ts`, §9.7); without
 * it, read-only. Splits every club's matches of a season into two random halves
 * (home and away balanced), forms each metric in both with the site's own
 * formulas (`lib/lab/metrics.ts`, the value blocks of `lib/lab/vaep.ts`) and
 * asks how much of the spread between clubs repeats.
 *
 *   one column per season   correlation of the two halves, as they are
 *   pooled                  every season together, for a half of 19 matches
 *   no top 2                the same without Barcelona and Real Madrid
 *
 * Under 0.3 pooled, what separates the clubs is mostly luck. A metric that only
 * passes thanks to the top two keeps its zone with the lower of the two figures. A figure carries an error
 * of about ±0.2 with one season and 20 clubs.
 */

import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const WEB = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const LEAGUE = path.join(WEB, "public/data/league");
const ARGS = process.argv.slice(2);
const WRITE = ARGS.includes("--write");
const SPLITS = Number(ARGS.find((a) => a !== "--write") ?? 400);
const FLOOR = 0.3;
const HALF = 19;
const TOP_TWO = ["BAR", "RMA"];
/** A half shorter than this says nothing: skip the season until it grows. */
const MIN_MATCHES = 10;
/** A metric cannot be read off a reliability of zero. */
const LEAST = 0.05;

// ─── the site's formulas, compiled to a throwaway folder ────────────────────

const ts = createRequire(path.join(WEB, "package.json"))("typescript");
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "lab-reliability-"));
const compiled = new Map();

function resolveImport(spec, from) {
  const base = spec.startsWith("@/") ? path.join(WEB, spec.slice(2)) : path.resolve(path.dirname(from), spec);
  const file = [".ts", ".tsx", "/index.ts"].map((e) => base + e).find((f) => fs.existsSync(f));
  if (!file) throw new Error(`${from}: cannot resolve ${spec}`);
  return file;
}

function compile(file) {
  if (compiled.has(file)) return compiled.get(file);
  const name = `m${compiled.size}.mjs`;
  compiled.set(file, name);
  const { outputText } = ts.transpileModule(fs.readFileSync(file, "utf8"), {
    compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
  });
  fs.writeFileSync(path.join(tmp, name), outputText.replace(/(from\s+|import\s+)["']((?:@\/|\.)[^"']+)["']/g,
    (_, head, spec) => `${head}"./${compile(resolveImport(spec, file))}"`));
  return name;
}

const load = (file) => import(pathToFileURL(path.join(tmp, compile(path.join(WEB, file)))).href);
let METRICS, isNoisy, VALUE_GROUPS, DEFEND_GROUPS, DEFEND_TOTAL, PLAY_ROWS, LOSS_FIGURES, playMeans, overMean;
try {
  ({ METRICS, isNoisy } = await load("lib/lab/metrics.ts"));
  ({ VALUE_GROUPS, DEFEND_GROUPS, DEFEND_TOTAL, PLAY_ROWS, LOSS_FIGURES, playMeans, overMean } = await load("lib/lab/vaep.ts"));
} finally {
  fs.rmSync(tmp, { recursive: true, force: true });
}

// ─── statistics ─────────────────────────────────────────────────────────────

let seed = 20261230;
function random() {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}
function shuffled(xs) {
  const a = [...xs];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}
const mean = (xs) => xs.reduce((s, x) => s + x, 0) / xs.length;

// ─── a season: matches in, every metric out ─────────────────────────────────

/** Every number of a columnar tree as one column, with its path. */
function flatten(tree) {
  const leaves = [];
  const cells = (rows, at) =>
    (Array.isArray(rows[0]) ? rows[0].forEach((_, i) => cells(rows.map((r) => r[i]), [...at, i])) : leaves.push([at, rows]));
  const walk = (node, at) => (Array.isArray(node) ? cells(node, at) : Object.entries(node).forEach(([k, v]) => walk(v, [...at, k])));
  walk(tree, []);
  return leaves;
}

function build(leaves, rows) {
  const out = {};
  for (const [at, column] of leaves) {
    let node = out;
    at.slice(0, -1).forEach((k, i) => { node = node[k] ??= typeof at[i + 1] === "number" ? [] : {}; });
    node[at.at(-1)] = rows.reduce((s, r) => s + column[r], 0);
  }
  return out;
}

const { families, play_types: playTypes } = JSON.parse(fs.readFileSync(path.join(WEB, "public/data/teams/espanyol/vaep.json"), "utf8"));
const familySum = (g, row) => g.families.reduce((s, f) => s + row[families.indexOf(f)], 0);
// Block 0.8's rows, and the three kinds of set piece it opens into.
const PLAYS = [...PLAY_ROWS, ...PLAY_ROWS.find((p) => p.key === "set_piece").types.map((t) => ({ key: t, types: [t], steady: false }))];
const TESTS = [
  ...METRICS.map((m) => ({ key: m.key, noisy: isNoisy(m), get: ({ t }) => m.get(t) })),
  ...VALUE_GROUPS.flatMap((g) => ["f", "a"].map((side) => ({
    key: `0.7 ${g.key} ${side === "f" ? "for" : "against"}`,
    noisy: g.noisy?.includes(side) ?? false,
    get: ({ v, t }) => familySum(g, v[side]) / t.matches,
  }))),
  ...[...DEFEND_GROUPS, DEFEND_TOTAL].map((g) => ({ key: `2.7 ${g.key}`, noisy: g.noisy ?? false, get: ({ v, t }) => familySum(g, v.f) / t.matches })),
  ...Object.entries(LOSS_FIGURES).map(([key, of]) => ({ key: `3.5 ${key}`, noisy: false, get: ({ v, t }) => of(v.loss, t.matches) })),
  { key: "1.10 final third", noisy: false, get: ({ v, t }) => v.f3 / t.matches },
  ...PLAYS.map((p) => ({
    key: `0.8 ${p.key}`, noisy: !p.steady,
    get: ({ v }, { means }) => overMean(v.types, p.types.map((t) => playTypes.indexOf(t)), means),
  })),
];

function openSeason(slug) {
  const read = (name) => JSON.parse(fs.readFileSync(path.join(LEAGUE, slug, name), "utf8"));
  const lab = read("lab-matches.json");
  const vaep = read("vaep-matches.json");
  const id = (file, i) => `${file.clubs[file.club[i]]} ${file.matchday[i]} ${file.home[i]}`;
  const vaepRow = new Map(vaep.club.map((_, i) => [id(vaep, i), i]));
  const toVaep = lab.club.map((_, i) => vaepRow.get(id(lab, i)));
  if (toVaep.includes(undefined)) throw new Error(`${slug}: lab-matches.json and vaep-matches.json hold different matches`);
  // The sums by venue, as `venueSums` (lib/lab/reference.ts) forms them.
  const by = (home, of) => lab.home.map((h, i) => (h === home ? of(i) : 0));
  const xgd = (i) => lab.t.xg[i] - lab.t.xga[i];
  const venue = {
    homeM: by(1, () => 1), homePts: by(1, (i) => lab.t.pts[i]), homeXgd: by(1, xgd),
    awayM: by(0, () => 1), awayPts: by(0, (i) => lab.t.pts[i]), awayXgd: by(0, xgd),
  };
  const [t, v] = [flatten({ ...lab.t, ...venue }), flatten({ f: vaep.f, a: vaep.a, loss: vaep.loss, f3: vaep.f3, types: vaep.types })];
  const clubs = lab.clubs.map((abbr, c) => ({ abbr, rows: lab.club.flatMap((x, i) => (x === c ? [i] : [])) }));
  const means = playMeans([build(v, vaep.club.map((_, i) => i)).types]);
  const values = (rows) => {
    const sums = { t: build(t, rows), v: build(v, rows.map((r) => toVaep[r])) };
    return TESTS.map((x) => x.get(sums, { means }));
  };
  const matches = mean(clubs.map((c) => c.rows.length));
  return { slug, home: lab.home, clubs, values, matches };
}

function halves(season, rows) {
  const [home, away] = [1, 0].map((h) => shuffled(rows.filter((r) => (season.home[r] === 1) === (h === 1))));
  const up = random() < 0.5;
  const cut = (xs, high) => (high ? Math.ceil : Math.floor)(xs.length / 2);
  const [h, a] = [cut(home, up), cut(away, !up)];
  return [[...home.slice(0, h), ...away.slice(0, a)], [...home.slice(h), ...away.slice(a)]];
}

/** Mean covariance of the halves (what repeats) and mean variance of a half. */
function components(splits, k, keep) {
  let [cov, vari, r, n] = [0, 0, 0, 0];
  for (const split of splits) {
    const pairs = split.filter((_, c) => keep[c]).map(([a, b]) => [a[k], b[k]]).filter(([a, b]) => Number.isFinite(a) && Number.isFinite(b));
    const [ma, mb] = [mean(pairs.map((p) => p[0])), mean(pairs.map((p) => p[1]))];
    const at = (f) => pairs.reduce((s, p) => s + f(p), 0) / (pairs.length - 1);
    const [c, va, vb] = [at(([a, b]) => (a - ma) * (b - mb)), at(([a]) => (a - ma) ** 2), at(([, b]) => (b - mb) ** 2)];
    cov += c;
    vari += (va + vb) / 2;
    r += va && vb ? c / Math.sqrt(va * vb) : 0;
    n++;
  }
  return { cov: cov / n, vari: vari / n, r: r / n };
}

// ─── run ────────────────────────────────────────────────────────────────────

const seasons = fs.readdirSync(LEAGUE).sort()
  .filter((s) => fs.existsSync(path.join(LEAGUE, s, "lab-matches.json")))
  .map(openSeason)
  .filter((s) => s.matches >= MIN_MATCHES);
for (const s of seasons)
  s.splits = Array.from({ length: SPLITS }, () => s.clubs.map((c) => halves(s, c.rows).map(s.values)));

function pooled(k, keepClub) {
  let [signal, noise, half, all] = [0, 0, 0, 0];
  for (const s of seasons) {
    const { cov, vari } = components(s.splits, k, s.clubs.map(keepClub));
    const n = s.matches / 2;
    signal += cov * n;
    noise += (vari - cov) * n * s.matches;
    half += n;
    all += s.matches;
  }
  signal /= half;
  noise /= all;
  return signal / (signal + noise / HALF);
}

const rows = TESTS.map(({ key, noisy }, k) => ({
  key, noisy,
  each: seasons.map((s) => components(s.splits, k, s.clubs.map(() => true)).r),
  all: pooled(k, () => true),
  rest: pooled(k, (c) => !TOP_TWO.includes(c.abbr)),
})).sort((a, b) => a.all - b.all);

const f = (x) => x.toFixed(2).padStart(9);
console.log(`${SPLITS} splits; ${seasons.map((s) => `${s.slug}: ${s.matches.toFixed(1)} matches a club`).join("; ")}\n`);
console.log(`${"".padEnd(34)}${seasons.map((s) => s.slug.padStart(9)).join("")}${"pooled".padStart(9)}${"no top 2".padStart(9)}`);
for (const r of rows) console.log(`${r.key.padEnd(28)}${r.noisy ? "no zone" : "       "}${r.each.map(f).join("")}${f(r.all)}${f(r.rest)}`.replace(/^(.{28})(.{7})/, "$1$2"));

const list = (title, xs) => console.log(`\n${title}: ${xs.length ? xs.map((r) => `${r.key} (${r.all.toFixed(2)} / ${r.rest.toFixed(2)})`).join(", ") : "none"}`);
list(`With a zone, under ${FLOOR} pooled`, rows.filter((r) => !r.noisy && r.all < FLOOR));
list(`With a zone, over ${FLOOR} only with the top two`, rows.filter((r) => !r.noisy && r.all >= FLOOR && r.rest < FLOOR));
list(`Without a zone, over ${FLOOR} with and without the top two`, rows.filter((r) => r.noisy && r.all >= FLOOR && r.rest >= FLOOR));

// ─── what the zones read ────────────────────────────────────────────────────

if (WRITE) {
  // The spread between clubs comes from the longest season, freed of its share of luck.
  const full = seasons.reduce((a, b) => (b.matches > a.matches ? b : a));
  const season = full.clubs.map((c) => full.values(c.rows));
  const sd = (xs) => { const m = mean(xs); return Math.sqrt(mean(xs.map((x) => (x - m) ** 2))); };
  const lines = TESTS.map(({ key, noisy }, k) => {
    if (noisy) return null;
    const { all, rest } = rows.find((r) => r.key === key);
    const r = Math.max(LEAST, rest < FLOOR ? Math.min(all, rest) : all);
    const s = sd(season.map((v) => v[k]).filter(Number.isFinite)) * Math.sqrt(full.matches / (full.matches + (HALF * (1 - r)) / r));
    return `  "${key}": { r: ${r.toFixed(3)}, s: ${s.toPrecision(5)} },`;
  }).filter(Boolean);
  fs.writeFileSync(path.join(WEB, "lib/lab/reliability.ts"), `/**
 * reliability.ts — what the zones of the lab know about each metric
 * (\`zones.ts\`, md/DATA_LAB.md §9.7).
 *
 * WRITTEN BY \`npm run lab:reliability -- ${SPLITS} --write\`: do not edit. Run it
 * again when a season grows, or after adding or changing a metric.
 *
 *   r  how much of what separates the clubs repeats from one half of ${HALF} matches
 *      to another: ${seasons.map((x) => x.slug).join(" and ")} together. Where it only passes ${FLOOR}
 *      thanks to Barcelona and Real Madrid, the figure without them
 *   s  the real spread between clubs over a season (${full.slug}), luck taken out
 *
 * The metrics without a zone (\`NOISY\` and the \`noisy\` groups) are not here.
 */

/** The matches of a half: \`r\` is measured on it. */
export const HALF = ${HALF};

export const RELIABILITY: Record<string, { r: number; s: number }> = {
${lines.join("\n")}
};
`);
  console.log(`\nWritten: lib/lab/reliability.ts, ${lines.length} metrics`);
}
