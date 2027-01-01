/**
 * reliability.ts — what the labels of screen 01 know about the metrics the lab
 * does not have (`readings.ts`, md/DATA_LAB.md §9.7).
 *
 * WRITTEN BY `python -m src.export.season_reliability --write`: do not edit. Run it again
 * when a season grows, or after adding or changing a metric.
 *
 *   r  how much of what separates the clubs repeats from one half of 19 matches to
 *      another
 *   s  the real spread between clubs over a season, luck taken out
 *
 * `null`: mostly luck, so no label ("Muy variable").
 */

export const SEASON_RELIABILITY: Record<string, { r: number; s: number } | null> = {
  goals_for: { r: 0.806, s: 0.38712 },
  set_piece_goals_for: null,
  aerials_won: { r: 0.789, s: 2.2976 },
  tackles_won: { r: 0.519, s: 0.74918 },
  tackle_success_rate: null,
  fouls_committed: { r: 0.773, s: 1.504 },
  pass_share_def_third: { r: 0.776, s: 0.030563 },
  pass_share_mid_third: { r: 0.724, s: 0.018917 },
  pass_share_att_third: { r: 0.626, s: 0.017012 },
  touches_in_box: { r: 0.892, s: 5.8828 },
  progressive_passes_completed: { r: 0.750, s: 3.0415 },
  progressive_carries: { r: 0.918, s: 4.019 },
  take_ons: { r: 0.793, s: 2.4428 },
  take_on_success_rate: null,
  shot_accuracy: { r: 0.407, s: 0.02464 },
  npxg_for: { r: 0.815, s: 0.26513 },
  xg_per_shot: { r: 0.512, s: 0.0089838 },
  xg_fast_break: { r: 0.602, s: 0.051232 },
};
