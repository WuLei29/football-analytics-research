"""Classify the "player not found in DB" warnings of a lineups run.

Usage (from the repo root, after load_match_lineups.py wrote its log):
    .venv/Scripts/python.exe -I .claude/skills/weekend-update/missing_players.py \
        /tmp/lineups.log [season_code]

For every missing source player id it reads the raw match files of the season,
finds the club (team set-up event, typeId 34, qualifier 30) and whether the
player had any event. Read-only; no DB access.

  UNUSED  = never took part. Only the bench row in match_lineups is missing;
            events are unaffected. Download that club's squad, re-run squads,
            then `load_match_lineups.py --reprocess` (adds missing rows only).
  PLAYED  = has events. Their actions would load with NULL player_id, and
            events are never reloaded for a loaded match. STOP before the
            events step and load the squad first.
"""
import glob
import json
import re
import sys

log = sys.argv[1]
season = sys.argv[2] if len(sys.argv) > 2 else "2026-2027"

ids = sorted(set(re.findall(r"player not found in DB: (\w+)", open(log, encoding="utf-8").read())))
if not ids:
    print("No 'player not found' warnings.")
    sys.exit(0)

rows = []
for f in sorted(glob.glob(f"data/raw/PRD/{season}/matches/*")):
    t = open(f, encoding="utf-8").read()
    wanted = [i for i in ids if i in t]
    if not wanted:
        continue
    d = json.loads(t[t.index("{"):t.rindex(")")])
    teams = {c["id"]: c["name"] for c in d["matchInfo"]["contestant"]}
    events = d["liveData"]["event"]
    played = {e["playerId"] for e in events if e.get("playerId")}
    for e in events:
        if e["typeId"] != 34:
            continue
        q = {x["qualifierId"]: x.get("value", "") for x in e.get("qualifier", [])}
        squad = {p.strip() for p in q.get(30, "").split(",")}
        for pid in wanted:
            if pid in squad:
                rows.append((teams[e["contestantId"]], e["contestantId"], pid,
                             "PLAYED" if pid in played else "UNUSED",
                             d["matchInfo"]["localDate"]))

found = {r[2] for r in rows}
legacy = [i for i in ids if i not in found]
print(f"{len(found)} missing player(s) in {season}\n")
for club, cid, pid, status, date in sorted(rows):
    print(f"{club:<14} {cid}  {pid}  {status}  {date}")
if legacy:
    print(f"\nNot in any {season} file (legacy seasons, expected): {', '.join(legacy)}")
clubs = sorted({(r[0], r[1]) for r in rows})
print("\nClubs whose squad to download:", ", ".join(f"{n} ({c})" for n, c in clubs))
if any(r[3] == "PLAYED" for r in rows):
    print("\n!! At least one PLAYED player: load squads BEFORE running events.")
