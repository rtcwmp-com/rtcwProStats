---
name: admin-tier-averages
description: Run ELO tier and group stats analysis for a given region/type, with user review pauses between steps. Produces elo-tier-{region}-{type}.md (e.g., elo-tier-na-6.md) with player rankings and tier averages.
---

# Admin Tier Averages Workflow

Run the full ELO tier analysis pipeline for a chosen region and game type.

## Step 1: Ask for region and game type

Use `AskUserQuestion` to get:
- **Region**: eu, na, sa
- **Game type**: 6, 3

## Step 2: Run ELO tier analysis

1. Run `python analysis/elo_tier_analysis_db.py {region} {type}` (timeout 5 minutes — it queries DynamoDB in batches). The scripts accept region and game type as positional CLI arguments (defaults: na 6).
2. Read `analysis/elo_tier_results_db.json` to get the results.
4. Generate `elo-tier-{region}-{type}.md` (e.g., `elo-tier-eu.md`) following the format of the existing `elo-tier.md`:
   - Tier definitions table
   - Per-tier player ranking tables with columns: #, Player, ELO, Games, KDR, Dmg Ratio, HS%, Acc%, Dmg/min
   - 3–4 bullet observations per tier highlighting standout players, outliers, and patterns
   - If a tier has no players, write "No players with {MIN_GAMES}+ games."
   - Tier Summary table with computed averages (Players, Avg KDR, Avg Dmg Ratio, Avg Dmg/min, Avg Acc%, Avg Games)
   - Compute averages from the JSON data using a python script to ensure accuracy — do NOT hand-calculate
   - Note at the bottom with methodology details

## Step 3: Pause for user review

Tell the user: "ELO tier analysis complete. `elo-tier-{region}-{type}.md` is ready for review. Edit the file if needed, then tell me to continue."

**STOP and wait** for the user to respond before proceeding.

## Step 4: Run group stats analysis

1. Run `python analysis/group_stats_analysis_db.py {region} {type}` (timeout 5 minutes).
3. Report the summary: groups queried, groups with cache, total matches, total play time.
4. Output files are `analysis/groups-{region}-{type}.json` and `analysis/groupcache-{region}-{type}.json`.

## Step 5: Pause for user review

Tell the user: "Group stats analysis complete. Output saved to `analysis/groups-{region}-{type}.json` and `analysis/groupcache-{region}-{type}.json`. Review if needed, then tell me to continue."

**STOP and wait** for the user to respond before proceeding.

## Step 6: Update elo-tier file with final averages

1. Read the current `elo-tier-{region}-{type}.md` (user may have edited it).
2. Check for other region's tier file (e.g., `elo-tier-eu-6.md` if running NA, or `elo-tier-na-6.md` if running EU) to build a cross-region comparison section.
3. Recompute tier averages from `analysis/elo_tier_results_db.json` using a python script — account for any players the user may have removed from the markdown.
4. For the comparison section, extract per-tier averages from both regions' data. If the other region's JSON is not available, parse averages from its markdown file.
5. Update the Tier Summary and comparison sections in `elo-tier-{region}-{type}.md`.
6. Report completion.

## Notes

- The analysis scripts require `boto3` and AWS credentials configured locally.
- Scripts must be run without `-I` flag since `boto3` is in the user's site-packages.
- The print header in `elo_tier_analysis_db.py` says "NA" regardless of region — this is a known cosmetic issue in the script, ignore it.
- Match time is estimated as round 2 `time_limit × 1.75`.
- Some players may appear with multiple GUIDs/aliases — note this if observed.
