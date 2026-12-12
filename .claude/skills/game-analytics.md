---
name: game-analytics
description: Analyzes RTCW match data, player performance, and game statistics by querying the live API and local data files. Use for leaderboard analysis, player breakdowns, match trends, and identifying new stat opportunities.
---

# Game Analytics

Query the live API at `https://rtcwproapi.donkanator.com` to fetch and analyze competitive RTCW match statistics.

## Key inputs

- **region** — `na` (North America), `eu` (Europe), `sa` (South America). Default to `na`.
- **type** — players per team: `6` or `3`. Default to `6`.
- **limit** — number of JSON entries to query. Default to `100`.

## API endpoints

### Matches and match stats
Matches contain high level statistics and match_ids. Player statistics are retrieved individually by match_id from `/stats` or `/wstats` endpoint.
- `/matches/type/{region}/{type}/limit/{limit}` — matches by region and type (3, 6, 6plus)
- `/stats/{match_id}` — all player stats for a match (no round suffix)
- `/wstats/{match_id}` — weapon stats for a match

### Players
Players have a unique identifier `guid`.
- `/player/{player_guid}` — player info with ELO, aggregated stats
- `/player/search/{begins_with}` — search players by name
- `/stats/player/{player_guid}/region/{region}/type/{type}` — 90 days of matches for the player

### Leaderboards
- `/leaders/{category}/region/{region}/type/{type}/limit/{limit}` — categories: elo, kdr, acc

### Groups
- `/groups/region/{region}/type/{type}` — match groups (gathers, tournaments)

## How to fetch data

Use WebFetch to call the API. Example:
```
WebFetch("https://rtcwproapi.donkanator.com/matches/type/na/6/limit/100")
```
Parse the JSON response and present findings clearly with tables or lists. Process local test data files in `test/` when live API data is unavailable.

## Domain concepts

- **match_round_id** includes a round suffix (e.g., `16098173561` = match `1609817356` round `1`). Used for `/matches`.
- **match_id** has no round suffix. Used for `/stats` and `/wstats`. These contain full match data including round 1 and 2.

## Statistical nuances

Each game is two rounds. Maximum timelimit is 8, 10, or 12 minutes. Round 1 time can be cut short by offense capturing the objective, making Round 2 shorter too. This means per-game raw totals (kills, damage, suicides) are misleading. Best approaches:
- Divide numerical values by minutes (from `time_played` in `/matches` API)
- Use ratios: kill/death ratio, damage given/received ratio

## Guidelines

- Include both raw stats (kills, deaths) and derived metrics (KDR, accuracy, ELO)
- Compare stats against leaderboard context when relevant
- For weapon analysis, focus on hits/shots ratio and headshot percentage
- Note region and game type — they are not comparable across regions
- If an API call fails, report it and suggest alternatives
- Suggest new statistics, awards, or API endpoints based on patterns in the data
