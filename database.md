# DynamoDB Schema Reference

Single-table design. One table with `pk`/`sk` as partition/sort keys.

## Indexes

| Index | Partition Key | Sort Key | Projection |
|-------|--------------|----------|------------|
| Table | `pk` | `sk` | ALL |
| GSI1 (`gsi1`) | `gsi1pk` | `gsi1sk` | ALL |
| GSI2 (`gsi2`) | `gsi2pk` | `gsi2sk` | INCLUDE (`eventtype`, `eventdesc`) |
| LSI (`lsi`) | `pk` | `lsipk` | ALL |

TTL attribute: `ExpirationTime`

## Entity Types

### match
Match round metadata.

| Key | Value |
|-----|-------|
| pk | `match` |
| sk | `{match_id}{round}` (e.g. `16098173561` = match 1609817356 round 1) |
| lsipk | `{region}#{type}#{match_id}{round}` (e.g. `na#6#16098173561`) |
| gsi1pk | `match` |
| gsi1sk | `{serverName}#{match_id}{round}` |
| data | JSON string of match gameinfo |

Access patterns:
- Get match by id: `pk=match, sk={match_round_id}`
- Filter by region/type: LSI `pk=match, lsipk begins_with {region}#{type}#`
- Filter by server: GSI1 `gsi1pk=match, gsi1sk begins_with {serverName}`
- Recent matches: `pk=match, sk between {sklow} and {skhigh}`

### match log
Ingestion log for each match file.

| Key | Value |
|-----|-------|
| pk | `match` |
| sk | `log#{match_id_round}#{file_key}` |
| lsipk | `log#{file_key}#{match_id_round}` |

### stats#{player_guid}
Individual player stats per match.

| Key | Value |
|-----|-------|
| pk | `stats#{player_guid}` |
| sk | `{match_id}` |
| gsi1pk | `stats#{region}#{type}#{player_guid}` |
| gsi1sk | `{match_id}` |
| data | JSON string of player stats |
| win_loss_ind | `Win`/`Loss`/`Draw` |
| ExpirationTime | match_id + 2 years |

Access patterns:
- Stats by player by match: `pk=stats#{guid}, sk={match_id}`
- Stats by player by region/type: GSI1 `gsi1pk=stats#{region}#{type}#{guid}`

### statsall
All player stats for a match (bundled).

| Key | Value |
|-----|-------|
| pk | `statsall` |
| sk | `{match_id}` |
| gsi1pk | `statsall#{region}#{type}` |
| gsi1sk | `{match_id}` |
| data | JSON string of all player stats |

### wstats#{player_guid}
Weapon stats per player per match.

| Key | Value |
|-----|-------|
| pk | `wstats#{player_guid}` |
| sk | `{match_id}` |
| data | JSON string of weapon stats |
| ExpirationTime | match_id + 1 month |

### wstatsall
All weapon stats for a match (bundled).

| Key | Value |
|-----|-------|
| pk | `wstatsall` |
| sk | `{match_id}` |
| data | JSON string of all weapon stats |
| ExpirationTime | match_id + 3 months |

### gamelogs
Game event log per match round.

| Key | Value |
|-----|-------|
| pk | `gamelogs` |
| sk | `{match_id}{round}` (e.g. `16098173561`) |
| data | JSON string of gamelog events |

### player#{player_guid} — realname
Player identity/name record.

| Key | Value |
|-----|-------|
| pk | `player#{player_guid}` |
| sk | `realname` |
| gsi1pk | `realname` |
| gsi1sk | `realname#{real_name}` |
| data | real_name string |
| updated | ISO timestamp |
| gsi2pk | `event` (for new players) |
| gsi2sk | ISO timestamp (for new players) |
| eventtype | `New user added` (for new players) |
| eventdesc | alias (for new players) |

Access patterns:
- Get player name: `pk=player#{guid}, sk=realname`
- Search players by name: GSI1 `gsi1pk=realname, gsi1sk begins_with realname#{search_term}`

### player#{player_guid} — elo#{region}#{type}
Player ELO rating per region/type.

| Key | Value |
|-----|-------|
| pk | `player#{player_guid}` |
| sk | `elo#{region}#{type}` |
| gsi1pk | `leaderelo#{region}#{type}` |
| gsi1sk | ELO value zero-padded (e.g. `1400`) |
| data | ELO string |
| games | number of games |
| real_name | player name |

Access patterns:
- Get player ELO: `pk=player#{guid}, sk=elo#{region}#{type}`
- ELO leaderboard: GSI1 `gsi1pk=leaderelo#{region}#{type}` (descending)

### player#{player_guid} — aggstats#{region}#{type}
Aggregated player stats per region/type.

| Key | Value |
|-----|-------|
| pk | `player#{player_guid}` |
| sk | `aggstats#{region}#{type}` |
| gsi1pk | `leaderkdr#{region}#{type}` |
| gsi1sk | KDR value zero-padded |
| data | aggregated stats dict |
| games | number of games |
| real_name | player name |

Access patterns:
- KDR leaderboard: GSI1 `gsi1pk=leaderkdr#{region}#{type}`

### player#{player_guid} — aggwstats#{region}#{type}
Aggregated weapon stats per region/type.

| Key | Value |
|-----|-------|
| pk | `player#{player_guid}` |
| sk | `aggwstats#{region}#{type}` |
| gsi1pk | `leaderacc#{region}#{type}` |
| gsi1sk | accuracy value zero-padded |
| data | aggregated wstats dict |
| games | number of games |
| real_name | player name |

Access patterns:
- Accuracy leaderboard: GSI1 `gsi1pk=leaderacc#{region}#{type}`

### player#{player_guid} — achievement#{award_name}#{region}#{type}
Player achievement records (Longest Kill, MegaKill, Kills Per Game, Accuracy, HS Ratio, Caps per Game, Caps per Taken, Sharpshooter).

| Key | Value |
|-----|-------|
| pk | `player#{player_guid}` |
| sk | `achievement#{award_name}#{region}#{type}` |
| lsipk | `achievement#{ISO_timestamp}` |
| gsi1pk | `leader#{award_name}#{region}#{type}` |
| gsi1sk | value zero-padded |
| real_name | player name |
| match_id | match where achieved |
| gsi2pk | `event` (if player has > 40 games) |
| gsi2sk | ISO timestamp |
| eventtype | `New player achievement` |
| eventdesc | `{award}#{value}#{region}#{type}#{name}` |

Access patterns:
- Achievement leaderboard: GSI1 `gsi1pk=leader#{award}#{region}#{type}`
- Recent achievements: GSI2 `gsi2pk=event`

### player — playerinfo#{player_guid}
Legacy player info record (used for aggregated stat updates).

| Key | Value |
|-----|-------|
| pk | `player` |
| sk | `playerinfo#{player_guid}` |

### eloprogress#{player_guid}
ELO change history per match.

| Key | Value |
|-----|-------|
| pk | `eloprogress#{player_guid}` |
| sk | `{region}#{type}#{match_id}` |
| data | elo delta (integer) |
| gsi1pk | `eloprogressmatch` |
| gsi1sk | `{match_id}` |
| real_name | player name |
| elo | current ELO after match |
| performance_score | score in match |
| ExpirationTime | match_id + 3 months |

Access patterns:
- Player ELO history: `pk=eloprogress#{guid}, sk begins_with {region}#{type}#`
- ELO progress for a match: GSI1 `gsi1pk=eloprogressmatch, gsi1sk begins_with {match_id}`

### server
Server registration and last activity.

| Key | Value |
|-----|-------|
| pk | `server` |
| sk | `{serverName}` |
| lsipk | `{region}#{date_time_human}` |
| data | serverinfo dict |
| submissions | counter (incremented) |
| region | server region |
| gsi2pk | `event` (for new servers) |
| gsi2sk | ISO timestamp |
| eventtype | `New server added` |
| eventdesc | `{region}#{serverName}` |

Access patterns:
- Get server: `pk=server, sk={serverName}`
- All servers: `pk=server`
- Servers by region: LSI `pk=server, lsipk begins_with {region}`
- Active servers by region: LSI `pk=server, lsipk between {region}#{date_low} and {region}#{date_high}`

### aliases
Player alias history.

| Key | Value |
|-----|-------|
| pk | `aliases` |
| sk | `{player_guid}#{alias}` |
| lsipk | `{match_id}#{player_guid}` |
| gsi1pk | `aliassearch2` |
| gsi1sk | `{alias}` |
| data | alias string |
| last_seen | ISO timestamp |
| real_name | player real name |

Access patterns:
- Aliases for player: `pk=aliases, sk begins_with {guid}#`
- Search by alias: GSI1 `gsi1pk=aliassearch2, gsi1sk begins_with {alias}`
- Recent aliases: LSI `pk=aliases, lsipk` (descending)

### group
Match group (tournament/gather/monthly).

| Key | Value |
|-----|-------|
| pk | `group` |
| sk | `{group_name}#{timestamp}` |
| lsipk | `{region}#{type}#{group_name}#{timestamp}` |
| gsi1pk | `group` |
| gsi1sk | `{region}#{type}#{timestamp}` |
| data | JSON array of match IDs |
| submitter_ip | IP address |
| cached | `Yes` (after caching) |
| teams | team assignment string |
| games | number of games |
| finish_human | human-readable finish time |
| duration_nice | human-readable duration |

Access patterns:
- Groups by name: `pk=group, sk begins_with {group_name}`
- Groups by region/type: GSI1 `gsi1pk=group, gsi1sk begins_with {region}#{type}`
- Groups by region/type/name: LSI `pk=group, lsipk begins_with {region}#{type}#{group_name}`

### groupcache#{stat_type}
Cached group statistics (stat_type = `stats` or `wstats`).

| Key | Value |
|-----|-------|
| pk | `groupcache#{stat_type}` (e.g. `groupcache#stats`) |
| sk | `{group_name}` |
| data | JSON string of cached stats |

### groupawards
Cached group awards from gamelog processing.

| Key | Value |
|-----|-------|
| pk | `groupawards` |
| sk | `{group_name}` |
| data | awards dict with real names |
| top_feuds | list of top feuds with real names |

### discordhook
Discord webhook configuration per match type.

| Key | Value |
|-----|-------|
| pk | `discordhook` |
| sk | `{region}#{type}#default` or `{region}#{type}#{server_name}` |
| discordhook | webhook URL |
| hookactive | `yes`/`no` |

### season
Season records for leaderboard resets.

| Key | Value |
|-----|-------|
| pk | `season` |
| sk | `{region}#{type}#{season_name}` (e.g. `na#6#season001`) |
| lsipk | `{region}#{type}#{date}` |
| season_name | e.g. `season001` |
| season_sequence | integer sequence number |
| player_number | count of players |
| metric_number | count of metrics |

Access patterns:
- Seasons by region/type: `pk=season, sk begins_with {region}#{type}`
- Seasons by date: LSI `pk=season, lsipk begins_with {region}#{type}#`

### maps#{player_guid}
Per-player per-map win/loss statistics.

| Key | Value |
|-----|-------|
| pk | `maps#{player_guid}` |
| sk | `{region}#{type}#{map_name}` |
| gsi1pk | `maps` |
| gsi1sk | `{region}#{type}#all` |
| games | count |
| wins | count |
| losses | count |
| draws | count |
| total_duration | seconds |
| real_name | player name |

Access patterns:
- Player map stats: `pk=maps#{guid}, sk begins_with {region}#{type}`
- All player map stats: GSI1 `gsi1pk=maps, gsi1sk begins_with {region}#{type}`

### predictions
User prediction session tracking.

| Key | Value |
|-----|-------|
| pk | `predictions` |
| sk | `{session_id}` |
| session_correct | running count of correct predictions |
| session_guesses | running count of guesses |
| session_error_dist | cumulative error distance |
| session_total_dist | cumulative total distance |

### prediction_result
Individual prediction records.

| Key | Value |
|-----|-------|
| pk | `prediction_result` |
| sk | `{group_sk}#{session_id}` |
| session_correct | 0 or 1 |

### session_token
Discord OAuth2 session tokens.

| Key | Value |
|-----|-------|
| pk | `session_token` |
| sk | `{token_string}` |
| discord_id | Discord user ID |
| admin_ind | `Y`/`N` |
| ExpirationTime | Unix timestamp (30 days) |

### admintask
Admin task management.

| Key | Value |
|-----|-------|
| pk | `admintask` |
| sk | `{task_id}` |
| name | task name |
| description | task description |
| approval_status | status string |
| createdAt | timestamp |
| createdBy | creator |

## Cross-Cutting Patterns

### Event feed (GSI2)
Multiple entity types write to GSI2 for the `/events/{limit}` API:

| gsi2pk | gsi2sk | eventtype |
|--------|--------|-----------|
| `event` | ISO timestamp | `New user added`, `New server added`, `New player achievement`, `New monthly group` |

### Leaderboards (GSI1)
Multiple entities write leaderboard entries into GSI1, queried descending:

- `leaderelo#{region}#{type}` — from player ELO records
- `leaderkdr#{region}#{type}` — from aggregated stats
- `leaderacc#{region}#{type}` — from aggregated wstats
- `leader#{award_name}#{region}#{type}` — from achievement records

Seasonal archives prefix with `{season_name}#` (e.g. `season001#leaderelo#na#6`).
