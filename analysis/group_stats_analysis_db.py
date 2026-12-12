import json
import sys
import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError
import csv
import decimal
import logging
from collections import defaultdict

TABLE_NAME = "rtcwprostats-database-DDBTable2F2A2F95-1BCIOU7IE3DSE"
REGION = sys.argv[1] if len(sys.argv) > 1 else "na"
GAME_TYPE = sys.argv[2] if len(sys.argv) > 2 else "6"
GROUP_LIMIT = 100

logging.basicConfig(format='%(name)s:%(levelname)s:%(message)s')
logger = logging.getLogger("group_stats")
logger.setLevel(logging.INFO)

dynamodb = boto3.resource('dynamodb')
ddb_table = dynamodb.Table(TABLE_NAME)


class DecimalEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, decimal.Decimal):
            return float(o)
        return super().default(o)


def get_groups(region, game_type, limit):
    """Query groups from gsi1, descending by gsi1sk."""
    all_items = []
    last_key = None
    begins_with = f"{region}#{game_type}"

    while len(all_items) < limit:
        query_params = {
            "IndexName": "gsi1",
            "KeyConditionExpression": Key("gsi1pk").eq("group") & Key("gsi1sk").begins_with(begins_with),
            "ProjectionExpression": "sk, gsi1sk, lsipk, games, cached",
            "ScanIndexForward": False,
            "Limit": min(limit - len(all_items), 100),
        }
        if last_key:
            query_params["ExclusiveStartKey"] = last_key

        response = ddb_table.query(**query_params)
        items = response.get("Items", [])
        all_items.extend(items)

        last_key = response.get("LastEvaluatedKey")
        if not last_key or not items:
            break

    return all_items


def get_group_cache(group_name):
    """Get groupcache#stats by group name."""
    try:
        response = ddb_table.get_item(Key={"pk": "groupcache#stats", "sk": group_name})
        if "Item" in response:
            return json.loads(response["Item"]["data"], parse_float=decimal.Decimal)
    except ClientError as e:
        logger.error(f"Error fetching cache for {group_name}: {e.response['Error']['Message']}")
    return None


def main():
    print(f"Querying groups for {REGION} {GAME_TYPE}v{GAME_TYPE}...")
    groups = get_groups(REGION, GAME_TYPE, GROUP_LIMIT)
    print(f"Retrieved {len(groups)} groups")

    groups_output = []
    caches_output = {}
    total_matches = 0
    total_duration_sec = 0
    groups_with_cache = 0

    for i, group in enumerate(groups):
        lsipk = group.get("lsipk", "")
        parts = lsipk.split("#")
        if len(parts) < 3:
            continue
        group_name = parts[2]
        games = int(group.get("games", 0))
        cached = group.get("cached", "No")

        if games not in (3, 4):
            print(f"  [{i+1}] {group_name:<50} games={games} SKIPPED (not 3 or 4)")
            continue

        group_record = {
            "group_name": group_name,
            "sk": group.get("sk", ""),
            "gsi1sk": group.get("gsi1sk", ""),
            "lsipk": lsipk,
            "games": games,
            "cached": cached,
        }
        groups_output.append(group_record)

        cache = get_group_cache(group_name)
        if cache:
            groups_with_cache += 1
            caches_output[group_name] = cache
            match_summary = cache.get("match_summary", {})
            duration = int(match_summary.get("duration", 0))
            cache_games = int(match_summary.get("games", games))
            total_matches += cache_games
            total_duration_sec += duration

            print(f"  [{i+1}] {group_name:<50} games={cache_games} duration={match_summary.get('duration_nice','?')} cached={cached}")
        else:
            print(f"  [{i+1}] {group_name:<50} games={games} NO CACHE cached={cached}")

    # Save groups list
    with open(f"analysis/groups-{REGION}-{GAME_TYPE}.json", "w") as f:
        json.dump(groups_output, f, indent=2, cls=DecimalEncoder)
    print(f"\nSaved {len(groups_output)} groups to analysis/groups-{REGION}-{GAME_TYPE}.json")

    # Save group caches
    with open(f"analysis/groupcache-{REGION}-{GAME_TYPE}.json", "w") as f:
        json.dump(caches_output, f, indent=2, cls=DecimalEncoder)
    print(f"Saved {len(caches_output)} group caches to analysis/groupcache-{REGION}-{GAME_TYPE}.json")

    print(f"\nSummary:")
    print(f"  Groups queried: {len(groups)}")
    print(f"  Groups with cache: {groups_with_cache}")
    print(f"  Total matches: {total_matches}")
    if total_duration_sec > 0:
        print(f"  Total play time: {total_duration_sec // 3600}h {(total_duration_sec % 3600) // 60}m")

    # Step 2: Aggregate player stats across all group caches
    print(f"\nAggregating player stats across {len(caches_output)} groups...")

    players = defaultdict(lambda: {
        "kills": 0, "deaths": 0,
        "damage_given": 0, "damage_received": 0,
        "headshots": 0, "hits": 0, "shots": 0,
        "revives": 0, "suicides": 0,
        "games": 0, "groups": 0, "total_duration_sec": 0,
    })
    elo_lookup = {}

    for group_name, cache in caches_output.items():
        elos = cache.get("elos", {})
        for guid, elo_entry in elos.items():
            if isinstance(elo_entry, list) and len(elo_entry) >= 2:
                elo_lookup[guid] = {"real_name": elo_entry[0], "elo": float(elo_entry[1])}

        duration = int(cache.get("match_summary", {}).get("duration", 0))
        statsall = cache.get("statsall", [])

        guids_in_group = set()
        for player_entry in statsall:
            for guid, info in player_entry.items():
                cats = info.get("categories", {})
                p = players[guid]
                p["kills"] += int(cats.get("kills", 0))
                p["deaths"] += int(cats.get("deaths", 0))
                p["damage_given"] += int(cats.get("damagegiven", 0))
                p["damage_received"] += int(cats.get("damagereceived", 0))
                p["headshots"] += int(cats.get("headshots", 0))
                p["hits"] += int(cats.get("hits", 0))
                p["shots"] += int(cats.get("shots", 0))
                p["revives"] += int(cats.get("revives", 0))
                p["suicides"] += int(cats.get("suicides", 0))
                p["games"] += int(cats.get("games", 0))
                guids_in_group.add(guid)

        for guid in guids_in_group:
            players[guid]["groups"] += 1
            players[guid]["total_duration_sec"] += duration

    # Step 3: Build per-player summary rows
    rows = []
    for guid, p in players.items():
        elo_info = elo_lookup.get(guid, {})
        real_name = elo_info.get("real_name", guid[:8])
        elo = elo_info.get("elo", 0)

        kdr = p["kills"] / p["deaths"] if p["deaths"] > 0 else 0
        dmg_ratio = p["damage_given"] / p["damage_received"] if p["damage_received"] > 0 else 0
        hs_pct = (p["headshots"] / p["hits"] * 100) if p["hits"] > 0 else 0
        acc_pct = (p["hits"] / p["shots"] * 100) if p["shots"] > 0 else 0
        total_min = p["total_duration_sec"] / 60
        dmg_per_min = p["damage_given"] / total_min if total_min > 0 else 0
        kills_per_min = p["kills"] / total_min if total_min > 0 else 0
        revives_per_game = p["revives"] / p["games"] if p["games"] > 0 else 0

        rows.append({
            "player": real_name,
            "guid": guid,
            "elo": round(elo, 1),
            "groups": p["groups"],
            "games": p["games"],
            "kills": p["kills"],
            "deaths": p["deaths"],
            "kdr": round(kdr, 2),
            "damage_given": p["damage_given"],
            "damage_received": p["damage_received"],
            "dmg_ratio": round(dmg_ratio, 2),
            "headshots": p["headshots"],
            "hs_pct": round(hs_pct, 1),
            "accuracy": round(acc_pct, 1),
            "dmg_per_min": round(dmg_per_min, 1),
            "kills_per_min": round(kills_per_min, 2),
            "revives": p["revives"],
            "revives_per_game": round(revives_per_game, 1),
            "suicides": p["suicides"],
        })

    rows.sort(key=lambda x: (-x["elo"], -x["kdr"]))

    csv_path = f"analysis/group_player_summary-{REGION}-{GAME_TYPE}.csv"
    fieldnames = [
        "player", "guid", "elo", "groups", "games",
        "kills", "deaths", "kdr",
        "damage_given", "damage_received", "dmg_ratio",
        "headshots", "hs_pct", "accuracy",
        "dmg_per_min", "kills_per_min",
        "revives", "revives_per_game", "suicides",
    ]
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} player summaries to {csv_path}")


if __name__ == "__main__":
    main()
