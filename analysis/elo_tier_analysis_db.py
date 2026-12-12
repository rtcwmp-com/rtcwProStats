import json
import sys
import boto3
from boto3.dynamodb.conditions import Key, Attr
from botocore.exceptions import ClientError
import csv
import decimal
import datetime
import logging
from collections import defaultdict

TABLE_NAME = "rtcwprostats-database-DDBTable2F2A2F95-1BCIOU7IE3DSE"
REGION = sys.argv[1] if len(sys.argv) > 1 else "na"
GAME_TYPE = sys.argv[2] if len(sys.argv) > 2 else "6"
MATCH_LIMIT = 400
ELO_MIN = 1700
MIN_GAMES = 50
IGNORED_PLAYERS = {"parcher"}

TIERS = [
    ("Elite", 1900, float("inf")),
    ("A", 1870, 1899),
    ("B", 1840, 1869),
    ("C", 1800, 1839),
    ("D", ELO_MIN, 1799),
]

logging.basicConfig(format='%(name)s:%(levelname)s:%(message)s')
logger = logging.getLogger("elo_tier_db")
logger.setLevel(logging.INFO)

dynamodb = boto3.resource('dynamodb')
ddb_table = dynamodb.Table(TABLE_NAME)


class DecimalEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, decimal.Decimal):
            return float(o)
        return super().default(o)


def get_tier(elo):
    for name, low, high in TIERS:
        if low <= elo <= high:
            return name
    return None


def parse_time_limit(time_str):
    """Convert time_limit 'MM:SS' to seconds."""
    try:
        parts = str(time_str).split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except (ValueError, IndexError):
        return 0


def get_matches_by_type(region, game_type, limit):
    """Query matches using LSI with lsipk begins_with region#type#, descending.
    Only returns round 2 records (sk ending with '2')."""
    match_type = f"{region}#{game_type}#"
    all_items = []
    last_key = None
    fetched = 0

    while len(all_items) < limit:
        query_params = {
            "IndexName": "lsi",
            "KeyConditionExpression": Key("pk").eq("match") & Key("lsipk").begins_with(match_type),
            "ProjectionExpression": "#data_value, lsipk, sk",
            "ExpressionAttributeNames": {"#data_value": "data"},
            "ScanIndexForward": False,
            "Limit": 200,
        }
        if last_key:
            query_params["ExclusiveStartKey"] = last_key

        response = ddb_table.query(**query_params)
        items = response.get("Items", [])
        fetched += len(items)
        for item in items:
            if item["sk"].endswith("2"):
                all_items.append(item)
                if len(all_items) >= limit:
                    break

        last_key = response.get("LastEvaluatedKey")
        if not last_key or not items:
            break

    logger.info(f"Scanned {fetched} records, kept {len(all_items)} round 2 records")
    return all_items


def get_elo_leaders(region, game_type, limit):
    """Query ELO leaderboard using gsi1."""
    pk = f"leaderelo#{region}#{game_type}"
    projection = "pk, gsi1sk, real_name, match_id, games"

    all_items = []
    last_key = None

    while len(all_items) < limit:
        query_params = {
            "IndexName": "gsi1",
            "KeyConditionExpression": Key("gsi1pk").eq(pk),
            "ProjectionExpression": projection,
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


def get_stats_batch(match_ids):
    """Batch get statsall and wstatsall for a list of match_ids."""
    results = {}

    # batch_get_item supports max 100 keys per call
    # Each match needs statsall + wstatsall = 2 keys, so 50 matches per batch
    batch_size = 50
    for i in range(0, len(match_ids), batch_size):
        batch = match_ids[i:i + batch_size]
        item_list = []
        for mid in batch:
            item_list.append({"pk": "statsall", "sk": mid})
            item_list.append({"pk": "wstatsall", "sk": mid})

        try:
            response = dynamodb.batch_get_item(
                RequestItems={ddb_table.name: {"Keys": item_list}}
            )
            for item in response["Responses"][ddb_table.name]:
                pk = item["pk"]
                sk = item["sk"]
                if sk not in results:
                    results[sk] = {}
                results[sk][pk] = json.loads(item["data"], parse_float=decimal.Decimal)

            # Handle unprocessed keys
            unprocessed = response.get("UnprocessedKeys", {})
            while unprocessed.get(ddb_table.name):
                logger.info(f"Retrying {len(unprocessed[ddb_table.name]['Keys'])} unprocessed keys")
                response = dynamodb.batch_get_item(RequestItems=unprocessed)
                for item in response["Responses"][ddb_table.name]:
                    pk = item["pk"]
                    sk = item["sk"]
                    if sk not in results:
                        results[sk] = {}
                    results[sk][pk] = json.loads(item["data"], parse_float=decimal.Decimal)
                unprocessed = response.get("UnprocessedKeys", {})

        except ClientError as e:
            logger.error(f"Batch get error: {e.response['Error']['Message']}")

        if i + batch_size < len(match_ids):
            logger.info(f"  Fetched stats for {min(i + batch_size, len(match_ids))}/{len(match_ids)} matches")

    return results


def main():
    print(f"Querying DynamoDB directly for {REGION} {GAME_TYPE}v{GAME_TYPE} matches...")

    # Step 1: Get round 2 match records from DynamoDB
    match_items = get_matches_by_type(REGION, GAME_TYPE, MATCH_LIMIT)
    print(f"Retrieved {len(match_items)} round 2 records")

    # Extract match_ids and parse time_limit for approximate match time
    match_ids = []
    match_times = {}  # match_id -> approx match time in seconds
    for item in match_items:
        match_round_id = item["sk"]
        match_id = match_round_id[:-1]
        if match_id not in match_times:
            match_data = json.loads(item["data"])
            time_limit_str = match_data.get("time_limit", "0:00")
            time_limit_sec = parse_time_limit(time_limit_str)
            approx_time = time_limit_sec * 1.75
            match_times[match_id] = approx_time
            match_ids.append(match_id)
    print(f"Found {len(match_ids)} unique matches (limit {MATCH_LIMIT})")
    valid_times = [t for t in match_times.values() if t > 0]
    if valid_times:
        print(f"Avg approx match time: {sum(valid_times)/len(valid_times)/60:.1f} min")

    # Step 2: Get ELO leaderboard
    print("Fetching ELO leaderboard from DynamoDB...")
    elo_items = get_elo_leaders(REGION, GAME_TYPE, 200)
    elo_lookup = {}
    for item in elo_items:
        guid = item["pk"].split("#")[1]
        elo = float(item["gsi1sk"])
        alias = item.get("real_name", "")
        elo_lookup[guid] = {"elo": elo, "alias": alias}
    print(f"Leaderboard: {len(elo_lookup)} players")

    # Step 3: Batch get stats for all matches
    print(f"Fetching stats for {len(match_ids)} matches in batches...")
    stats_data = get_stats_batch(match_ids)
    print(f"Got stats for {len(stats_data)} matches")

    # Step 4: Aggregate player stats
    players = defaultdict(lambda: {
        "kills": 0, "deaths": 0,
        "damage_given": 0, "damage_received": 0,
        "headshots": 0, "hits": 0, "shots": 0,
        "games": 0, "total_time_sec": 0, "alias": "",
    })

    for match_id in match_ids:
        if match_id not in stats_data:
            continue
        match_stats = stats_data[match_id]
        statsall = match_stats.get("statsall", [])
        approx_time = match_times.get(match_id, 0)

        for player_entry in statsall:
            for guid, info in player_entry.items():
                cats = info.get("categories", {})
                p = players[guid]
                p["kills"] += int(cats.get("kills", 0))
                p["deaths"] += int(cats.get("deaths", 0))
                p["damage_given"] += int(cats.get("damagegiven", 0))
                p["damage_received"] += int(cats.get("damagereceived", 0))
                p["hits"] += int(cats.get("hits", 0))
                p["shots"] += int(cats.get("shots", 0))
                p["headshots"] += int(cats.get("headshots", 0))
                p["games"] += 1
                p["total_time_sec"] += approx_time
                if info.get("alias"):
                    p["alias"] = info["alias"]

    for guid, info in elo_lookup.items():
        if guid in players:
            if not players[guid].get("alias"):
                players[guid]["alias"] = info["alias"]

    # Step 5: Build results
    results = []
    for guid, p in players.items():
        alias = p.get("alias", "") or guid[:8]
        elo = elo_lookup.get(guid, {}).get("elo", 0)
        if elo < ELO_MIN:
            continue
        if p["games"] < MIN_GAMES:
            continue
        if alias.lower() in {name.lower() for name in IGNORED_PLAYERS}:
            continue
        tier = get_tier(elo)
        if not tier:
            continue

        kdr = p["kills"] / p["deaths"] if p["deaths"] > 0 else 0
        dmg_ratio = p["damage_given"] / p["damage_received"] if p["damage_received"] > 0 else 0
        hs_ratio = p["headshots"] / p["hits"] if p["hits"] > 0 else 0
        accuracy = p["hits"] / p["shots"] if p["shots"] > 0 else 0
        total_minutes = p["total_time_sec"] / 60
        dmg_per_min = p["damage_given"] / total_minutes if total_minutes > 0 else 0

        results.append({
            "player": alias,
            "guid": guid,
            "elo": elo,
            "tier": tier,
            "games": p["games"],
            "kills": p["kills"],
            "deaths": p["deaths"],
            "kdr": round(kdr, 2),
            "dmg_ratio": round(dmg_ratio, 2),
            "hs_ratio": round(hs_ratio * 100, 1),
            "accuracy": round(accuracy * 100, 1),
            "dmg_per_min": round(dmg_per_min, 1),
        })

    tier_order = {name: i for i, (name, _, _) in enumerate(TIERS)}
    results.sort(key=lambda x: (tier_order.get(x["tier"], 99), -x["kdr"]))

    # Step 6: Print results
    print(f"\n{'='*105}")
    print(f"NA 6v6 ELO Tier Analysis - Last {len(match_ids)} Matches (ELO >= {ELO_MIN})")
    print(f"{'='*105}")
    print(f"{'#':<3} {'Player':<20} {'ELO':<6} {'Tier':<7} {'Games':<6} {'KDR':<6} {'Dmg R':<7} {'HS%':<7} {'Acc%':<7} {'Dmg/m':<7}")
    print("-" * 105)

    current_tier = None
    for i, r in enumerate(results, 1):
        if r["tier"] != current_tier:
            current_tier = r["tier"]
            print(f"    --- {current_tier} ---")
        print(f"{i:<3} {r['player']:<20} {r['elo']:<6} {r['tier']:<7} {r['games']:<6} {r['kdr']:<6} {r['dmg_ratio']:<7} {r['hs_ratio']:<7} {r['accuracy']:<7} {r['dmg_per_min']:<7}")

    # Step 7: Save results
    with open("analysis/elo_tier_results_db.json", "w") as f:
        json.dump({"results": results, "raw_match_ids": match_ids}, f, indent=2, cls=DecimalEncoder)
    print(f"\nResults saved to analysis/elo_tier_results_db.json")

    with open("analysis/elo_tier_results_db.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["player", "guid", "elo", "tier", "games", "kills", "deaths", "kdr", "dmg_ratio", "hs_ratio", "accuracy", "dmg_per_min"])
        writer.writeheader()
        writer.writerows(results)
    print(f"Results saved to analysis/elo_tier_results_db.csv")


if __name__ == "__main__":
    main()
