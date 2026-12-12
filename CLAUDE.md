# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Serverless AWS data pipeline and REST API for collecting and exposing Return to Castle Wolfenstein (RTCW) competitive match statistics from the RTCWPro mod. Live API: `rtcwproapi.donkanator.com`.

Lambda handlers have `if __name__ == "__main__":` blocks for local invocation with hardcoded table names.

## Architecture

### Data Flow (Pipeline)

1. **Ingestion**: Game servers POST base64-encoded match JSON to `/submit`
2. **save_payload** (`lambdas/pipeline/`) validates and stores raw JSON in S3 under `intake/`
3. **read_match** (`lambdas/storage/`) triggers on S3 event via SQS, parses match JSON, writes to DynamoDB, starts Step Functions
4. **Post-processing** (`lambdas/postprocessing/`) runs as parallel Step Function branches after round 2: ELO calculation, stats summary, gamelog awards, Discord notifications
5. **Periodical jobs** (`lambdas/periodical/`) run on EventBridge cron: monthly auto-grouping, quarterly season creation

### Delivery/Consumer exposed API layer

- **retriever** (`lambdas/delivery/retriever/retriever.py`) — single handler for all GET endpoints (50+ routes), routed by `event["resource"]` with if/elif branching
- **delivery_writer** (`lambdas/delivery/delivery_writer/`) — POST endpoints (group creation, predictions)
- **server_query** (`lambdas/delivery/server_query/`) — server-to-API communication
- **discord_auth** (`lambdas/delivery/discord_auth/`) — Discord OAuth2 for admin panel

### Task Funnel

- **group_cacher** (`lambdas/tasks/group_cacher/`) — computes and caches group statistics via Step Functions
- **group_genai_reporter** (`lambdas/tasks/group_genai_reporter/`) — generates AI match reports using AWS Bedrock

### Infrastructure (CDK)

`app.py` is the entry point, wiring 14 CDK stacks defined in `stacks/`. Key stacks:
- `database.py` — single DynamoDB table
- `storage.py` — S3 bucket, SQS queues, SNS topics
- `delivery.py` — all API Gateway route definitions
- `postprocess.py` — Step Functions for post-match processing
- `api.py` — API Gateway + save_payload Lambda

`stacks/settings.py` (gitignored) contains AWS config: certificate ARN, API key, region (`us-east-1`), DNS settings, Bedrock prompt ID.

### DynamoDB Single-Table Design

One table with `pk`/`sk` keys, two GSIs (`gsi1`, `gsi2`), one LSI (`lsi`), and TTL (`ExpirationTime`).

Entity types distinguished by pk prefix: `match`, `statsall`, `wstatsall`, `server`, `player#<guid>`, `discordhook`, etc.

### Key Domain Concept

Matches and gamelogs use `{match_round_id}` (includes round number suffix, e.g., `16098173561` = match `1609817356` round `1`). Stats and wstats use `{match_id}` (no round suffix).

### Lambda Patterns

- All handlers follow `handler(event, context)` signature
- `if __name__ == "__main__":` blocks for local testing with hardcoded DynamoDB table names
- Table name comes from `os.environ['RTCWPROSTATS_TABLE_NAME']` in Lambda runtime
- Gamelog awards use a strategy pattern: `AwardClass` base in `lambdas/postprocessing/gamelog/gamelog_process/award_class.py` with subclasses per award type
- Discord notifications are sent via webhooks stored in DynamoDB, triggered through a custom EventBridge bus


### Business domain knowlegde (game and competition rules)

#### Total games
- lowest unit of game is a round. It can be number 1 or 2
- each match is 2 rounds - offense and defense
- 3 or 4 matches make a group aka "gather" where winner is determined by how many matches they won
- any group containing outside of 3 or 4 matches is likely invalid

#### Single match rules
- if defense in round 1 holds the clock, it's called full hold and round 2 time is set for default round time limit
- if defense in round 1 fails, then the time to beat is set to a lower value
- teams switch roles between defense and offence between round
- if the offense team beats the clock, they get a point
- if the offense team fails to beat the default time, it's full-hold and both teams get a point
- if the offense team fails to beat the set lock, the other team gets the point

#### Maps
- maps or levels are selected before the game starts
- first map is played for 2 matches, and second map is played for 1 or 2 matches

#### Edge cases
- if one team secured 3 points, last match may be abandoned
- if one team secured 2 points and defended round 1, last 1.5 matches may be abandoned
- anything can go wrong - game crashes, aborts, etc., which can lead to incomplete gathers

