#!/usr/bin/env bash
# Operational serving layer: Lakebase project, synced review queue, the app, and the decision write-back loop.
#   1. Lakebase project (Postgres, autoscaling, scale-to-zero)
#   2. Synced table: UC Delta intel.quote_review_queue -> Postgres intel_serving.quote_review_queue (TRIGGERED, CDF-based)
#   3. Databricks App with least-privilege resources (warehouse, Genie space, Lakebase database)
#   4. Postgres grants for the app's service principal (read the queue; it owns its own `pricing` schema)
#   5. Lakehouse Sync: Postgres `pricing` schema -> UC intel (SCD2 history of every analyst decision)
#   6. UC grants for the app's service principal (gold + intel only; no bronze/silver, no PII)
#
# Usage: scripts/setup_serving.sh <profile> [catalog]
set -euo pipefail
P=${1:?profile}; CAT=${2:-relocation_demo}
PROJECT=northstar-pricing; BRANCH=projects/$PROJECT/branches/production
DB=$BRANCH/databases/databricks-postgres; EP=$BRANCH/endpoints/primary
APP=northstar-quote-review
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PY=${PY:-$ROOT/.venv/bin/python}
q() { "$PY" "$ROOT/scripts/sql.py" --profile "$P" "$1"; }

echo "== 1. Lakebase project"
databricks postgres get-project projects/$PROJECT -p "$P" >/dev/null 2>&1 \
  || databricks postgres create-project $PROJECT --json '{"spec": {"display_name": "Northstar Pricing Ops"}}' -p "$P" >/dev/null

echo "== 2. Synced table (review queue -> Postgres)"
if ! databricks postgres get-synced-table "synced_tables/$CAT.intel_serving.quote_review_queue" -p "$P" >/dev/null 2>&1; then
  q "CREATE SCHEMA IF NOT EXISTS $CAT.intel_serving COMMENT 'Synced tables served from Lakebase Postgres to the pricing app.'"
  databricks postgres create-synced-table "$CAT.intel_serving.quote_review_queue" -p "$P" --json "{
    \"spec\": {
      \"source_table_full_name\": \"$CAT.intel.quote_review_queue\",
      \"primary_key_columns\": [\"quote_id\"],
      \"scheduling_policy\": \"TRIGGERED\",
      \"branch\": \"$BRANCH\",
      \"postgres_database\": \"databricks_postgres\",
      \"create_database_objects_if_missing\": true,
      \"new_pipeline_spec\": {\"storage_catalog\": \"$CAT\", \"storage_schema\": \"intel_serving\"}
    }}" >/dev/null
fi
databricks postgres get-synced-table "synced_tables/$CAT.intel_serving.quote_review_queue" -p "$P" -o json | jq -c '{state: .status.detailed_state, msg: .status.message}'

echo "== 3. App"
WH=$(databricks warehouses list -p "$P" -o json | jq -r '.[] | select(.name=="Serverless Starter Warehouse") | .id')
SPACE=$(cat "$ROOT/.state/genie_space_id")
databricks apps get $APP -p "$P" >/dev/null 2>&1 || databricks apps create $APP --description "Northstar pricing team: review under-quoted moves before they run" -p "$P" >/dev/null
cat > /tmp/$APP-resources.json <<JSON
{"update_mask": "resources", "app": {"resources": [
  {"name": "sql-warehouse", "sql_warehouse": {"id": "$WH", "permission": "CAN_USE"}},
  {"name": "genie-space", "genie_space": {"name": "Northstar Pricing Analyst", "space_id": "$SPACE", "permission": "CAN_RUN"}},
  {"name": "postgres", "postgres": {"branch": "$BRANCH", "database": "$DB", "permission": "CAN_CONNECT_AND_CREATE"}}
]}}
JSON
databricks apps create-update $APP --json @/tmp/$APP-resources.json -p "$P" >/dev/null
SP=$(databricks apps get $APP -p "$P" -o json | jq -r .service_principal_client_id)
echo "app service principal: $SP"

echo "== 4. Postgres grants for the app (read-only on synced queue)"
"$PY" "$ROOT/scripts/pg.py" --profile "$P" --endpoint "$EP" \
  "GRANT USAGE ON SCHEMA intel_serving TO \"$SP\"" \
  "GRANT SELECT ON ALL TABLES IN SCHEMA intel_serving TO \"$SP\"" \
  "ALTER DEFAULT PRIVILEGES IN SCHEMA intel_serving GRANT SELECT ON TABLES TO \"$SP\""

echo "== 5. UC grants for the app (least privilege: gold + intel, nothing with PII)"
for stmt in \
  "GRANT USE CATALOG ON CATALOG $CAT TO \`$SP\`" \
  "GRANT USE SCHEMA ON SCHEMA $CAT.moves TO \`$SP\`" \
  "GRANT SELECT ON TABLE $CAT.moves.gold_branch_weekly TO \`$SP\`" \
  "GRANT SELECT ON TABLE $CAT.moves.gold_move_economics TO \`$SP\`" \
  "GRANT USE SCHEMA ON SCHEMA $CAT.intel TO \`$SP\`" \
  "GRANT SELECT ON SCHEMA $CAT.intel TO \`$SP\`" \
  "GRANT USE SCHEMA ON SCHEMA $CAT.governance TO \`$SP\`" \
  "GRANT EXECUTE ON FUNCTION $CAT.governance.region_filter TO \`$SP\`" \
  "GRANT SELECT ON TABLE $CAT.governance.region_access TO \`$SP\`" \
  "INSERT INTO $CAT.governance.region_access SELECT '$SP', '*' WHERE NOT EXISTS (SELECT 1 FROM $CAT.governance.region_access WHERE principal = '$SP')"; do
  q "$stmt" >/dev/null
done

echo "== 6. Deploy app source"
databricks sync "$ROOT/app" "/Workspace/Users/$(databricks current-user me -p "$P" -o json | jq -r .userName)/apps/$APP" -p "$P" --full >/dev/null
databricks apps deploy $APP --source-code-path "/Workspace/Users/$(databricks current-user me -p "$P" -o json | jq -r .userName)/apps/$APP" -p "$P" -o json | jq -c '{status: .status.state, msg: .status.message}'
databricks apps get $APP -p "$P" -o json | jq -r '"app url: " + .url'
