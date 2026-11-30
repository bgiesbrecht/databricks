#!/usr/bin/env bash
# Blocks commits that leak customer/agency identifiers, workspace hosts, IDs or credentials.
# Scoped to this project's folder, so it also works when the project lives inside a larger repo.
# Runs on staged files as a pre-commit hook; run with --all to scan every tracked file in the project.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" == "--all" ]]; then files=$(git ls-files .); else files=$(git diff --cached --name-only --diff-filter=ACM --relative -- .); fi
[[ -z "$files" ]] && exit 0
pattern='brice|giesbrecht|transcom|ustranscom|\bppa\b|ppa_|_ppa|\bpcs\b|\bdod\b|household goods program|personal property|fevm-|cloud\.databricks\.com|databricksapps\.com|7474657591654065|dapi[0-9a-f]{20,}|@databricks\.com|ep-[a-z]+-[a-z]+-[a-z0-9]{8}'
hits=$(echo "$files" | grep -v 'scripts/scrub_check.sh$' | xargs grep -n -i -E "$pattern" 2>/dev/null || true)
if [[ -n "$hits" ]]; then
  echo "scrub_check: blocked. Remove these before committing:" >&2
  echo "$hits" | cut -c1-220 >&2
  exit 1
fi
echo "scrub_check: clean ($(echo "$files" | wc -l | tr -d ' ') files)"
