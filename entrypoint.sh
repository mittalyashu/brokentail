#!/bin/sh
set -e

# Build argument list from GitHub Action inputs (exported as env vars INPUT_*)
ARGS=""

# recurse (boolean)
case "${INPUT_RECURSE:-true}" in
  true|True|TRUE|1|yes|y) ARGS="$ARGS --recurse=true" ;;
  false|False|FALSE|0|no|n) ARGS="$ARGS --recurse=false" ;;
  *) ARGS="$ARGS --recurse=${INPUT_RECURSE}" ;;
esac

# simple pass-through options
[ -n "${INPUT_TIMEOUT:-}" ] && ARGS="$ARGS --timeout=${INPUT_TIMEOUT}"
[ -n "${INPUT_CONCURRENCY:-}" ] && ARGS="$ARGS --concurrency=${INPUT_CONCURRENCY}"
[ -n "${INPUT_USER_AGENT:-}" ] && ARGS="$ARGS --user-agent=${INPUT_USER_AGENT}"
[ -n "${INPUT_RETRIES:-}" ] && ARGS="$ARGS --retries=${INPUT_RETRIES}"
[ -n "${INPUT_RETRY_WAIT:-}" ] && ARGS="$ARGS --retry-wait=${INPUT_RETRY_WAIT}"

# skip patterns: accept comma- or newline-separated list
if [ -n "${INPUT_SKIP:-}" ]; then
  SKIP_ARGS=""
  OLDIFS="$IFS"
  IFS='
'
  for line in $(printf %s "${INPUT_SKIP}" | tr ',' '\n'); do
    # trim leading/trailing whitespace
    trimmed=$(echo "$line" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
    [ -z "$trimmed" ] && continue
    SKIP_ARGS="$SKIP_ARGS --skip=$trimmed"
  done
  IFS="$OLDIFS"
  ARGS="$ARGS$SKIP_ARGS"
fi

# required start url
if [ -z "${INPUT_START_URL:-}" ]; then
  echo "Error: input 'start-url' is required (env: INPUT_START_URL)." >&2
  exit 2
fi

# Execute the checker
exec /usr/local/bin/brokentail $ARGS "${INPUT_START_URL}" 
