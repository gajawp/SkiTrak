#!/usr/bin/env bash
# List or terminate the SkiTrak fleet.
#
#   ./teardown.sh --list      # show what is running and what it is costing
#   ./teardown.sh             # terminate, after typed confirmation
#
# Running instances are the entire lab bill. Terminate as soon as a run finishes:
# when a Learner Lab session ends the instances are only STOPPED, and stopped
# instances keep billing their EBS volumes.

set -euo pipefail

TAG_KEY="${SKITRAK_TAG_KEY:-Project}"
TAG_VALUE="${SKITRAK_TAG_VALUE:-SkiTrak}"
LIST_ONLY=0
ASSUME_YES=0

while [ $# -gt 0 ]; do
    case "$1" in
        --list) LIST_ONLY=1; shift ;;
        --yes)  ASSUME_YES=1; shift ;;
        --tag)  TAG_VALUE="$2"; shift 2 ;;
        *) echo "Unknown argument: $1" >&2; exit 1 ;;
    esac
done

command -v aws >/dev/null || { echo "The AWS CLI is not installed." >&2; exit 1; }
if ! aws sts get-caller-identity >/dev/null 2>&1; then
    echo "No usable AWS credentials. Refresh them from the Learner Lab." >&2
    exit 1
fi

read -r -d '' QUERY <<'JMESPATH' || true
Reservations[].Instances[].{
  Id:InstanceId,
  Type:InstanceType,
  State:State.Name,
  Launched:LaunchTime,
  Private:PrivateIpAddress,
  Public:PublicIpAddress,
  Role:Tags[?Key=='Role']|[0].Value
}
JMESPATH

# macOS ships bash 3.2, which has no mapfile; read the rows into an array by hand.
INSTANCES=()
while IFS= read -r line; do
    [ -n "$line" ] && INSTANCES+=("$line")
done < <(
    aws ec2 describe-instances \
        --filters "Name=tag:${TAG_KEY},Values=${TAG_VALUE}" \
                  "Name=instance-state-name,Values=pending,running,stopping,stopped" \
        --query "$QUERY" --output json | jq -r '.[] | @base64'
)

if [ "${#INSTANCES[@]}" -eq 0 ]; then
    echo "No instances tagged ${TAG_KEY}=${TAG_VALUE}. Nothing is billing."
    exit 0
fi

printf '\n%-21s %-14s %-10s %-12s %-16s %s\n' ID TYPE STATE ROLE PRIVATE UPTIME
IDS=()
TOTAL_HOURS=0
for row in "${INSTANCES[@]}"; do
    json="$(printf '%s' "$row" | base64 --decode)"
    id="$(jq -r '.Id' <<<"$json")"
    launched="$(jq -r '.Launched' <<<"$json")"
    # BSD date on macOS, GNU date on Linux. AWS reports UTC, and BSD date -j
    # parses in the local zone unless TZ says otherwise, which silently skews
    # the uptime by the local offset.
    if epoch="$(TZ=UTC date -j -f '%Y-%m-%dT%H:%M:%S' "${launched%%.*}" +%s 2>/dev/null)"; then :
    else epoch="$(date -d "$launched" +%s)"; fi
    hours="$(awk -v s="$(date -u +%s)" -v l="$epoch" 'BEGIN{printf "%.2f",(s-l)/3600}')"
    TOTAL_HOURS="$(awk -v a="$TOTAL_HOURS" -v b="$hours" 'BEGIN{printf "%.2f",a+b}')"
    printf '%-21s %-14s %-10s %-12s %-16s %sh\n' \
        "$id" \
        "$(jq -r '.Type' <<<"$json")" \
        "$(jq -r '.State' <<<"$json")" \
        "$(jq -r '.Role // "-"' <<<"$json")" \
        "$(jq -r '.Private // "-"' <<<"$json")" \
        "$hours"
    IDS+=("$id")
done
printf '\n%d instance(s), %s instance-hours accumulated.\n' "${#IDS[@]}" "$TOTAL_HOURS"

if [ "$LIST_ONLY" -eq 1 ]; then exit 0; fi

if [ "$ASSUME_YES" -ne 1 ]; then
    printf '\nThis permanently terminates the instances above. Root volumes and any\n'
    printf 'data on them are destroyed. Type TERMINATE to continue: '
    read -r answer
    [ "$answer" = "TERMINATE" ] || { echo "Cancelled. Nothing was changed."; exit 1; }
fi

aws ec2 terminate-instances --instance-ids "${IDS[@]}" \
    --query 'TerminatingInstances[].{Id:InstanceId,State:CurrentState.Name}' --output table

echo "Termination requested. Confirm with: $0 --list"
