#!/usr/bin/env bash
# Copy this service's OWN produced-event schema files into DEST,
# renamed to their PascalCase Glue name.
# notification-router produces 7 event types across 2 SNS topics.
set -euo pipefail

DEST="${1:?destination directory required}"
LANE="${2:-all}"
SRC="${SCHEMA_SRC:-internal/adapter/outbound/eventbus/schemas}"

notification_name_for() {
  case "$1" in
    notification_created)          echo NotificationCreated ;;
    notification_read)             echo NotificationRead ;;
    email_delivery_requested)      echo EmailDeliveryRequested ;;
    push_delivery_requested)       echo PushDeliveryRequested ;;
    slack_delivery_requested)      echo SlackDeliveryRequested ;;
    teams_delivery_requested)      echo TeamsDeliveryRequested ;;
    notification_delivery_failed)  echo NotificationDeliveryFailed ;;
    *)                             echo "" ;;
  esac
}

dispatch_name_for() {
  case "$1" in
    email_delivery_requested)      echo EmailDeliveryRequested ;;
    push_delivery_requested)       echo PushDeliveryRequested ;;
    slack_delivery_requested)      echo SlackDeliveryRequested ;;
    teams_delivery_requested)      echo TeamsDeliveryRequested ;;
    *)                             echo "" ;;
  esac
}

mkdir -p "$DEST"
count=0
for f in "$SRC"/*.json; do
  stem="$(basename "$f" .json)"
  name=""
  case "$LANE" in
    notification-events) name=$(notification_name_for "$stem") ;;
    notification-dispatch) name=$(dispatch_name_for "$stem") ;;
    all)
      name=$(notification_name_for "$stem")
      [ -z "$name" ] && name=$(dispatch_name_for "$stem")
      ;;
  esac
  [ -z "$name" ] && continue
  cp "$f" "${DEST}/${name}.json"
  echo "  → ${name}.json"
  count=$((count+1))
done
echo "${count} schema(s) staged to ${DEST}"
