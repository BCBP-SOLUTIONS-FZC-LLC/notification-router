#!/usr/bin/env bash
# Floci ready-hook — provisions the full notification-router messaging topology
# per LLD §7.1, §7.3, §7.3.1 (rev 0.1.5), plus both Glue Schema Registries
# (§7.3.1, SCHEMA-7). Runs automatically on container start via the volume
# mount to /etc/floci/init/ready.d/.
#
# Creates:
#   2 SNS topics      — notification.events (outbound), notification-dispatch (outbound)
#   9 intake SQS      — one per upstream event source, each with its own DLQ
#                       (auth-notification-q, membership-notification-q,
#                        tenant-notification-q, user-notification-q,
#                        delegation-notification-q, wf-workflow-notification-q,
#                        tender-notification-q, billing-notification-q,
#                        llm-notification-q) + 9 DLQs; maxReceiveCount=5
#   2 Glue registries — notification-events, notification-dispatch
#   7 Glue schemas    — every event this service produces (registered from the
#                       same JSON Schema Draft-07 files eventbus.GlueCodec ships
#                       in production), so local dev exercises the real Glue
#                       wire-format codec with no NoopCodec fallback needed.
#
# NOTE: The 2 outbound SNS topics (notification.events, notification-dispatch)
# are owned by this service — no intake queues subscribe to them here. In local
# dev, upstream producers inject events directly into the intake queues (e.g.
# via the floci-ui console or integration-test harness helpers).
#
# The docker-compose `floci` service mounts this repo's
# internal/adapter/outbound/eventbus/schemas/ directory read-only at
# /etc/floci/init/schemas so this script can read the schema definitions
# straight from source — one place to update when a schema changes.

set -euo pipefail

AWS_REGION=ap-south-1
AWS_ACCOUNT=000000000000
MAX_RECEIVES=5
SCHEMAS_DIR=/etc/floci/init/schemas

# The AWS CLI baked into the floci compat image defaults AWS_DEFAULT_REGION
# to us-east-1 regardless of the emulator's own FLOCI_DEFAULT_REGION — pin
# both region env vars so every `aws` call below lands in ap-south-1,
# matching FLOCI_DEFAULT_REGION/FLOCI_DEFAULT_ACCOUNT_ID on the container.
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_REGION="$AWS_REGION"

# ────────────────────────────────────────────────────────────────────────
# Helpers
# ────────────────────────────────────────────────────────────────────────

topic_arn() { printf 'arn:aws:sns:%s:%s:%s' "$AWS_REGION" "$AWS_ACCOUNT" "$1"; }
queue_arn() { printf 'arn:aws:sqs:%s:%s:%s' "$AWS_REGION" "$AWS_ACCOUNT" "$1"; }
queue_url() { printf 'http://localhost:4566/%s/%s' "$AWS_ACCOUNT" "$1"; }

# create_queue_with_dlq <base-queue-name>
# Creates <base>-dlq then <base> with RedrivePolicy → <base>-dlq (max 5).
# Uses the JSON form of --attributes via a tempfile because the shorthand
# parser chokes on inline JSON values.
create_queue_with_dlq() {
  local queue="$1"
  local dlq="${queue}-dlq"

  aws sqs create-queue --queue-name "$dlq" >/dev/null
  local dlq_arn
  dlq_arn=$(queue_arn "$dlq")

  local attrs
  attrs=$(mktemp)
  cat > "$attrs" <<EOF
{
  "RedrivePolicy": "{\"deadLetterTargetArn\":\"${dlq_arn}\",\"maxReceiveCount\":\"${MAX_RECEIVES}\"}"
}
EOF
  aws sqs create-queue --queue-name "$queue" --attributes "file://$attrs" >/dev/null
  rm -f "$attrs"
}

# register_schema <registry> <schema-file> <schema-name>
# Idempotently creates the registry (ignores "already exists") and
# registers schema-file's contents as a new schema in it. DataFormat=JSON
# matches these files (JSON Schema Draft-07); Compatibility=BACKWARD
# mirrors the default schema-gov register uses against real AWS Glue.
register_schema() {
  local registry="$1" file="$2" name="$3"
  aws glue create-schema \
    --registry-id "RegistryName=${registry}" \
    --schema-name "$name" \
    --data-format JSON \
    --compatibility BACKWARD \
    --schema-definition "file://${SCHEMAS_DIR}/${file}" >/dev/null
}

# ────────────────────────────────────────────────────────────────────────
# SNS topics (LLD §7.3)
# Both are outbound-only from this service's perspective — notification-router
# writes to them via the outbox relay (RoutingPublisher). Downstream services
# (notification-dispatcher, audit log, etc.) subscribe in their own stacks.
# ────────────────────────────────────────────────────────────────────────

aws sns create-topic --name notification.events   >/dev/null
aws sns create-topic --name notification-dispatch  >/dev/null

# ────────────────────────────────────────────────────────────────────────
# Intake SQS queues — this service reads these (LLD §7.1)
# 9 queues, one per upstream event-source domain. Each has a DLQ with
# maxReceiveCount=5. In local dev, upstream services or the integration-test
# harness inject events directly into these queues.
# ────────────────────────────────────────────────────────────────────────

# iam.auth.events — PasswordReset, MFAEnrolled, AccountLockedOut
create_queue_with_dlq auth-notification-q

# iam.membership.events — DeptMembership*, TenantRole*, MembershipRevoked,
#                         UserProvisioned
create_queue_with_dlq membership-notification-q

# iam.tenant.events — TrialStarted, TenantSuspended, TenantReactivated
create_queue_with_dlq tenant-notification-q

# iam.user.events — UserUpdated (email changed)
create_queue_with_dlq user-notification-q

# iam.delegation.events — DelegationStarted/Ended/ReviewRequested/EscalationRequested
create_queue_with_dlq delegation-notification-q

# wf-workflow-events — WorkflowTask* (created/reassigned/sla/finished)
create_queue_with_dlq wf-workflow-notification-q

# tender.events — TenderReceived/Won/Lost/Deadline*/Addendum/Access/Decision/
#                 Submission/Clarification/Grant/Stage/Recommendation/Export
create_queue_with_dlq tender-notification-q

# billing.events + usage.events — TenantPaymentPastDue/SubscriptionCancelled/
#                                 Reactivated/PlanChanged/SeatsChanged/Quota*
create_queue_with_dlq billing-notification-q

# llm.generation.events — OutlineReady/GenerationCompleted/Failed/Suspended/
#                         ArtefactRegenerated
create_queue_with_dlq llm-notification-q

# ────────────────────────────────────────────────────────────────────────
# Glue Schema Registry (LLD §7.3.1, SCHEMA-7) — one registry per outbound
# SNS topic, populated from the exact JSON Schema Draft-07 files
# eventbus.GlueCodec reads in production, so local dev exercises the real
# Glue wire format instead of NoopCodec.
# ────────────────────────────────────────────────────────────────────────

aws glue create-registry --registry-name notification-events  >/dev/null
aws glue create-registry --registry-name notification-dispatch >/dev/null

# notification.events — 3 event types (OQ-2, LLD §7.3)
register_schema notification-events notification_created.json          NotificationCreated
register_schema notification-events notification_read.json             NotificationRead
register_schema notification-events notification_delivery_failed.json  NotificationDeliveryFailed

# notification-dispatch — 4 channel delivery request types (LLD §7.3)
register_schema notification-dispatch email_delivery_requested.json  EmailDeliveryRequested
register_schema notification-dispatch push_delivery_requested.json   PushDeliveryRequested
register_schema notification-dispatch slack_delivery_requested.json  SlackDeliveryRequested
register_schema notification-dispatch teams_delivery_requested.json  TeamsDeliveryRequested

# ────────────────────────────────────────────────────────────────────────
# Summary
# ────────────────────────────────────────────────────────────────────────

topic_count=$(aws sns list-topics --query 'length(Topics)' --output text)
queue_count=$(aws sqs list-queues --query 'length(QueueUrls)' --output text)
sub_count=$(aws sns list-subscriptions --query 'length(Subscriptions)' --output text)
schema_count=$(( \
  $(aws glue list-schemas --registry-id RegistryName=notification-events  --query 'length(Schemas)' --output text) + \
  $(aws glue list-schemas --registry-id RegistryName=notification-dispatch --query 'length(Schemas)' --output text) \
))

echo "Floci init complete."
echo "  SNS topics:        ${topic_count} (expected 2)"
echo "  SQS queues+DLQs:   ${queue_count} (expected 18 = 9 pairs)"
echo "  SNS subscriptions: ${sub_count} (expected 0 — intake queues have no SNS subscriptions in local dev)"
echo "  Glue schemas:      ${schema_count} (expected 7 across 2 registries)"
