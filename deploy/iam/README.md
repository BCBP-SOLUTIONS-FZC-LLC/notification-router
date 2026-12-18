# Notification Router — AWS IAM Setup

The notification-router pod uses IRSA (IAM Roles for Service Accounts) on EKS.
This directory contains the IAM policy template and Terraform example.

## Required permissions

The pod role needs:

| Permission | Resource | Purpose |
|---|---|---|
| `sns:Publish`, `sns:GetTopicAttributes` | notification.events, notification-dispatch topics | Publish outbox events |
| `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` | 9 intake queues + their DLQs | Consume domain events |
| `glue:GetSchema*`, `glue:ListSchemas` | notification-events, notification-dispatch registries | Resolve schema version UUIDs at startup |
| `logs:CreateLogStream`, `logs:PutLogEvents` | EKS log group | CloudWatch log shipping |

## Setup steps

1. Create an IAM policy from `policy.json` (substitute ARN placeholders):
   ```bash
   aws iam create-policy \
     --policy-name notification-router \
     --policy-document file://policy.json
   ```

2. Create the IRSA role and bind it to the `notification-router` ServiceAccount:
   ```bash
   eksctl create iamserviceaccount \
     --name notification-router \
     --namespace notification \
     --cluster <cluster-name> \
     --attach-policy-arn <policy-arn> \
     --approve
   ```

3. Annotate the ServiceAccount in `values.yaml`:
   ```yaml
   serviceAccount:
     annotations:
       eks.amazonaws.com/role-arn: arn:aws:iam::ACCOUNT_ID:role/notification-router
   ```

4. Remove `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from `secretValues`.

## Template variables

| Variable | Description |
|---|---|
| `${notification_events_topic_arn}` | ARN of the `notification.events` SNS topic |
| `${notification_dispatch_topic_arn}` | ARN of the `notification-dispatch` SNS topic |
| `${auth_notification_queue_arn}` | ARN of `auth-notification-q` |
| `${notification_events_registry_arn}` | ARN of the `notification-events` Glue registry |
| `${notification_dispatch_registry_arn}` | ARN of the `notification-dispatch` Glue registry |
| `${aws_region}` | AWS region (e.g. `ap-south-1`) |
| `${aws_account_id}` | AWS account ID |
