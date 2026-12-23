# Security Policy

## Supported versions

| Version | Supported |
|---|---|
| Latest `main` | Yes |
| All other branches | No |

This service has not been released to production. Security fixes are applied directly to `main`.

## Reporting a vulnerability

**Do not open a public GitHub issue for a security vulnerability.**

Report vulnerabilities to the XpertPMS security team at **security@bcbpsolutions.com** with the subject line `[notification-router] Security vulnerability`.

Include:
- Description of the vulnerability and its potential impact
- Steps to reproduce (redact any PII or secrets)
- Affected component (e.g. SQS consumer, Postgres RLS, Valkey cache, KMS encryption)
- Suggested fix (if known)

We will acknowledge receipt within 2 business days and provide a resolution timeline within 5 business days.

## Security considerations specific to this service

This service handles event payloads that may contain user IDs, tenant IDs, and (for billing contacts) encrypted email addresses. Key security properties:

- **No inbound HTTP port** — the service has no REST surface and cannot be reached directly from any network.
- **RLS on all tenant-scoped tables** — cross-tenant writes are rejected at the database level (`WITH CHECK` policy) and sampled-logged.
- **KMS encryption for billing contacts** — `notification_deliveries.target_address_enc` is AES-256-GCM encrypted at rest; plaintext never appears in `notification_deliveries`.
- **GUC is transaction-local (SET LOCAL)** — `app.tenant_id` cannot leak across PgBouncer pooled connections (RLS-6).
- **Mesh mTLS for outbound calls** — all calls to IAM, User Profile, Billing, and Tender go over Istio mTLS with `notification-system` identity.

## Out of scope

- Attacks requiring Kubernetes cluster admin access
- Attacks against the SQS/SNS infrastructure itself (AWS responsibility)
- Social engineering of team members
