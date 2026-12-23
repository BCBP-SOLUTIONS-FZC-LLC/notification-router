# Runbook: RLS Cross-Tenant Access Violation

**Alert:** `iam_rls_violations_total{violation_type="cross_tenant_access"}` > 0
**SLO:** Zero tolerance — any cross-tenant data leak pages immediately.

## Symptoms

- Structured log line with `violation_type=cross_tenant_access` and mismatched `tenant_id`
- Notification data visible to the wrong tenant via their inbox

## Immediate Actions

1. Grep pod logs for the violation context:
   ```
   violation_type=cross_tenant_access
   ```
2. Identify which pool connection triggered the violation from the query context in the log.
3. **If confirmed cross-tenant data leak: page on-call immediately, consider pod restart.**
4. Check recent deployments for GUC binding changes in `cmd/router/` or `pkg/requestctx/`.

## Root Causes

| Cause | Location |
|---|---|
| Missing `requestctx.WithTenant` before `RunInTx` | `internal/core/service/router_service.go` ProcessEvent |
| `pgcommon.GUCSetFromContext` not wired as GUCProvider | `cmd/router/main.go` pool config |
| `withPool` using wrong pool for a cross-tenant operation | `internal/adapter/outbound/postgres/db.go` |
| Session-scoped (not `LOCAL`) `SET app.tenant_id` | Violates RLS-6; caught by CI check in validate-quality.yml |

## Resolution

1. **Short-term:** restart affected pods to close any cached connections.
2. **Confirm GUC wiring:** `pgCfg.GUCProvider = pgcommon.GUCSetFromContext` in
   `cmd/router/main.go` and `requestctx.WithTenant` called before `inbox.ProcessOnce`
   in `internal/core/service/router_service.go`.
3. **Verify tenant-scoped tables** have `ENABLE + FORCE ROW LEVEL SECURITY` and
   `tenant_isolation` policy on `rls_check_tenant` (schema.sql, database-schema.md).

## Verification

```sql
-- Confirm RLS is enabled on affected tables
SELECT tablename, rowsecurity, forcerowsecurity
FROM pg_tables
WHERE tablename IN ('notifications', 'notification_deliveries')
  AND schemaname = 'public';
```

## Prevention

The CI pipeline gates (`check-database-access.sh`, `validate-quality.yml` RLS-6 check)
prevent session-scoped `SET app.tenant_id` from reaching main. The
`rls_check_tenant` SECURITY DEFINER function is the runtime guard.
