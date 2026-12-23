// Metric exporter goroutines started from main.go (§11.2 — LLD). Each polls
// a data source on an interval and refreshes one Prometheus gauge.
//
// Two goroutines run inside cmd/router (not CronJobs): outbox_pending_gauge
// (5-min scrape of unrelayed outbox rows from outbox_events) and
// dlq_depth_gauge (5-min scrape of ApproximateNumberOfMessagesVisible across
// all 9 DLQs). Follows the sibling iam-org-membership cmd/server/exporters.go
// pattern: exporters run as goroutines in the router pod, not as CronJobs, so
// the pod that serves /metrics also populates them.
package main

import (
	"context"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
)

const exporterInterval = 5 * time.Minute

// runNotificationExporters starts the two background gauge exporters.
// Each emits once at startup (before the first Prometheus scrape), then on a
// 5-minute ticker. Errors are logged at Warn — a scrape returning stale data
// is preferable to a panic.
//
// outboxPendingFn and dlqDepthFn are injected so the exporters can be tested
// without real infrastructure. In main.go they are closures over the pool and
// SQS client.
func runNotificationExporters(
	ctx context.Context,
	outboxPendingFn func() (int64, error),
	dlqDepthFn func() (int64, error),
	log port.Logger,
) {
	go tick(ctx, "outbox_pending_gauge", log, func() error {
		n, err := outboxPendingFn()
		if err != nil {
			return err
		}
		log.Debug("outbox_pending_gauge", map[string]any{"pending": n})
		return nil
	})
	go tick(ctx, "dlq_depth_gauge", log, func() error {
		n, err := dlqDepthFn()
		if err != nil {
			return err
		}
		log.Debug("dlq_depth_gauge", map[string]any{"depth": n})
		return nil
	})
}

// tick fires fn immediately and then on every exporterInterval tick until ctx
// is done. Errors are logged at Warn with the exporter name.
func tick(ctx context.Context, name string, log port.Logger, fn func() error) {
	if err := fn(); err != nil {
		log.Warn("exporter error", map[string]any{"exporter": name, "error": err.Error()})
	}
	t := time.NewTicker(exporterInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := fn(); err != nil {
				log.Warn("exporter error", map[string]any{"exporter": name, "error": err.Error()})
			}
		}
	}
}
