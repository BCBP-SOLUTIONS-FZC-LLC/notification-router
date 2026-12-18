// Package service implements the core event-to-inbox projection engine.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/pkg/requestctx"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/google/uuid"
)

// consumerName is the inbox consumer label used by all nine SQS consumers in
// this service. A single label is correct — DEDUP-1 deduplicates on
// (consumer, event_id) and all queues share one processed_events partition.
const consumerName = "notification-router"

// RouterService is the main processing loop for inbound domain events. It
// orchestrates: Dedup → Catalog → Recipients → TenantPolicy → (per-recipient)
// UserGate → Prefs → Collapse → WriteTx → IncrUnread (ATOMIC-1).
type RouterService struct {
	inbox         port.Inbox
	txRunner      port.TxRunner
	notifRepo     port.NotificationRepository
	delivRepo     port.DeliveryRepository
	settings      port.SettingsRepository
	suppr         port.SuppressionRepository
	targets       port.TargetResolver
	cache         port.Cache
	iamClient     port.IAMOrgMClient
	upClient      port.UserProfileClient
	billing       port.BillingClient
	tender        port.TenderClient
	log           port.Logger
	catalogRuleFn func(typeCode string) (*domain.CatalogRule, bool)
}

// Config groups the dependencies injected at the composition root.
type Config struct {
	Inbox     port.Inbox
	TxRunner  port.TxRunner
	NotifRepo port.NotificationRepository
	DelivRepo port.DeliveryRepository
	Settings  port.SettingsRepository
	Suppr     port.SuppressionRepository
	Targets   port.TargetResolver
	Cache     port.Cache
	IAM       port.IAMOrgMClient
	UserProf  port.UserProfileClient
	Billing   port.BillingClient
	Tender    port.TenderClient
	Log       port.Logger

	// CatalogRuleFn, when non-nil, is called by resolveRecipients to look up
	// the catalog rule for an event type code. When nil, all events return
	// ErrNoRule (safe default for pre-production). The composition root wires
	// notification-common's embedded catalog here once it is available.
	CatalogRuleFn func(typeCode string) (*domain.CatalogRule, bool)
}

// New constructs a RouterService from the given Config.
func New(cfg Config) *RouterService {
	return &RouterService{
		inbox:         cfg.Inbox,
		txRunner:      cfg.TxRunner,
		notifRepo:     cfg.NotifRepo,
		delivRepo:     cfg.DelivRepo,
		settings:      cfg.Settings,
		suppr:         cfg.Suppr,
		targets:       cfg.Targets,
		cache:         cfg.Cache,
		iamClient:     cfg.IAM,
		upClient:      cfg.UserProf,
		billing:       cfg.Billing,
		tender:        cfg.Tender,
		log:           cfg.Log,
		catalogRuleFn: cfg.CatalogRuleFn,
	}
}

// ProcessEvent is the entry point called by all nine SQS consumer handlers.
// consumer is the queue label used for the processed_events inbox claim
// (DEDUP-1). env carries the inbound CloudEvents envelope.
//
// Returns domain.ErrDedup when the event was already processed — callers
// must ack without retrying. Any other error triggers SQS redelivery.
//
// inbox.ProcessOnce is the transaction owner: it opens a pgcommon-managed
// transaction through the pool, inserts the idempotency claim as the first
// write (DEDUP-1), and runs the fn inside that same transaction (ATOMIC-1).
// All repository calls and EventPublisher.EnqueueOrdered inside fn join the
// transaction through port.TxFromContext.
func (s *RouterService) ProcessEvent(ctx context.Context, consumer string, env events.Envelope[json.RawMessage]) error {
	// Resolve tenant and set the GUC context BEFORE inbox.ProcessOnce opens the
	// transaction so pgcommon.GUCSetFromContext fires at pool checkout and issues
	// SET LOCAL app.tenant_id = <id> (RLS-6). Without this the
	// notifications/notification_deliveries RLS policy blocks all INSERTs.
	tenantID, err := resolveTenantID(env)
	if err != nil {
		if s.log != nil {
			s.log.Warn("event missing tenant_id — acking as no-op", map[string]any{"event_id": env.ID, "event_type": env.Type})
		}
		return nil
	}
	ctx = requestctx.WithTenant(ctx, tenantID)

	duplicate, err := s.inbox.ProcessOnce(ctx, consumer, env.ID, env.Type, func(txCtx context.Context) error {
		return s.process(txCtx, tenantID, env)
	})
	if err != nil {
		return err
	}
	if duplicate {
		return domain.ErrDedup
	}
	return nil
}

// process runs the core pipeline after the dedup claim. tenantID is already
// resolved and the GUC is already set in ctx by ProcessEvent.
func (s *RouterService) process(ctx context.Context, tenantID uuid.UUID, env events.Envelope[json.RawMessage]) error {
	// 1. Load tenant settings + status (cached at notif:tenant:<id>).
	settings, err := s.settings.GetTenantSettings(ctx, tenantID)
	if err != nil {
		return fmt.Errorf("get tenant settings: %w", err)
	}

	// 3. TENANT-GATE-1: suspended/trial_expired tenants receive only billing,
	// tenant, and auth type notifications.
	if err := s.applyTenantGate(ctx, tenantID, settings, env.Type); err != nil {
		if errors.Is(err, domain.ErrTenantGate) {
			return nil
		}
		return err
	}

	// 4. Resolve recipients based on the catalog rule.
	recipients, catalog, err := s.resolveRecipients(ctx, tenantID, env)
	if err != nil {
		// ErrNoRule: no catalog rule for this event type → ack as no-op.
		// ErrUserGate: all recipients inactive → ack as no-op per domain.ErrUserGate doc.
		if errors.Is(err, domain.ErrNoRule) || errors.Is(err, domain.ErrUserGate) {
			return nil
		}
		return err
	}
	if len(recipients) == 0 {
		return nil // USER-GATE-1: no active recipients
	}

	// 5. Write notifications + deliveries + outbox per recipient (ATOMIC-1).
	for _, r := range recipients {
		if err := s.writeRecipient(ctx, tenantID, r, catalog, settings, env); err != nil {
			return err
		}
	}
	return nil
}

// applyTenantGate enforces TENANT-GATE-1: only billing, tenant, and auth
// type_code prefixes are allowed for suspended/trial_expired tenants.
func (s *RouterService) applyTenantGate(ctx context.Context, tenantID uuid.UUID, settings *port.TenantSettings, typeCode string) error {
	status := settings.Status
	if status == "" {
		// Status not cached yet — fetch from IAM I-17 (fail open: missing status = active).
		ts, err := s.iamClient.GetTenantStatus(ctx, tenantID)
		if err != nil {
			if s.log != nil {
				s.log.Warn("IAM I-17 failed — treating tenant as active (fail-open)", map[string]any{"tenant_id": tenantID.String(), "error": err.Error()})
			}
			return nil
		}
		status = ts.Status
		// Cache the status on the settings row for this request's lifetime.
		settings.Status = status
	}
	if status == "suspended" || status == "trial_expired" {
		// TENANT-GATE-1: only the three always-allowed prefixes pass.
		if !isAlwaysAllowedType(typeCode) {
			return domain.ErrTenantGate
		}
	}
	return nil
}

// isAlwaysAllowedType returns true for notification types that bypass
// TENANT-GATE-1: billing.*, tenant.*, and auth.* (HLD §TENANT-GATE-1).
func isAlwaysAllowedType(typeCode string) bool {
	for _, prefix := range []string{"billing.", "tenant.", "auth."} {
		if len(typeCode) > len(prefix) && typeCode[:len(prefix)] == prefix {
			return true
		}
	}
	return false
}

// resolveRecipients looks up the catalog rule for env.Type and resolves the
// recipient list from IAM, User Profile, Billing, or Tender depending on the
// rule's RecipientSelector. Returns ErrNoRule when no catalog rule exists for
// the event type (safe default: event is acked without notification writes).
func (s *RouterService) resolveRecipients(ctx context.Context, tenantID uuid.UUID, env events.Envelope[json.RawMessage]) ([]port.UserContact, *domain.CatalogRule, error) {
	if s.catalogRuleFn == nil {
		return nil, nil, domain.ErrNoRule
	}
	rule, ok := s.catalogRuleFn(env.Type)
	if !ok {
		return nil, nil, domain.ErrNoRule
	}
	// Recipient resolution depends on the rule's selector. For now only
	// payload_user_id (direct single recipient from the envelope subject) is
	// implemented; other selectors fall through to ErrNoRule until wired.
	switch rule.RecipientSelector {
	case domain.SelectorPayloadUserID:
		if env.Subject == "" {
			return nil, nil, domain.ErrUserGate
		}
		userID, err := uuid.Parse(env.Subject)
		if err != nil {
			return nil, nil, domain.ErrUserGate
		}
		return []port.UserContact{{UserID: userID, Status: "active"}}, rule, nil
	default:
		return nil, nil, domain.ErrNoRule
	}
}

// writeRecipient performs the per-recipient WriteTx: notification row +
// delivery rows + outbox enqueue, all inside the caller's RunInTx (ATOMIC-1).
func (s *RouterService) writeRecipient(ctx context.Context, tenantID uuid.UUID, r port.UserContact, rule *domain.CatalogRule, settings *port.TenantSettings, env events.Envelope[json.RawMessage]) error {
	// USER-GATE-1: only active users receive delivery rows.
	if r.Status != "active" {
		return nil
	}

	sourceEventID, _ := uuid.Parse(env.ID)
	notifID := domain.NewNotificationID(sourceEventID, r.UserID, rule.TypeCode)
	now := time.Now().UTC()

	n := &domain.Notification{
		ID:            notifID,
		TenantID:      tenantID,
		UserID:        r.UserID,
		TypeCode:      rule.TypeCode,
		Urgency:       rule.Urgency,
		CollapseKey:   rule.CollapseKey,
		CollapseCount: 1,
		SourceEventID: sourceEventID,
		CreatedAt:     now,
	}
	if rule.InboxFalse {
		t := now
		n.ReadAt = &t
		n.ArchivedAt = &t
	}

	// ctx already carries the tenant GUC (set by requestctx.WithTenant in
	// ProcessEvent before RunInTx) — no per-recipient rebind needed (RLS-6).
	inserted, err := s.notifRepo.InsertOrCollapse(ctx, n)
	if err != nil {
		return fmt.Errorf("insert notification: %w", err)
	}

	if !inserted || rule.InboxFalse {
		return nil
	}

	// Resolve delivery targets and write delivery rows.
	deliveries, err := s.buildDeliveries(ctx, tenantID, r, rule, n, settings)
	if err != nil {
		return err
	}
	if len(deliveries) > 0 {
		if err := s.delivRepo.InsertBatch(ctx, deliveries); err != nil {
			return fmt.Errorf("insert deliveries: %w", err)
		}
	}

	// Enqueue NotificationCreated (OUTBOX-2: ordered by tenant/notification).
	pub, ok := port.EventPublisherFromContext(ctx)
	if !ok {
		return errors.New("no EventPublisher in context")
	}
	orderKey := tenantID.String() + "/" + notifID.String()
	if err := pub.EnqueueOrdered(ctx, domain.DomainEvent{
		Type:     domain.EventTypeNotificationCreated,
		TenantID: tenantID,
		Data: domain.NotificationCreatedPayload{
			NotificationID: notifID,
			TenantID:       tenantID,
			UserID:         r.UserID,
			TypeCode:       rule.TypeCode,
			Urgency:        rule.Urgency,
			Title:          n.Title,
			DeepLink:       n.DeepLink,
			CreatedAt:      now,
			CollapseCount:  1,
		},
	}, orderKey); err != nil {
		return fmt.Errorf("enqueue NotificationCreated: %w", err)
	}

	// Enqueue DeliveryRequested for each non-held external delivery (OUTBOX-2).
	for _, d := range deliveries {
		if d.Channel == domain.ChannelInApp || d.Status == domain.StatusHeld {
			continue
		}
		eventType := deliveryEventType(d.Channel)
		if eventType == "" {
			continue
		}
		if err := pub.EnqueueOrdered(ctx, domain.DomainEvent{
			Type:     eventType,
			TenantID: tenantID,
			Data: domain.DeliveryRequestedPayload{
				DeliveryID:            d.ID,
				TenantID:              tenantID,
				NotificationCreatedAt: d.NotificationCreatedAt,
			},
		}, orderKey); err != nil {
			return fmt.Errorf("enqueue %s: %w", eventType, err)
		}
	}

	// IncrUnread counter (CACHE-2). Fail-open: a Valkey error must not block
	// the transaction.
	if _, err := s.cache.Incr(ctx, port.UnreadKey(tenantID, r.UserID)); err != nil && s.log != nil {
		s.log.Warn("failed to increment unread counter", map[string]any{
			"tenant_id": tenantID.String(), "user_id": r.UserID.String(), "error": err.Error(),
		})
	}

	return nil
}

// buildDeliveries resolves channel targets and constructs Delivery rows for
// the given recipient. Suppressed email addresses produce no email delivery row.
func (s *RouterService) buildDeliveries(ctx context.Context, tenantID uuid.UUID, r port.UserContact, rule *domain.CatalogRule, n *domain.Notification, settings *port.TenantSettings) ([]*domain.Delivery, error) {
	var deliveries []*domain.Delivery
	enabledSet := make(map[domain.Channel]bool, len(settings.EnabledChannels))
	for _, ch := range settings.EnabledChannels {
		enabledSet[ch] = true
	}

	for _, ch := range rule.DefaultChannels {
		if !enabledSet[ch] {
			continue
		}
		switch ch {
		case domain.ChannelInApp:
			d := &domain.Delivery{
				ID:                    domain.NewDeliveryID(n.ID, domain.ChannelInApp, r.UserID.String()),
				NotificationID:        n.ID,
				NotificationCreatedAt: n.CreatedAt,
				Channel:               domain.ChannelInApp,
				TargetRef:             r.UserID.String(),
				Status:                domain.StatusPending,
				RecipientKind:         domain.RecipientKindUser,
			}
			deliveries = append(deliveries, d)

		case domain.ChannelEmail:
			if r.Email == "" {
				continue
			}
			sup, err := s.suppr.IsSuppressed(ctx, r.Email)
			if err != nil && s.log != nil {
				s.log.Warn("suppression check failed — proceeding", map[string]any{"email_hash": r.Email[:min(4, len(r.Email))], "error": err.Error()})
			}
			if sup {
				continue
			}
			d := &domain.Delivery{
				ID:                    domain.NewDeliveryID(n.ID, domain.ChannelEmail, r.Email),
				NotificationID:        n.ID,
				NotificationCreatedAt: n.CreatedAt,
				Channel:               domain.ChannelEmail,
				TargetRef:             r.Email,
				Status:                domain.StatusPending,
				RecipientKind:         domain.RecipientKindUser,
			}
			deliveries = append(deliveries, d)

		case domain.ChannelPush, domain.ChannelSlack, domain.ChannelTeams:
			targets, err := s.targets.ResolveTargets(ctx, tenantID, r.UserID, ch)
			if err != nil && s.log != nil {
				s.log.Warn("target resolution failed — skipping channel", map[string]any{
					"channel": string(ch), "user_id": r.UserID.String(), "error": err.Error(),
				})
				continue
			}
			for _, t := range targets {
				d := &domain.Delivery{
					ID:                    domain.NewDeliveryID(n.ID, ch, t.TargetRef),
					NotificationID:        n.ID,
					NotificationCreatedAt: n.CreatedAt,
					Channel:               ch,
					TargetRef:             t.TargetRef,
					TargetAddressEnc:      t.TargetAddressEnc,
					Status:                domain.StatusPending,
					RecipientKind:         domain.RecipientKindUser,
					CredentialLinkHash:    t.CredentialLinkHash,
				}
				deliveries = append(deliveries, d)
			}
		}
	}
	return deliveries, nil
}

// deliveryEventType maps a channel to its outbound event type.
func deliveryEventType(ch domain.Channel) string {
	switch ch {
	case domain.ChannelEmail:
		return domain.EventTypeEmailDeliveryRequested
	case domain.ChannelPush:
		return domain.EventTypePushDeliveryRequested
	case domain.ChannelSlack:
		return domain.EventTypeSlackDeliveryRequested
	case domain.ChannelTeams:
		return domain.EventTypeTeamsDeliveryRequested
	default:
		return ""
	}
}

// resolveTenantID extracts the tenant_id from the CloudEvents envelope
// extension field. Returns an error when missing or malformed.
func resolveTenantID(env events.Envelope[json.RawMessage]) (uuid.UUID, error) {
	if env.TenantID == "" {
		return uuid.Nil, errors.New("missing tenant_id extension")
	}
	id, err := uuid.Parse(env.TenantID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid tenant_id %q: %w", env.TenantID, err)
	}
	return id, nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
