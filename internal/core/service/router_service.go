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

	// 7. ApplyUrgencyGate — drop the event if rule urgency < tenant minimum.
	if err := s.applyUrgencyGate(catalog, settings); err != nil {
		if errors.Is(err, domain.ErrUserGate) {
			return nil // urgency below tenant minimum — ack as no-op
		}
		return err
	}

	// 5. Write notifications + deliveries + outbox per recipient (ATOMIC-1).
	for _, r := range recipients {
		if err := s.writeRecipient(ctx, tenantID, r, catalog, settings, env); err != nil {
			return err
		}
	}
	return nil
}

// applyTenantGate enforces TENANT-GATE-1: only billing, tenant, and security
// type_code prefixes are allowed for suspended/trial_expired tenants.
// Cancelled tenants additionally suppress work.* types (Workflow pauses all instances).
func (s *RouterService) applyTenantGate(ctx context.Context, tenantID uuid.UUID, settings *port.TenantSettings, typeCode string) error {
	status := settings.Status
	if status == "" {
		ts, err := s.iamClient.GetTenantStatus(ctx, tenantID)
		if err != nil {
			if s.log != nil {
				s.log.Warn("IAM I-17 failed — treating tenant as active (fail-open)", map[string]any{"tenant_id": tenantID.String(), "error": err.Error()})
			}
			return nil
		}
		if ts != nil {
			status = ts.Status
			settings.Status = status
		}
	}
	switch status {
	case "suspended", "trial_expired":
		if !isAlwaysAllowedTypeCode(typeCode) {
			return domain.ErrTenantGate
		}
	case "cancelled":
		// cancelled tenants additionally suppress work.* types (Workflow pauses all instances)
		if hasPrefix(typeCode, "work.") {
			return domain.ErrTenantGate
		}
	}
	return nil
}

// isAlwaysAllowedTypeCode returns true for notification types that bypass
// TENANT-GATE-1: billing.*, tenant.*, and security.* (HLD §TENANT-GATE-1).
func isAlwaysAllowedTypeCode(typeCode string) bool {
	return hasPrefix(typeCode, "billing.") || hasPrefix(typeCode, "tenant.") || hasPrefix(typeCode, "security.")
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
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

	var userIDs []uuid.UUID
	var directContacts []port.UserContact // non-user address recipients (billing contact)

	switch rule.RecipientSelector {
	case domain.SelectorPayloadUserID:
		id, err := recipientFromSubject(env)
		if err != nil {
			return nil, nil, domain.ErrUserGate
		}
		userIDs = append(userIDs, id)

	case domain.SelectorPayloadRecipientIDs:
		ids, err := recipientIDsFromPayload(env)
		if err != nil || len(ids) == 0 {
			return nil, nil, domain.ErrUserGate
		}
		userIDs = ids

	case domain.SelectorRoleRoster:
		role := rule.RecipientRole
		if role == "" {
			role = "tenant_owner" // sensible default
		}
		// Check Valkey cache first
		cacheKey := port.RosterCacheKey(tenantID, role)
		if cached, err := s.cache.Get(ctx, cacheKey); err == nil && cached != "" {
			if ids, err := parseUUIDList(cached); err == nil {
				userIDs = ids
				break
			}
		}
		members, err := s.iamClient.GetRoleRoster(ctx, tenantID, role)
		if err != nil {
			if s.log != nil {
				s.log.Warn("IAM I-21 role roster failed — fail-open (empty recipients)", map[string]any{"tenant_id": tenantID.String(), "role": role, "error": err.Error()})
			}
			return nil, nil, domain.ErrUserGate
		}
		for _, m := range members {
			if m.Status == "active" {
				userIDs = append(userIDs, m.UserID)
			}
		}
		if encoded, err := encodeUUIDList(userIDs); err == nil {
			_ = s.cache.Set(ctx, cacheKey, encoded, 60*time.Second)
		}

	case domain.SelectorDeptRoster:
		deptID, err := deptIDFromPayload(env)
		if err != nil {
			return nil, nil, domain.ErrUserGate
		}
		cacheKey := port.RosterCacheKey(tenantID, "dept:"+deptID.String())
		if cached, err := s.cache.Get(ctx, cacheKey); err == nil && cached != "" {
			if ids, err := parseUUIDList(cached); err == nil {
				userIDs = ids
				break
			}
		}
		members, err := s.iamClient.GetDeptRoster(ctx, tenantID, deptID)
		if err != nil {
			if s.log != nil {
				s.log.Warn("IAM I-21 dept roster failed — fail-open", map[string]any{"tenant_id": tenantID.String(), "dept_id": deptID.String(), "error": err.Error()})
			}
			return nil, nil, domain.ErrUserGate
		}
		for _, m := range members {
			if m.Status == "active" {
				userIDs = append(userIDs, m.UserID)
			}
		}
		if encoded, err := encodeUUIDList(userIDs); err == nil {
			_ = s.cache.Set(ctx, cacheKey, encoded, 60*time.Second)
		}

	case domain.SelectorAllUsers:
		cacheKey := port.RosterCacheKey(tenantID, "all")
		if cached, err := s.cache.Get(ctx, cacheKey); err == nil && cached != "" {
			if ids, err := parseUUIDList(cached); err == nil {
				userIDs = ids
				break
			}
		}
		members, err := s.iamClient.GetAllMembers(ctx, tenantID)
		if err != nil {
			if s.log != nil {
				s.log.Warn("IAM I-21 all-members failed — fail-open", map[string]any{"tenant_id": tenantID.String(), "error": err.Error()})
			}
			return nil, nil, domain.ErrUserGate
		}
		for _, m := range members {
			if m.Status == "active" {
				userIDs = append(userIDs, m.UserID)
			}
		}
		if encoded, err := encodeUUIDList(userIDs); err == nil {
			_ = s.cache.Set(ctx, cacheKey, encoded, 60*time.Second)
		}

	case domain.SelectorBillingContact:
		cacheKey := port.BillingContactCacheKey(tenantID)
		// We don't cache the encrypted bytes directly in Valkey for billing contacts — just call B-I2
		contact, err := s.billing.GetBillingContact(ctx, tenantID)
		if err != nil || contact == nil {
			if s.log != nil {
				s.log.Warn("Billing B-I2 failed — skipping billing contact delivery", map[string]any{"tenant_id": tenantID.String()})
			}
			return nil, nil, domain.ErrUserGate
		}
		// Billing contact is an address recipient, not a user
		directContacts = append(directContacts, port.UserContact{
			UserID:           uuid.Nil, // no user ID for billing contact
			Status:           "active",
			TargetAddressEnc: contact.TargetAddressEnc,
		})
		_ = cacheKey // cache key defined but billing contact bytes not cached in Valkey

	case domain.SelectorTenderContext:
		tenderID, err := tenderIDFromPayload(env)
		if err != nil {
			return nil, nil, domain.ErrUserGate
		}
		tctx, err := s.tender.GetNotificationContext(ctx, tenderID)
		if err != nil || tctx == nil {
			if s.log != nil {
				s.log.Warn("Tender notification-context failed — fail-open", map[string]any{"tender_id": tenderID.String(), "error": fmt.Sprintf("%v", err)})
			}
			return nil, nil, domain.ErrUserGate
		}
		userIDs = tctx.Recipients

	default:
		return nil, nil, domain.ErrNoRule
	}

	if len(userIDs) == 0 && len(directContacts) == 0 {
		return nil, nil, domain.ErrUserGate
	}

	// Load contact + preferences for resolved user IDs (Step 5).
	var contacts []port.UserContact
	if len(userIDs) > 0 {
		contacts = s.loadContactsWithCache(ctx, userIDs)
	}

	return append(contacts, directContacts...), rule, nil
}

// loadContactsWithCache fetches contact and preference data for userIDs.
// Checks notif:contact:<id> and notif:prefs:<id> per user; calls User Profile
// batch on misses. All lookups fail open — a user with no contact data receives
// an inbox row but no channel delivery rows (USER-GATE-1 is applied downstream).
func (s *RouterService) loadContactsWithCache(ctx context.Context, userIDs []uuid.UUID) []port.UserContact {
	if s.upClient == nil {
		// No User Profile client — return stub contacts (inbox-only delivery)
		contacts := make([]port.UserContact, 0, len(userIDs))
		for _, id := range userIDs {
			contacts = append(contacts, port.UserContact{UserID: id, Status: "active"})
		}
		return contacts
	}

	// Build result map seeded with what we can resolve from cache.
	result := make(map[uuid.UUID]*port.UserContact, len(userIDs))
	var cacheMisses []uuid.UUID

	for _, id := range userIDs {
		contactKey := port.ContactCacheKey(id)
		if cached, err := s.cache.Get(ctx, contactKey); err == nil && cached != "" {
			var c port.UserContact
			if err2 := json.Unmarshal([]byte(cached), &c); err2 == nil {
				result[id] = &c
				continue
			}
		}
		cacheMisses = append(cacheMisses, id)
	}

	// Batch-fetch misses from User Profile (chunks of 100 per LLD §21.2).
	if len(cacheMisses) > 0 {
		const batchSize = 100
		for i := 0; i < len(cacheMisses); i += batchSize {
			end := i + batchSize
			if end > len(cacheMisses) {
				end = len(cacheMisses)
			}
			batch := cacheMisses[i:end]
			fetched, err := s.upClient.GetNotificationContext(ctx, batch)
			if err != nil && s.log != nil {
				s.log.Warn("User Profile batch failed — proceeding without contact data", map[string]any{"count": len(batch), "error": err.Error()})
			}
			for _, fc := range fetched {
				result[fc.UserID] = &fc
				// Cache per-user with 300s TTL.
				if b, err2 := json.Marshal(fc); err2 == nil {
					_ = s.cache.Set(ctx, port.ContactCacheKey(fc.UserID), string(b), 300*time.Second)
				}
			}
			// For users with no profile data, seed with minimal active stub.
			for _, id := range batch {
				if _, ok := result[id]; !ok {
					result[id] = &port.UserContact{UserID: id, Status: "active"}
				}
			}
		}
	}

	// Return in original order.
	contacts := make([]port.UserContact, 0, len(userIDs))
	for _, id := range userIDs {
		if c, ok := result[id]; ok {
			contacts = append(contacts, *c)
		} else {
			contacts = append(contacts, port.UserContact{UserID: id, Status: "active"})
		}
	}
	return contacts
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

	if rule.InboxFalse {
		// inbox:false: notification row is written (as already-read) but
		// NotificationCreated is suppressed and no channel deliveries are written.
		return nil
	}

	if !inserted {
		// Collapsed into an existing row — no new outbox events needed.
		return nil
	}

	// Step 8 — ApplySelfActionSuppression: when the event actor is the same
	// user as the recipient, suppress external channel deliveries (inbox row
	// is still written above). Exception: mandatory catalog rules are never
	// suppressed (rule.Mandatory=true overrides this).
	selfAction := false
	if !rule.Mandatory {
		actorID := actorIDFromEnv(env)
		if actorID != uuid.Nil && actorID == r.UserID {
			selfAction = true
		}
	}

	// HOLD-1: check for cascade hold on this recipient. If the hold marker is
	// active, all deliveries for this recipient are written as status='held'.
	cascadeHeld := false
	if s.cache != nil {
		holdKey := port.CascadeHoldKey(tenantID, r.UserID)
		if val, err := s.cache.Get(ctx, holdKey); err == nil && val != "" {
			cascadeHeld = true
		}
	}

	// Resolve delivery targets and write delivery rows.
	deliveries := s.buildDeliveries(ctx, tenantID, r, rule, n, settings, cascadeHeld, selfAction)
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
// When cascadeHeld is true all delivery rows are written with status='held' (HOLD-1).
// When selfAction is true (actor == recipient, Step 8) external channel rows are
// suppressed; only the in_app delivery is written.
func (s *RouterService) buildDeliveries(ctx context.Context, tenantID uuid.UUID, r port.UserContact, rule *domain.CatalogRule, n *domain.Notification, settings *port.TenantSettings, cascadeHeld, selfAction bool) []*domain.Delivery {
	var deliveries []*domain.Delivery
	enabledSet := make(map[domain.Channel]bool, len(settings.EnabledChannels))
	for _, ch := range settings.EnabledChannels {
		enabledSet[ch] = true
	}

	deliveryStatus := domain.StatusPending
	if cascadeHeld {
		deliveryStatus = domain.StatusHeld
	}

	for _, ch := range rule.DefaultChannels {
		if !enabledSet[ch] {
			continue
		}
		// Step 8 — ApplySelfActionSuppression: skip external channels when the
		// event actor is the same user as the recipient (inbox row already written).
		if selfAction && ch != domain.ChannelInApp {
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
				Status:                deliveryStatus,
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
				Status:                deliveryStatus,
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
					Status:                deliveryStatus,
					RecipientKind:         domain.RecipientKindUser,
					CredentialLinkHash:    t.CredentialLinkHash,
				}
				deliveries = append(deliveries, d)
			}
		}
	}
	return deliveries
}

// applyUrgencyGate drops the notification if the catalog urgency is below the
// tenant's minimum urgency setting (Step 7 in LLD §5.2).
func (s *RouterService) applyUrgencyGate(rule *domain.CatalogRule, settings *port.TenantSettings) error {
	if settings.MinUrgency == "" || settings.MinUrgency == domain.UrgencyNormal {
		return nil // no gate needed
	}
	urgencyLevel := map[domain.Urgency]int{
		domain.UrgencyNormal:   0,
		domain.UrgencyHigh:     1,
		domain.UrgencyCritical: 2,
	}
	if urgencyLevel[rule.Urgency] < urgencyLevel[settings.MinUrgency] {
		return domain.ErrUserGate // reuse ErrUserGate for urgency-gated events
	}
	return nil
}

// actorIDFromEnv extracts the actor_id extension from the CloudEvents envelope.
// Returns uuid.Nil when absent (most events have no actor).
func actorIDFromEnv(env events.Envelope[json.RawMessage]) uuid.UUID {
	if env.Actor == "" {
		return uuid.Nil
	}
	id, err := uuid.Parse(env.Actor)
	if err != nil {
		return uuid.Nil
	}
	return id
}

// deliveryEventType maps a channel to its outbound event type.
// Returns empty string for in_app (no dispatch outbox event needed).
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
	case domain.ChannelInApp:
		return "" // in_app delivery has no dispatch event; handled by notification-api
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

// recipientFromSubject parses a user UUID from env.Subject (the CloudEvents
// subject field carries the primary entity ID for most events).
func recipientFromSubject(env events.Envelope[json.RawMessage]) (uuid.UUID, error) {
	if env.Subject == "" {
		return uuid.Nil, errors.New("empty subject")
	}
	return uuid.Parse(env.Subject)
}

// recipientIDsFromPayload unmarshals a JSON array of UUIDs from the first
// field named "assignee_user_ids", "recipient_ids", or "user_ids" in the
// event payload. Returns an error when no such field is present.
func recipientIDsFromPayload(env events.Envelope[json.RawMessage]) ([]uuid.UUID, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return nil, err
	}
	for _, key := range []string{"assignee_user_ids", "recipient_ids", "user_ids"} {
		raw, ok := payload[key]
		if !ok {
			continue
		}
		var strs []string
		if err := json.Unmarshal(raw, &strs); err != nil {
			continue
		}
		ids := make([]uuid.UUID, 0, len(strs))
		for _, str := range strs {
			id, err := uuid.Parse(str)
			if err != nil {
				continue
			}
			ids = append(ids, id)
		}
		if len(ids) > 0 {
			return ids, nil
		}
	}
	return nil, errors.New("no recipient IDs in payload")
}

// deptIDFromPayload extracts dept_id or department_id from the event payload.
func deptIDFromPayload(env events.Envelope[json.RawMessage]) (uuid.UUID, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return uuid.Nil, err
	}
	for _, key := range []string{"dept_id", "department_id"} {
		raw, ok := payload[key]
		if !ok {
			continue
		}
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			continue
		}
		return uuid.Parse(str)
	}
	return uuid.Nil, errors.New("no dept_id in payload")
}

// tenderIDFromPayload extracts tender_id from the event payload.
func tenderIDFromPayload(env events.Envelope[json.RawMessage]) (uuid.UUID, error) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return uuid.Nil, err
	}
	raw, ok := payload["tender_id"]
	if !ok {
		return uuid.Nil, errors.New("no tender_id in payload")
	}
	var str string
	if err := json.Unmarshal(raw, &str); err != nil {
		return uuid.Nil, err
	}
	return uuid.Parse(str)
}

// parseUUIDList deserialises a JSON array of UUID strings.
func parseUUIDList(s string) ([]uuid.UUID, error) {
	var strs []string
	if err := json.Unmarshal([]byte(s), &strs); err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, len(strs))
	for _, str := range strs {
		id, err := uuid.Parse(str)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// encodeUUIDList serialises a UUID slice to JSON.
func encodeUUIDList(ids []uuid.UUID) (string, error) {
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = id.String()
	}
	b, err := json.Marshal(strs)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
