package port

import "context"

// eventPublisherKey is the unexported context key used by WithEventPublisher
// and EventPublisherFromContext. It lives in port — not in the postgres
// adapter — so the service layer can read the publisher via
// EventPublisherFromContext without importing an outbound adapter, which
// go-arch-lint forbids.
type eventPublisherKey struct{}

// WithEventPublisher stores pub in ctx so service-layer code can enqueue
// events inside a RunInTx closure without being passed the publisher
// explicitly.
func WithEventPublisher(ctx context.Context, pub EventPublisher) context.Context {
	return context.WithValue(ctx, eventPublisherKey{}, pub)
}

// EventPublisherFromContext retrieves the EventPublisher stored by
// WithEventPublisher, if any.
func EventPublisherFromContext(ctx context.Context) (EventPublisher, bool) {
	pub, ok := ctx.Value(eventPublisherKey{}).(EventPublisher)
	return pub, ok
}
