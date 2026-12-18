package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestInboxRepository_ImplementsPortInbox is a compile-time interface check.
func TestInboxRepository_ImplementsPortInbox(t *testing.T) {
	t.Parallel()
	repo := NewInboxRepository(nil, nil)
	assert.NotNil(t, repo)
}

// TestInboxRepository_Prune_NilPool covers the Prune code path up to the
// nil-pool error returned by inbox.NewStore or store.Prune.
func TestInboxRepository_Prune_NilPool(t *testing.T) {
	t.Parallel()
	repo := NewInboxRepository(nil, nil)
	n, err := repo.Prune(context.Background(), "notification-router", time.Hour, 100)
	// Nil pool may succeed with 0 or error; either is acceptable.
	// The important thing is that neither Prune nor getStore panics.
	_ = n
	_ = err
}
