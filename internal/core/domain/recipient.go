package domain

import "github.com/google/uuid"

// Recipient holds the resolved identity and delivery preferences for a single
// notification target. The service resolves one Recipient per user per event
// before the write transaction.
type Recipient struct {
	UserID      uuid.UUID
	Email       string
	Locale      string
	Status      string           // "active" | "suspended" | "left"
	Preferences map[Channel]bool // channel → enabled
}
