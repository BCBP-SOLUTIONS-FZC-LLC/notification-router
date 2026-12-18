package port

import "context"

// SuppressionRepository is the read-only port for the email_suppressions
// table. Access goes through the SECURITY DEFINER function
// email_suppression_find so the notification_router application role does not
// require a direct SELECT grant on the table.
type SuppressionRepository interface {
	// IsSuppressed returns true when the given email address is present on the
	// suppression list (bounced, unsubscribed, or manually suppressed). The
	// caller must check this before writing an email delivery row. A database
	// error is returned as (false, err) — callers should treat an error as a
	// non-suppression and proceed, logging the failure, to avoid dropping
	// legitimate email deliveries on transient errors.
	IsSuppressed(ctx context.Context, email string) (bool, error)
}
