package consumer

// Envelope source constants for the upstream services that publish to the
// notification-router's intake queues. Consumers route exclusively on
// env.Type (not env.Source), so these constants exist to give any future
// source-validation or allow-list code a single source of truth rather than
// scattered string literals.
const (
	// SourceIAMAuth is the envelope source emitted by the IAM Auth Service
	// on iam.auth.events (PasswordReset, MFAEnrolled, AccountLockedOut).
	SourceIAMAuth = "iam-auth"

	// SourceIAMMembership is the envelope source emitted by the IAM
	// Org-Membership Service on iam.membership.events
	// (DeptMembership*, TenantRole*, MembershipRevoked, UserProvisioned).
	SourceIAMMembership = "iam-org-membership"

	// SourceIAMTenant is the envelope source emitted by the IAM Tenant
	// Service on iam.tenant.events
	// (TrialStarted, TenantSuspended, TenantReactivated).
	SourceIAMTenant = "iam-org-membership"

	// SourceIAMUser is the envelope source emitted by the IAM User Profile
	// Service on iam.user.events (UserUpdated).
	SourceIAMUser = "iam-user-profile"

	// SourceIAMDelegation is the envelope source emitted by the IAM
	// Delegation Service on iam.delegation.events
	// (DelegationStarted/Ended/ReviewRequested/EscalationRequested).
	SourceIAMDelegation = "iam-delegation"

	// SourceWorkflow is the envelope source emitted by the Workflow Service
	// on wf-workflow-events (WorkflowTask*).
	SourceWorkflow = "wf-workflow"

	// SourceTender is the envelope source emitted by the Tender Service on
	// tender.events (TenderReceived, TenderWon, etc.).
	SourceTender = "tender"

	// SourceCommercialBilling is the envelope source emitted by the Billing
	// Service on billing.events
	// (TenantPaymentPastDue, TenantSubscriptionCancelled, etc.).
	SourceCommercialBilling = "commercial-billing"

	// SourceCommercialUsageMetering is the envelope source emitted by the
	// Usage & Metering Service on usage.events (quota events).
	SourceCommercialUsageMetering = "commercial-usage-metering"

	// SourceLLM is the envelope source emitted by the LLM Generation Service
	// on llm.generation.events
	// (OutlineReady, GenerationCompleted, GenerationFailed, etc.).
	SourceLLM = "llm-generation"
)
