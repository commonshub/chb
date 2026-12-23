package cmd

// Member status, with Odoo subscriptions as the source of truth.
//
//   - active: an Odoo subscription in progress with no invoice unpaid past
//     its due date (Stripe: active / trialing);
//   - grace: an invoice unpaid past its due date, or the subscription
//     paused — a member for 15 more days (graceEndsAt), then lapsed
//     (Stripe: past_due / paused / unpaid);
//   - lapsed: churned or closed, or grace expired (Stripe: canceled).
//     Except when paid through: Odoo closes a subscription whose invoice
//     stays unpaid and does not reopen it when the money arrives, so a
//     closed one stays active (reason paid_through) until the end of the
//     period its last paid invoice covers (closedPaidThrough), as a
//     canceled Stripe subscription does.
//     Except when invoiced by hand: an Odoo subscription that would be
//     lapsed stays active (reason invoiced_by_hand) while its partner, or
//     the partner's company, has a posted, paid customer invoice for a
//     membership product dated within the last 62 days (manualInvoices);
//     it lapses 62 days after the last one, or a year after it when that
//     was for a yearly membership. Only membership products
//     count: being a customer (coworking, rooms, …) is not membership.
//
// Someone who paid an invoice for a membership without any subscription in
// Odoo (invoiceOnly) is active until that period ends, by the same rule as
// a closed subscription, and not listed otherwise.
//
// The status depends on the date, so it is computed at generate time from
// the raw snapshot (providers/odoo/…/subscriptions.json), for the month's
// last day (today for the current month). A member in both Odoo and Stripe
// (same email hash) is taken from Odoo; disagreements are listed for
// stewards in members.json "mismatches".

import (
	"sort"
	"strings"
	"time"
)

const membershipGraceDays = 15

// manualInvoiceActiveDays: how long a paid hand-made invoice keeps a closed
// Odoo subscription active (a monthly invoice, with a month of slack).
const manualInvoiceActiveDays = 62

// MemberMismatch: Odoo and Stripe disagree about a member (stewards only).
type MemberMismatch struct {
	Kind         string `json:"kind"` // status_differs, no_odoo_subscription
	Name         string `json:"name"`
	EmailHash    string `json:"emailHash"`
	OdooStatus   string `json:"odooStatus,omitempty"`
	StripeStatus string `json:"stripeStatus,omitempty"`
	OdooURL      string `json:"odooUrl,omitempty"`
	StripeURL    string `json:"stripeUrl,omitempty"`
}

func addDays(date string, days int) string {
	t, err := time.Parse("2006-01-02", firstN(date, 10))
	if err != nil {
		return ""
	}
	return t.AddDate(0, 0, days).Format("2006-01-02")
}

func firstN(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// odooMemberStatus: status, since and graceEndsAt of an Odoo subscription
// on refDate (YYYY-MM-DD).
func odooMemberStatus(sub providerSubscription, refDate string) (status, since, graceEnds string) {
	status, since, graceEnds, _, _ = odooMemberStatusDetail(sub, refDate)
	return
}

// odooMemberStatusDetail also returns why (payment_failed, paused, ended)
// and the overdue invoice's structured communication.
func odooMemberStatusDetail(sub providerSubscription, refDate string) (status, since, graceEnds, reason, paymentRef string) {
	status, since, graceEnds, reason, paymentRef = odooSubscriptionStatus(sub, refDate)
	if status != "lapsed" {
		return
	}
	if until := closedPaidThrough(sub, refDate); until > refDate {
		return "active", "", "", "paid_through", paymentRef
	} else if until > since {
		since = until // lapsed when the paid period ended, not when closed
	}
	// Invoiced by hand for a year: runs a year.
	if until := yearInvoicedByHand(sub, refDate); until > refDate {
		return "active", "", "", "invoiced_by_hand", paymentRef
	} else if until > since {
		since = until
	}
	last := latestManualPaidInvoice(sub, refDate)
	if last == "" {
		return
	}
	if last >= addDays(refDate, -manualInvoiceActiveDays) {
		return "active", "", "", "invoiced_by_hand", paymentRef
	}
	// Lapsed once the last hand-made invoice is too old.
	if until := addDays(last, manualInvoiceActiveDays); until > since {
		since = until
	}
	return
}

// yearInvoicedByHand: until when the newest paid yearly membership invoiced
// by hand runs ("" if none).
func yearInvoicedByHand(sub providerSubscription, refDate string) string {
	yearly := providerSubscription{}
	for _, inv := range sub.ManualInvoices {
		if inv.Interval == "year" {
			yearly.ManualInvoices = append(yearly.ManualInvoices, inv)
		}
	}
	t, err := time.Parse("2006-01-02", latestManualPaidInvoice(yearly, refDate))
	if err != nil {
		return ""
	}
	return t.AddDate(1, 0, 0).Format("2006-01-02")
}

// closedPaidThrough: until when (YYYY-MM-DD) a closed Odoo subscription is
// paid: its newest paid invoice's date plus one interval. "" when it is not
// closed, never paid, refunded since (a credit note), or when another
// invoice is unpaid past its due date.
func closedPaidThrough(sub providerSubscription, refDate string) string {
	if sub.OdooState != "6_churn" && sub.Status != "churned" {
		return ""
	}
	paid, refunded := "", ""
	for _, inv := range sub.Invoices {
		d := firstN(inv.Date, 10)
		if d == "" || d > refDate || (inv.State != "" && inv.State != "posted") {
			continue
		}
		switch {
		case inv.Refund:
			if d > refunded {
				refunded = d
			}
		case inv.PaymentState == "paid" || inv.PaymentState == "in_payment":
			if d > paid {
				paid = d
			}
		case inv.PaymentState == "reversed" || inv.Residual <= 0.005:
		default:
			due := firstN(inv.DueDate, 10)
			if due == "" {
				due = d
			}
			if due < refDate {
				return ""
			}
		}
	}
	if paid == "" || refunded >= paid {
		return ""
	}
	t, err := time.Parse("2006-01-02", paid)
	if err != nil {
		return ""
	}
	if sub.Interval == "year" {
		return t.AddDate(1, 0, 0).Format("2006-01-02")
	}
	return t.AddDate(0, 1, 0).Format("2006-01-02")
}

// latestManualPaidInvoice: the date of the newest posted, paid hand-made
// invoice dated on or before refDate ("" if none).
func latestManualPaidInvoice(sub providerSubscription, refDate string) string {
	best := ""
	for _, inv := range sub.ManualInvoices {
		if inv.State != "" && inv.State != "posted" {
			continue
		}
		if inv.PaymentState != "paid" && inv.PaymentState != "in_payment" {
			continue
		}
		d := firstN(inv.Date, 10)
		if d != "" && d <= refDate && d > best {
			best = d
		}
	}
	return best
}

// odooSubscriptionStatus: the status from the subscription alone.
func odooSubscriptionStatus(sub providerSubscription, refDate string) (status, since, graceEnds, reason, paymentRef string) {
	if sub.OdooState == "6_churn" || sub.Status == "churned" {
		return "lapsed", firstN(sub.EndDate, 10), "", "ended", latestPaymentReference(sub)
	}
	// The oldest posted invoice still unpaid past its due date.
	oldestDue := ""
	for _, inv := range sub.Invoices {
		if inv.State != "" && inv.State != "posted" {
			continue
		}
		switch inv.PaymentState {
		case "paid", "in_payment", "reversed":
			continue
		}
		if inv.Residual <= 0.005 {
			continue
		}
		due := firstN(inv.DueDate, 10)
		if due == "" {
			due = firstN(inv.Date, 10)
		}
		if due != "" && due < refDate && (oldestDue == "" || due < oldestDue) {
			oldestDue = due
			paymentRef = inv.PaymentReference
		}
	}
	start := oldestDue
	reason = "payment_failed"
	if start == "" && (sub.OdooState == "4_paused" || sub.Status == "paused") {
		reason = "paused"
		start = firstN(sub.CurrentPeriodEnd, 10) // next invoice date
		if start == "" || start > refDate {
			start = refDate
		}
	}
	if paymentRef == "" {
		paymentRef = latestPaymentReference(sub)
	}
	if start == "" {
		return "active", "", "", "", paymentRef
	}
	graceEnds = addDays(start, membershipGraceDays)
	if graceEnds != "" && refDate > graceEnds {
		return "lapsed", graceEnds, "", "ended", paymentRef
	}
	return "grace", start, graceEnds, reason, paymentRef
}

// latestPaymentReference: the structured communication of the newest
// invoice that has one (Odoo's partner-based reference stays the same).
func latestPaymentReference(sub providerSubscription) string {
	best, ref := "", ""
	for _, inv := range sub.Invoices {
		if inv.PaymentReference != "" && inv.Date >= best {
			best, ref = inv.Date, inv.PaymentReference
		}
	}
	return ref
}

func stripeMemberStatus(status string) string {
	switch status {
	case "active", "trialing":
		return "active"
	case "past_due", "paused", "unpaid", "incomplete":
		return "grace"
	}
	return "lapsed"
}

// mergeProviderSnapshotsAt builds the month's members (Odoo first, then
// Stripe-only members) and the Odoo/Stripe mismatches.
func mergeProviderSnapshotsAt(snapshots []providerSnapshot, year, month int) ([]Member, []MemberMismatch) {
	monthStart := time.Date(year, time.Month(month), 1, 0, 0, 0, 0, time.UTC)
	refDate := monthStart.AddDate(0, 1, -1).Format("2006-01-02")
	if today := time.Now().In(BrusselsTZ()).Format("2006-01-02"); today < refDate {
		refDate = today
	}
	monthStartStr := monthStart.Format("2006-01-02")

	var odooSubs, stripeSubs []providerSubscription
	for _, snap := range snapshots {
		for _, sub := range snap.Subscriptions {
			if snap.Provider == "stripe" || sub.Source == "stripe" {
				stripeSubs = append(stripeSubs, sub)
			} else {
				odooSubs = append(odooSubs, sub)
			}
		}
	}
	toMember := func(sub providerSubscription, status, since, graceEnds string) Member {
		// A full name only for a verified organisation: the Odoo partner
		// is a company, or the name carries a legal form. The plan alone
		// (an individual on the non-profit plan) does not make anyone an
		// organisation: individuals are never named in public, and the
		// members tier shows first names only.
		orgName := ""
		if full := strings.TrimSpace(sub.FirstName + " " + sub.LastName); sub.IsCompany || nameHasLegalForm(full) {
			orgName = full
		}
		return Member{
			OrganizationName:   orgName,
			ID:                 sub.ID,
			Source:             sub.Source,
			Accounts:           MemberAccounts{EmailHash: sub.EmailHash, Discord: sub.Discord, NameTokens: sub.NameTokens, EmailHint: sub.EmailHint, ContactEmailHashes: sub.ContactEmailHashes},
			FirstName:          sub.FirstName,
			Plan:               sub.Plan,
			Amount:             sub.Amount,
			Interval:           sub.Interval,
			Status:             status,
			CurrentPeriodStart: sub.CurrentPeriodStart,
			CurrentPeriodEnd:   sub.CurrentPeriodEnd,
			LatestPayment:      sub.LatestPayment,
			SubscriptionURL:    sub.SubscriptionURL,
			CreatedAt:          sub.CreatedAt,
			IsOrganization:     sub.IsOrganization,
			StatusSince:        since,
			GraceEndsAt:        graceEnds,
			OdooPartnerID:      sub.OdooPartnerID,
		}
	}

	seen := map[string]Member{}
	odooStatus := map[string]string{}
	odooURL := map[string]string{}
	runningOnStripe := map[string]bool{}
	for _, sub := range stripeSubs {
		if stripeMemberStatus(sub.Status) != "lapsed" {
			runningOnStripe[sub.EmailHash] = true
		}
	}
	for _, sub := range odooSubs {
		if sub.InvoiceOnly && runningOnStripe[sub.EmailHash] {
			continue // a subscription says more than an invoice
		}
		status, since, graceEnds, reason, payRef := odooMemberStatusDetail(sub, refDate)
		// Without a subscription: a member while a paid invoice runs, nothing to say otherwise.
		if sub.InvoiceOnly && status != "active" {
			continue
		}
		// A member who lapsed before this month is not one of its members.
		if status == "lapsed" && since != "" && since < monthStartStr {
			continue
		}
		key := sub.EmailHash
		if prev, ok := seen[key]; ok && statusRank(prev.Status) >= statusRank(status) {
			continue // several subscriptions: keep the best standing
		}
		m := toMember(sub, status, since, graceEnds)
		m.StatusReason, m.PaymentReference = reason, payRef
		seen[key] = m
		odooStatus[key] = status
		odooURL[key] = sub.SubscriptionURL
	}

	var mismatches []MemberMismatch
	for _, sub := range stripeSubs {
		status := stripeMemberStatus(sub.Status)
		paidThrough := status == "lapsed" && firstN(sub.CurrentPeriodEnd, 10) > refDate
		if paidThrough {
			status = "active" // cancelled, but paid until the period ends
		}
		key := sub.EmailHash
		name := strings.TrimSpace(sub.FirstName + " " + sub.LastName)
		if _, ok := odooStatus[key]; ok && sub.StripeCustomerID != "" {
			// The member's Stripe customer, for the renew link.
			m := seen[key]
			if m.StripeCustomerID == "" {
				m.StripeCustomerID = sub.StripeCustomerID
				seen[key] = m
			}
		}
		if m, ok := seen[key]; ok && sub.CancelsOn != "" && m.CancelsOn == nil {
			// Cancelled from the website: the Stripe subscription stops
			// at period end, whichever source the member came from.
			c := sub.CancelsOn
			m.CancelsOn = &c
			seen[key] = m
		}
		if os, ok := odooStatus[key]; ok {
			if os != status {
				mismatches = append(mismatches, MemberMismatch{Kind: "status_differs", Name: name, EmailHash: key,
					OdooStatus: os, StripeStatus: status, OdooURL: odooURL[key], StripeURL: sub.SubscriptionURL})
			}
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		if status != "lapsed" {
			mismatches = append(mismatches, MemberMismatch{Kind: "no_odoo_subscription", Name: name, EmailHash: key,
				StripeStatus: status, StripeURL: sub.SubscriptionURL})
		}
		m := toMember(sub, status, "", "")
		m.StripeCustomerID = sub.StripeCustomerID
		if sub.CancelsOn != "" {
			c := sub.CancelsOn
			m.CancelsOn = &c
		}
		switch sub.Status {
		case "paused":
			m.StatusReason = "paused"
		case "past_due", "unpaid", "incomplete":
			m.StatusReason = "payment_failed"
		case "canceled", "incomplete_expired":
			if !paidThrough {
				m.StatusReason = "ended"
				m.StatusSince = firstN(sub.CurrentPeriodEnd, 10)
			}
		}
		seen[key] = m
	}

	var result []Member
	for _, m := range seen {
		result = append(result, m)
	}
	// Sort by createdAt, then id: map order must not leak into the file
	// (it would move the tier hashes in hashes.json between runs).
	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAt != result[j].CreatedAt {
			return result[i].CreatedAt < result[j].CreatedAt
		}
		return result[i].ID < result[j].ID
	})
	sort.Slice(mismatches, func(i, j int) bool {
		if mismatches[i].Kind != mismatches[j].Kind {
			return mismatches[i].Kind < mismatches[j].Kind
		}
		return mismatches[i].EmailHash < mismatches[j].EmailHash
	})
	return result, mismatches
}

func statusRank(s string) int {
	switch s {
	case "active":
		return 3
	case "grace":
		return 2
	case "lapsed":
		return 1
	}
	return 0
}
