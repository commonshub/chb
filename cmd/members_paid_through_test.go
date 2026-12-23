package cmd

import (
	"testing"

	odoosource "github.com/CommonsHub/chb/providers/odoo"
)

// Odoo closes a subscription left unpaid and does not reopen it once paid.
func TestClosedSubscriptionPaidThrough(t *testing.T) {
	inv := func(date, payment string) odoosource.MembershipInvoice {
		x := odoosource.MembershipInvoice{Date: date, DueDate: date, State: "posted", PaymentState: payment, Amount: 100}
		if payment == "not_paid" {
			x.Residual = 100
		}
		return x
	}
	refund := func(date string) odoosource.MembershipInvoice {
		x := inv(date, "paid")
		x.Refund = true
		return x
	}
	canceled := inv("2026-11-08", "not_paid")
	canceled.State = "cancel"
	type invs = []odoosource.MembershipInvoice
	cases := []struct {
		name, interval, ref   string
		invoices              invs
		status, since, reason string
	}{
		{"paid after it was closed", "year", "2026-12-23", invs{inv("2026-06-10", "paid")}, "active", "", "paid_through"},
		{"last day", "year", "2027-06-09", invs{inv("2026-06-10", "paid")}, "active", "", "paid_through"},
		{"period over", "year", "2027-06-10", invs{inv("2026-06-10", "paid")}, "lapsed", "2027-06-10", "ended"},
		{"never paid", "year", "2026-12-23", invs{inv("2026-06-10", "not_paid")}, "lapsed", "2026-06-29", "ended"},
		{"renewal unpaid", "year", "2026-12-23", invs{inv("2025-12-04", "paid"), inv("2026-12-04", "not_paid")}, "lapsed", "2026-06-29", "ended"},
		{"another invoice overdue", "year", "2026-12-23", invs{inv("2026-01-07", "paid"), inv("2026-04-21", "not_paid")}, "lapsed", "2026-06-29", "ended"},
		{"refunded", "year", "2026-12-23", invs{inv("2026-06-10", "paid"), refund("2026-06-20")}, "lapsed", "2026-06-29", "ended"},
		{"reversed and invoiced again", "year", "2026-12-23", invs{inv("2026-06-01", "reversed"), refund("2026-06-02"), inv("2026-06-10", "paid")}, "active", "", "paid_through"},
		{"renewal canceled, old period over", "year", "2026-12-23", invs{inv("2025-11-04", "paid"), canceled}, "lapsed", "2026-11-04", "ended"},
		{"monthly", "month", "2026-07-20", invs{inv("2026-06-10", "paid")}, "lapsed", "2026-07-10", "ended"},
	}
	for _, c := range cases {
		sub := providerSubscription{OdooState: "6_churn", Status: "churned", EndDate: "2026-06-29", Interval: c.interval, Invoices: c.invoices}
		status, since, _, reason, _ := odooMemberStatusDetail(sub, c.ref)
		if status != c.status || since != c.since || reason != c.reason {
			t.Errorf("%s: got %s/%s/%s, want %s/%s/%s", c.name, status, since, reason, c.status, c.since, c.reason)
		}
	}
	// An open subscription is not concerned: unpaid past the grace period is lapsed.
	open := providerSubscription{OdooState: "3_progress", Interval: "year", Invoices: invs{inv("2026-01-01", "paid"), inv("2026-06-10", "not_paid")}}
	if s, _, _ := odooMemberStatus(open, "2026-12-23"); s != "lapsed" {
		t.Errorf("open and unpaid: %s", s)
	}
}
