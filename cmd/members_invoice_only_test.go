package cmd

import (
	"testing"

	odoosource "github.com/CommonsHub/chb/providers/odoo"
)

func TestInvoiceOnlyMembers(t *testing.T) {
	paid := func(date string) []odoosource.MembershipInvoice {
		return []odoosource.MembershipInvoice{{ID: 1, Date: date, DueDate: date, State: "posted", PaymentState: "paid", Amount: 100, Interval: "year"}}
	}
	sub := func(id, date string) providerSubscription {
		return providerSubscription{ID: id, Source: "odoo", EmailHash: id, FirstName: id, Status: "churned", Interval: "year", Plan: "yearly", CreatedAt: "2025-01-01", InvoiceOnly: true, Invoices: paid(date)}
	}
	snaps := []providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub("now", "2025-12-05"), sub("over", "2024-10-03")}}}
	members, _ := mergeProviderSnapshotsAt(snaps, 2026, 1)
	if len(members) != 1 || members[0].ID != "now" || members[0].Status != "active" {
		t.Fatalf("a member while the paid year runs, not listed after: %+v", members)
	}
	// Also paying on Stripe: that subscription is the one shown.
	snaps = append(snaps, providerSnapshot{Provider: "stripe", Subscriptions: []providerSubscription{{ID: "sub_x", Source: "stripe", EmailHash: "now", Status: "active", CreatedAt: "2025-01-01"}}})
	if members, _ = mergeProviderSnapshotsAt(snaps, 2026, 1); len(members) != 1 || members[0].ID != "sub_x" {
		t.Fatalf("Stripe's running subscription wins: %+v", members)
	}
}

func TestYearInvoicedByHand(t *testing.T) {
	sub := func(interval string) providerSubscription {
		return providerSubscription{OdooState: "6_churn", EndDate: "2026-04-10", ManualInvoices: []odoosource.MembershipInvoice{{Date: "2026-04-17", State: "posted", PaymentState: "paid", Interval: interval}}}
	}
	for _, c := range []struct{ interval, ref, want string }{
		{"year", "2027-04-16", "active"}, {"year", "2027-04-17", "lapsed"},
		{"month", "2026-06-18", "active"}, {"month", "2026-06-19", "lapsed"},
	} {
		if s, _, _ := odooMemberStatus(sub(c.interval), c.ref); s != c.want {
			t.Errorf("%s on %s: %s, want %s", c.interval, c.ref, s, c.want)
		}
	}
}
