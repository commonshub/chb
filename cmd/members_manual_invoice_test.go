package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	odoosource "github.com/CommonsHub/chb/providers/odoo"
)

// A closed (churned) Odoo subscription stays active while the partner is
// invoiced by hand: a paid coworking invoice within 62 days of refDate.
func TestOdooChurnedButInvoicedByHand(t *testing.T) {
	paid := func(id int, date string) odoosource.MembershipInvoice {
		return odoosource.MembershipInvoice{ID: id, Date: date, State: "posted", PaymentState: "paid", Amount: 302.5}
	}
	churned := providerSubscription{ID: "odoo-28", Source: "odoo", EmailHash: "rcr", FirstName: "Réseau", LastName: "ASBL",
		IsCompany: true, OdooState: "6_churn", Status: "churned", EndDate: "2026-05-18", CreatedAt: "2024-01-01"}

	cases := []struct {
		name     string
		invoices []odoosource.MembershipInvoice
		ref      string
		status   string
		since    string
		reason   string
	}{
		{"recent paid coworking invoice", []odoosource.MembershipInvoice{paid(1, "2026-10-01"), paid(2, "2026-11-01")}, "2026-12-08", "active", "", "invoiced_by_hand"},
		{"exactly 62 days", []odoosource.MembershipInvoice{paid(2, "2026-10-07")}, "2026-12-08", "active", "", "invoiced_by_hand"},
		{"older than 62 days", []odoosource.MembershipInvoice{paid(2, "2026-10-06")}, "2026-12-08", "lapsed", "2026-12-07", "ended"},
		{"unpaid invoice does not count", []odoosource.MembershipInvoice{{ID: 3, Date: "2026-11-01", State: "posted", PaymentState: "not_paid", Residual: 302.5}}, "2026-12-08", "lapsed", "2026-05-18", "ended"},
		{"in_payment counts", []odoosource.MembershipInvoice{{ID: 4, Date: "2026-11-01", State: "posted", PaymentState: "in_payment"}}, "2026-12-08", "active", "", "invoiced_by_hand"},
		{"draft does not count", []odoosource.MembershipInvoice{{ID: 5, Date: "2026-11-01", State: "draft", PaymentState: "paid"}}, "2026-12-08", "lapsed", "2026-05-18", "ended"},
		{"future invoice does not count", []odoosource.MembershipInvoice{paid(6, "2026-12-20")}, "2026-12-08", "lapsed", "2026-05-18", "ended"},
		{"no hand invoice", nil, "2026-12-08", "lapsed", "2026-05-18", "ended"},
	}
	for _, c := range cases {
		sub := churned
		sub.ManualInvoices = c.invoices
		status, since, _, reason, _ := odooMemberStatusDetail(sub, c.ref)
		if status != c.status || since != c.since || reason != c.reason {
			t.Errorf("%s: got %s/%s/%s, want %s/%s/%s", c.name, status, since, reason, c.status, c.since, c.reason)
		}
	}

	// In the month's members: active in December, invoiced by hand.
	sub := churned
	sub.ManualInvoices = []odoosource.MembershipInvoice{paid(2, "2026-11-01")}
	members, _ := mergeProviderSnapshotsAt([]providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub}}}, 2026, 11)
	if len(members) != 1 || members[0].Status != "active" || members[0].StatusReason != "invoiced_by_hand" {
		t.Fatalf("want one active member invoiced by hand, got %+v", members)
	}
	// Lapsed once the last invoice is too old: listed in the month it
	// lapses (62 days after the last invoice), gone the month after.
	sub.ManualInvoices = []odoosource.MembershipInvoice{paid(2, "2026-08-01")}
	members, _ = mergeProviderSnapshotsAt([]providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub}}}, 2026, 9)
	if len(members) != 1 || members[0].Status != "active" {
		t.Fatalf("September: want active, got %+v", members)
	}
	members, _ = mergeProviderSnapshotsAt([]providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub}}}, 2026, 10)
	if len(members) != 1 || members[0].Status != "lapsed" || members[0].StatusSince != "2026-10-02" {
		t.Fatalf("October: want lapsed since 2026-10-02, got %+v", members)
	}
	members, _ = mergeProviderSnapshotsAt([]providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub}}}, 2026, 11)
	if len(members) != 0 {
		t.Fatalf("November: want no member, got %+v", members)
	}
}

// A member organisation's contacts' email hashes are in the members (and
// stewards) tier, never in public.
func TestContactEmailHashesTiers(t *testing.T) {
	sub := providerSubscription{ID: "odoo-28", Source: "odoo", EmailHash: "orghash", FirstName: "Réseau", LastName: "ASBL",
		IsCompany: true, IsOrganization: true, OdooState: "3_progress", Plan: "monthly", CreatedAt: "2024-01-01",
		ContactEmailHashes: []string{"contacthash1", "contacthash2"}}
	members, _ := mergeProviderSnapshotsAt([]providerSnapshot{{Provider: "odoo", Subscriptions: []providerSubscription{sub}}}, 2026, 11)
	f := MembersOutputFile{Members: members}

	mem := membersFileForAudience(f, AudienceMembers)
	if len(mem.Members) != 1 || len(mem.Members[0].Accounts.ContactEmailHashes) != 2 {
		t.Fatalf("members tier: want 2 contact hashes, got %+v", mem.Members)
	}
	if st := membersFileForAudience(f, AudienceStewards); len(st.Members[0].Accounts.ContactEmailHashes) != 2 {
		t.Fatal("stewards tier: want the contact hashes")
	}
	pub := membersFileForAudience(f, AudiencePublic)
	if len(pub.Members) != 1 {
		t.Fatalf("public: want the organisation listed, got %+v", pub.Members)
	}
	data, _ := json.Marshal(pub)
	for _, leak := range []string{"contactEmailHashes", "contacthash1", "orghash"} {
		if strings.Contains(string(data), leak) {
			t.Errorf("public tier leaks %q: %s", leak, data)
		}
	}
	data, _ = json.Marshal(mem)
	if !strings.Contains(string(data), `"contactEmailHashes":["contacthash1","contacthash2"]`) {
		t.Errorf("members tier JSON: %s", data)
	}
}

// A lapsed coworking subscription does not hide an active Stripe
// membership of the same person; an active one is the source of truth, and
// a lapsed membership subscription still wins (Odoo first).
func TestLapsedCoworkingDoesNotShadowStripe(t *testing.T) {
	stripe := providerSubscription{ID: "sub_y", Source: "stripe", EmailHash: "y", FirstName: "Yas", Status: "active", Plan: "monthly", CreatedAt: "2025-01-01"}
	run := func(odoo providerSubscription) Member {
		members, _ := mergeProviderSnapshotsAt([]providerSnapshot{
			{Provider: "odoo", Subscriptions: []providerSubscription{odoo}},
			{Provider: "stripe", Subscriptions: []providerSubscription{stripe}},
		}, 2026, 11)
		if len(members) != 1 {
			t.Fatalf("want one member, got %+v", members)
		}
		return members[0]
	}
	churnedCowork := providerSubscription{ID: "odoo-168", Source: "odoo", EmailHash: "y", FirstName: "Yas", OdooState: "6_churn", Coworking: true, CreatedAt: "2025-02-01"}
	if m := run(churnedCowork); m.ID != "sub_y" || m.Status != "active" {
		t.Errorf("lapsed coworking must not hide Stripe: %+v", m)
	}
	activeCowork := providerSubscription{ID: "odoo-221", Source: "odoo", EmailHash: "y", FirstName: "Yas", OdooState: "3_progress", Coworking: true, CreatedAt: "2025-02-01"}
	if m := run(activeCowork); m.ID != "odoo-221" || m.Status != "active" {
		t.Errorf("active coworking comes from Odoo: %+v", m)
	}
	churnedMembership := churnedCowork
	churnedMembership.Coworking = false
	if m := run(churnedMembership); m.ID != "odoo-168" || m.Status != "lapsed" {
		t.Errorf("a lapsed membership subscription stays the source of truth: %+v", m)
	}
}
