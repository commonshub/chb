package odoo

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBuildMembershipSnapshotManualInvoicesAndContacts(t *testing.T) {
	products := []MembershipProduct{{ID: 94, Name: "Monthly Individual Membership", Interval: "month"}}
	orders := []map[string]interface{}{{
		"id": float64(28), "name": "S00028", "partner_id": []interface{}{float64(127), "Réseau ASBL"},
		"subscription_state": "6_churn", "start_date": "2024-01-01", "recurring_monthly": float64(250),
		"invoice_ids": []interface{}{float64(10), float64(11)}, "end_date": "2026-05-18",
	}}
	partners := map[int]map[string]interface{}{127: {"id": float64(127), "name": "Réseau ASBL", "email": "admin@example.org", "is_company": true,
		"commercial_partner_id": []interface{}{float64(127), "Réseau ASBL"}}}
	invoiceMap := map[int]map[string]interface{}{10: {"id": float64(10), "invoice_date": "2026-04-01", "payment_state": "paid", "state": "posted"}}
	move := func(id int, date string) map[string]interface{} {
		return map[string]interface{}{"id": float64(id), "invoice_date": date, "payment_state": "paid", "state": "posted", "amount_total": 302.5}
	}
	extras := MembershipExtras{
		ContactEmails:   map[int][]string{127: {"Contact@Example.org", "contact@example.org ", "admin@example.org"}},
		PartnerInvoices: map[int][]map[string]interface{}{127: {move(11, "2026-04-15"), move(47631, "2026-11-01"), move(46095, "2026-10-01"), move(47631, "2026-11-01")}},
	}
	snap := buildMembershipSnapshot(products, "https://x.odoo.com", "salt", orders, partners, invoiceMap, map[int]int{28: 94}, extras)
	if len(snap.Subscriptions) != 1 {
		t.Fatalf("want 1 subscription, got %d", len(snap.Subscriptions))
	}
	sub := snap.Subscriptions[0]
	var ids []int
	for _, inv := range sub.ManualInvoices {
		ids = append(ids, inv.ID)
	}
	// Own invoice 11 excluded, 47631 deduped, sorted by date.
	if len(ids) != 2 || ids[0] != 46095 || ids[1] != 47631 {
		t.Errorf("manual invoices: got %v", ids)
	}
	// Contacts: one distinct hash (case/space-insensitive), the partner's own excluded.
	if len(sub.ContactEmailHashes) != 1 || sub.ContactEmailHashes[0] != hashEmail("contact@example.org", "salt") {
		t.Errorf("contact hashes: got %v", sub.ContactEmailHashes)
	}
	data, _ := json.Marshal(snap)
	if strings.Contains(strings.ToLower(string(data)), "contact@example.org") {
		t.Error("snapshot must never carry a plain contact email")
	}
}
