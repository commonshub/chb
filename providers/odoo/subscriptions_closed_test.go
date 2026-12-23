package odoo

import "testing"

// A closed subscription lists what it owes and its credit notes too; an open one only its paid invoices.
func TestClosedSubscriptionListsUnpaidInvoices(t *testing.T) {
	products := []MembershipProduct{{ID: 94, Interval: "year"}}
	move := func(id float64, date, payment, kind string) map[string]interface{} {
		return map[string]interface{}{"id": id, "invoice_date": date, "state": "posted", "payment_state": payment, "move_type": kind, "amount_total": 100.0}
	}
	paid := map[int]map[string]interface{}{1: move(1, "2026-02-01", "paid", "out_invoice"), 3: move(3, "2026-03-01", "paid", "out_refund")}
	all := map[int]map[string]interface{}{1: paid[1], 2: move(2, "2026-04-01", "not_paid", "out_invoice"), 3: paid[3]}
	partners := map[int]map[string]interface{}{7: {"id": 7.0, "name": "Ann Example", "email": "ann@example.com"}}
	for state, want := range map[string]int{"6_churn": 3, "3_progress": 2} {
		orders := []map[string]interface{}{{"id": 28.0, "partner_id": []interface{}{7.0, "Ann Example"}, "subscription_state": state, "invoice_ids": []interface{}{1.0, 2.0, 3.0}}}
		snap := buildMembershipSnapshot(products, "https://x.odoo.com", "salt", orders, partners, paid, map[int]int{28: 94}, MembershipExtras{Invoices: all})
		if len(snap.Subscriptions) != 1 || len(snap.Subscriptions[0].Invoices) != want {
			t.Fatalf("%s: %+v", state, snap.Subscriptions)
		}
		s := snap.Subscriptions[0]
		if s.LatestPayment == nil || s.LatestPayment.Date == "2026-04-01" {
			t.Errorf("%s: an unpaid invoice is not a payment: %+v", state, s.LatestPayment)
		}
		for _, inv := range s.Invoices {
			if inv.Refund != (inv.ID == 3) {
				t.Errorf("%s: refund flag of %d: %v", state, inv.ID, inv.Refund)
			}
		}
	}
}
