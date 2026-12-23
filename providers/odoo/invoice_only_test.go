package odoo

import "testing"

func TestInvoiceOnlyMembers(t *testing.T) {
	products := []MembershipProduct{{ID: 111, Interval: "year"}, {ID: 104, Interval: "year"}}
	ref := func(id float64) []interface{} { return []interface{}{id, "x"} }
	move := func(id float64, payment string) map[string]interface{} {
		return map[string]interface{}{"id": id, "invoice_date": "2026-12-05", "state": "posted", "payment_state": payment, "move_type": "out_invoice", "amount_total": 100.0}
	}
	partner := func(id float64, name string) map[string]interface{} {
		return map[string]interface{}{"id": id, "name": name, "email": "p@example.com", "is_company": true, "commercial_partner_id": ref(id)}
	}
	partners := map[int]map[string]interface{}{1: partner(1, "Ann Example"), 2: partner(2, "Not Paid"), 3: partner(3, "Subscribed"), 4: partner(4, "A Company")}
	orders := []map[string]interface{}{{"id": 9.0, "partner_id": ref(3), "subscription_state": "3_progress"}}
	got := invoiceOnlyMembers(products, "https://x.odoo.com", "salt", orders, partners, MembershipExtras{
		MemberInvoices:  map[int][]map[string]interface{}{1: {move(11, "paid")}, 2: {move(12, "not_paid")}, 3: {move(13, "paid")}, 4: {move(14, "paid")}},
		InvoiceTemplate: map[int]int{11: 111, 12: 111, 13: 111, 14: 104},
	})
	if len(got) != 2 || got[0].ID != "odoo-partner-1" || got[1].ID != "odoo-partner-4" {
		t.Fatalf("only who paid, without a subscription: %+v", got)
	}
	if got[0].CurrentPeriodEnd != "2027-12-05" || !got[0].InvoiceOnly {
		t.Errorf("a year from the invoice: %+v", got[0])
	}
	// Ticked as a company in Odoo, on the individuals' plan: a person, never named in public.
	if got[0].IsCompany || got[0].IsOrganization || !got[1].IsCompany {
		t.Errorf("person and organisation: %v %v %v", got[0].IsCompany, got[0].IsOrganization, got[1].IsCompany)
	}
}
