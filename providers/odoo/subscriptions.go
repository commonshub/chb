package odoo

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/CommonsHub/chb/providers"
)

type MembershipProduct struct {
	ID       int
	Name     string
	Interval string
}

type MembershipAmount struct {
	Value    float64 `json:"value"`
	Decimals int     `json:"decimals"`
	Currency string  `json:"currency"`
}

type MembershipPayment struct {
	Date   string           `json:"date"`
	Amount MembershipAmount `json:"amount"`
	Status string           `json:"status"`
	URL    string           `json:"url,omitempty"`
}

type MembershipSubscription struct {
	ID                 string             `json:"id"`
	Source             string             `json:"source"`
	EmailHash          string             `json:"emailHash"`
	FirstName          string             `json:"firstName"`
	LastName           string             `json:"lastName"`
	NameTokens         []string           `json:"nameTokens,omitempty"`
	EmailHint          string             `json:"emailHint,omitempty"`
	Plan               string             `json:"plan"`
	Amount             MembershipAmount   `json:"amount"`
	Interval           string             `json:"interval"`
	Status             string             `json:"status"`
	CurrentPeriodStart string             `json:"currentPeriodStart"`
	CurrentPeriodEnd   string             `json:"currentPeriodEnd"`
	LatestPayment      *MembershipPayment `json:"latestPayment"`
	SubscriptionURL    string             `json:"subscriptionUrl,omitempty"`
	CreatedAt          string             `json:"createdAt"`
	Discord            *string            `json:"discord"`
	IsOrganization     bool               `json:"isOrganization,omitempty"`
	ProductID          interface{}        `json:"productId,omitempty"`
	// Raw Odoo subscription data; generate derives active / grace / lapsed
	// from it at generation time (the status depends on the date).
	OdooState     string              `json:"odooState,omitempty"` // 3_progress, 4_paused, 6_churn, …
	EndDate       string              `json:"endDate,omitempty"`
	OdooPartnerID int                 `json:"odooPartnerId,omitempty"`
	IsCompany     bool                `json:"isCompany,omitempty"` // the Odoo partner is a company (not the plan)
	Invoices      []MembershipInvoice `json:"invoices,omitempty"`
	// ManualInvoices: recent paid customer invoices of the partner (or its
	// commercial company) with a membership product line that
	// are not invoices of this subscription — a membership invoiced by
	// hand after the subscription was closed keeps it active.
	ManualInvoices []MembershipInvoice `json:"manualInvoices,omitempty"`
	// ContactEmailHashes: salted email hashes (hashEmail) of a company
	// partner's child contacts, so a contact of a member organisation is
	// recognised by email. Never plain emails.
	ContactEmailHashes []string `json:"contactEmailHashes,omitempty"`
	// InvoiceOnly: no subscription in Odoo, only invoices for a membership
	// product. A member while the last paid one runs, not listed otherwise.
	InvoiceOnly bool `json:"invoiceOnly,omitempty"`
}

// ManualInvoiceLookbackDays: how far back the snapshot looks for invoices
// issued by hand: a yearly membership runs a year from its invoice.
const ManualInvoiceLookbackDays = 400

// MembershipExtras: partner data fetched next to the subscriptions.
type MembershipExtras struct {
	// ContactEmails: company partner id → its child contacts' emails.
	ContactEmails map[int][]string
	// Invoices: every invoice of the subscriptions, paid or not. Closed
	// subscriptions list them all: whether one is still paid through also
	// depends on what they owe. Open ones list only the paid ones.
	Invoices map[int]map[string]interface{}
	// PartnerInvoices: commercial partner id → its paid customer invoices
	// with a membership product line (account.move records).
	PartnerInvoices map[int][]map[string]interface{}
	// MemberInvoices: partner id → every recent posted invoice and credit
	// note with a membership product line, paid or not.
	MemberInvoices map[int][]map[string]interface{}
	// InvoiceTemplate: invoice id → the membership product on it.
	InvoiceTemplate map[int]int
}

// MembershipInvoice is one invoice of a subscription.
type MembershipInvoice struct {
	ID           int     `json:"id"`
	Date         string  `json:"date"`
	DueDate      string  `json:"dueDate,omitempty"`
	State        string  `json:"state,omitempty"`        // posted, draft, cancel
	PaymentState string  `json:"paymentState,omitempty"` // not_paid, partial, in_payment, paid, reversed
	Amount       float64 `json:"amount"`
	Residual     float64 `json:"residual"`
	// PaymentReference: the structured communication (+++…+++) Odoo puts
	// on the invoice; reminders quote it for bank transfers.
	PaymentReference string `json:"paymentReference,omitempty"`
	// Refund: a credit note (out_refund), not an invoice.
	Refund bool `json:"refund,omitempty"`
	// Interval (month, year) of the membership product, on invoices made by hand.
	Interval string `json:"interval,omitempty"`
}

type MembershipSnapshot struct {
	Provider      string                   `json:"provider"`
	FetchedAt     string                   `json:"fetchedAt"`
	Subscriptions []MembershipSubscription `json:"subscriptions"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    struct {
			Debug string `json:"debug"`
		} `json:"data"`
	} `json:"error"`
}

var sourceEmailPattern = regexp.MustCompile(`(?i)\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b`)

// BuildMembershipSnapshot fetches the subscriptions of the membership
// products, with the partners' recent hand-made invoices for those products
// and, for companies, their contacts' email hashes. Read-only. Only
// membership products count: being a customer (coworking, rooms, …) does
// not make anyone a member.
func BuildMembershipSnapshot(products []MembershipProduct, odooURL, login, password, salt string) (MembershipSnapshot, error) {
	db := dbFromURL(odooURL)
	empty := MembershipSnapshot{Provider: Source, FetchedAt: time.Now().UTC().Format(time.RFC3339)}

	uid, err := auth(odooURL, db, login, password)
	if err != nil {
		return empty, err
	}

	templateIDs := make([]interface{}, len(products))
	for i, p := range products {
		templateIDs[i] = p.ID
	}

	ppResult, err := exec(odooURL, db, uid, password, "product.product", "search",
		[]interface{}{[]interface{}{[]interface{}{"product_tmpl_id", "in", templateIDs}}}, nil)
	if err != nil {
		return empty, fmt.Errorf("product search: %w", err)
	}
	var ppIDs []int
	_ = json.Unmarshal(ppResult, &ppIDs)
	if len(ppIDs) == 0 {
		return empty, nil
	}

	ppIDsIface := intSliceToIface(ppIDs)
	orderResult, err := exec(odooURL, db, uid, password, "sale.order", "search",
		[]interface{}{[]interface{}{
			[]interface{}{"is_subscription", "=", true},
			[]interface{}{"order_line.product_id", "in", ppIDsIface},
			[]interface{}{"subscription_state", "in", []string{"3_progress", "4_paused", "6_churn"}},
		}}, nil)
	if err != nil {
		return empty, fmt.Errorf("order search: %w", err)
	}
	var orderIDs []int
	_ = json.Unmarshal(orderResult, &orderIDs)
	if len(orderIDs) == 0 {
		return empty, nil
	}

	orderFields := []string{"id", "name", "partner_id", "subscription_state", "start_date", "next_invoice_date", "recurring_monthly", "invoice_ids", "order_line"}
	// end_date exists on subscription orders in recent Odoo versions; only
	// ask for it when this database has it.
	if fg, ferr := exec(odooURL, db, uid, password, "sale.order", "fields_get", []interface{}{[]string{"end_date"}}, map[string]interface{}{"attributes": []string{"type"}}); ferr == nil {
		var defs map[string]interface{}
		if json.Unmarshal(fg, &defs) == nil {
			if _, ok := defs["end_date"]; ok {
				orderFields = append(orderFields, "end_date")
			}
		}
	}
	ordersRaw, err := exec(odooURL, db, uid, password, "sale.order", "read", []interface{}{intSliceToIface(orderIDs)}, map[string]interface{}{
		"fields": orderFields,
	})
	if err != nil {
		return empty, fmt.Errorf("order read: %w", err)
	}
	var orders []map[string]interface{}
	_ = json.Unmarshal(ordersRaw, &orders)

	partnerIDs := map[int]bool{}
	invoiceIDs := map[int]bool{}
	lineIDs := map[int]bool{}
	for _, order := range orders {
		if pid, ok := order["partner_id"].([]interface{}); ok && len(pid) > 0 {
			partnerIDs[int(pid[0].(float64))] = true
		}
		for _, id := range floatList(order["invoice_ids"]) {
			invoiceIDs[id] = true
		}
		for _, id := range floatList(order["order_line"]) {
			lineIDs[id] = true
		}
	}

	invoiceMap := map[int]map[string]interface{}{} // the paid ones
	allInvoices := map[int]map[string]interface{}{}
	if len(invoiceIDs) > 0 {
		invRaw, err := exec(odooURL, db, uid, password, "account.move", "read", []interface{}{mapKeys(invoiceIDs)}, map[string]interface{}{
			"fields": []string{"id", "invoice_date", "invoice_date_due", "amount_total", "amount_residual", "payment_state", "state", "payment_reference", "move_type"},
		})
		if err == nil {
			var invs []map[string]interface{}
			_ = json.Unmarshal(invRaw, &invs)
			for _, inv := range invs {
				allInvoices[int(inv["id"].(float64))] = inv
				paymentState, _ := inv["payment_state"].(string)
				if paymentState != "paid" && paymentState != "in_payment" {
					continue
				}
				invoiceMap[int(inv["id"].(float64))] = inv
			}
		}
	}

	// Every recent invoice for a membership product, with or without a subscription.
	since := time.Now().AddDate(0, 0, -ManualInvoiceLookbackDays).Format("2006-01-02")
	mRaw, err := exec(odooURL, db, uid, password, "account.move", "search_read", []interface{}{[]interface{}{
		[]interface{}{"move_type", "in", []string{"out_invoice", "out_refund"}},
		[]interface{}{"state", "=", "posted"},
		[]interface{}{"invoice_line_ids.product_id", "in", ppIDsIface},
		[]interface{}{"invoice_date", ">=", since},
	}}, map[string]interface{}{"fields": []string{"id", "invoice_date", "invoice_date_due", "amount_total", "amount_residual", "payment_state", "state", "payment_reference", "move_type", "partner_id", "commercial_partner_id"}})
	if err != nil {
		return empty, fmt.Errorf("membership invoice search: %w", err)
	}
	var memberMoves []map[string]interface{}
	_ = json.Unmarshal(mRaw, &memberMoves)
	moveIDs := map[int]bool{}
	for _, mv := range memberMoves {
		moveIDs[int(mv["id"].(float64))] = true
		if pid := refID(mv["partner_id"]); pid > 0 {
			partnerIDs[pid] = true
		}
	}

	partnerMap := map[int]map[string]interface{}{}
	if len(partnerIDs) > 0 {
		pRaw, err := exec(odooURL, db, uid, password, "res.partner", "read", []interface{}{mapKeys(partnerIDs)}, map[string]interface{}{
			"fields": []string{"id", "name", "email", "is_company", "commercial_partner_id"},
		})
		if err == nil {
			var partners []map[string]interface{}
			_ = json.Unmarshal(pRaw, &partners)
			for _, p := range partners {
				partnerMap[int(p["id"].(float64))] = p
			}
		}
	}

	orderToTemplate := map[int]int{}
	if len(lineIDs) > 0 {
		linesRaw, err := exec(odooURL, db, uid, password, "sale.order.line", "read", []interface{}{mapKeys(lineIDs)}, map[string]interface{}{
			"fields": []string{"id", "order_id", "product_id"},
		})
		if err == nil {
			var lines []map[string]interface{}
			_ = json.Unmarshal(linesRaw, &lines)
			productIDs := map[int]bool{}
			ordersByProduct := map[int][]int{}
			for _, line := range lines {
				orderRef, ok1 := line["order_id"].([]interface{})
				productRef, ok2 := line["product_id"].([]interface{})
				if !ok1 || !ok2 || len(orderRef) == 0 || len(productRef) == 0 {
					continue
				}
				orderID := int(orderRef[0].(float64))
				productID := int(productRef[0].(float64))
				productIDs[productID] = true
				ordersByProduct[productID] = append(ordersByProduct[productID], orderID)
			}
			ppRaw, err := exec(odooURL, db, uid, password, "product.product", "read", []interface{}{mapKeys(productIDs)}, map[string]interface{}{
				"fields": []string{"id", "product_tmpl_id"},
			})
			if err == nil {
				var productsRaw []map[string]interface{}
				_ = json.Unmarshal(ppRaw, &productsRaw)
				for _, product := range productsRaw {
					productID := int(product["id"].(float64))
					tmplRef, ok := product["product_tmpl_id"].([]interface{})
					if !ok || len(tmplRef) == 0 {
						continue
					}
					tmplID := int(tmplRef[0].(float64))
					for _, configured := range products {
						if configured.ID == tmplID {
							for _, orderID := range ordersByProduct[productID] {
								orderToTemplate[orderID] = tmplID
							}
						}
					}
				}
			}
		}
	}

	extras := MembershipExtras{ContactEmails: map[int][]string{}, PartnerInvoices: map[int][]map[string]interface{}{}, Invoices: allInvoices, MemberInvoices: map[int][]map[string]interface{}{}, InvoiceTemplate: map[int]int{}}
	companyIDs := map[int]bool{}
	commercialIDs := map[int]bool{}
	for id, p := range partnerMap {
		if isCo, _ := p["is_company"].(bool); isCo {
			companyIDs[id] = true
		}
		commercialIDs[commercialPartnerID(p, id)] = true
	}
	if len(companyIDs) > 0 {
		cRaw, err := exec(odooURL, db, uid, password, "res.partner", "search_read", []interface{}{[]interface{}{
			[]interface{}{"parent_id", "in", mapKeys(companyIDs)},
			[]interface{}{"email", "!=", false},
		}}, map[string]interface{}{"fields": []string{"id", "parent_id", "email"}})
		if err != nil {
			return empty, fmt.Errorf("contact search: %w", err)
		}
		var contacts []map[string]interface{}
		_ = json.Unmarshal(cRaw, &contacts)
		for _, c := range contacts {
			parent, ok := c["parent_id"].([]interface{})
			email, _ := c["email"].(string)
			if !ok || len(parent) == 0 || strings.TrimSpace(email) == "" {
				continue
			}
			pid := int(parent[0].(float64))
			extras.ContactEmails[pid] = append(extras.ContactEmails[pid], email)
		}
	}
	for _, mv := range memberMoves {
		if pid := refID(mv["partner_id"]); pid > 0 {
			extras.MemberInvoices[pid] = append(extras.MemberInvoices[pid], mv)
		}
		paid := mv["payment_state"] == "paid" || mv["payment_state"] == "in_payment"
		if cid := refID(mv["commercial_partner_id"]); commercialIDs[cid] && paid && mv["move_type"] == "out_invoice" {
			extras.PartnerInvoices[cid] = append(extras.PartnerInvoices[cid], mv)
		}
	}
	if len(moveIDs) > 0 {
		variants := map[int]int{}
		vRaw, err := exec(odooURL, db, uid, password, "product.product", "read", []interface{}{ppIDsIface}, map[string]interface{}{"fields": []string{"id", "product_tmpl_id"}})
		if err != nil {
			return empty, fmt.Errorf("product read: %w", err)
		}
		var vs []map[string]interface{}
		_ = json.Unmarshal(vRaw, &vs)
		for _, v := range vs {
			variants[int(v["id"].(float64))] = refID(v["product_tmpl_id"])
		}
		lRaw, err := exec(odooURL, db, uid, password, "account.move.line", "search_read", []interface{}{[]interface{}{
			[]interface{}{"move_id", "in", mapKeys(moveIDs)},
			[]interface{}{"product_id", "in", ppIDsIface},
		}}, map[string]interface{}{"fields": []string{"move_id", "product_id"}})
		if err != nil {
			return empty, fmt.Errorf("membership invoice lines: %w", err)
		}
		var ls []map[string]interface{}
		_ = json.Unmarshal(lRaw, &ls)
		for _, l := range ls {
			extras.InvoiceTemplate[refID(l["move_id"])] = variants[refID(l["product_id"])]
		}
	}

	return buildMembershipSnapshot(products, odooURL, salt, orders, partnerMap, invoiceMap, orderToTemplate, extras), nil
}

// commercialPartnerID: the partner's commercial entity (its company), or
// the partner itself.
func commercialPartnerID(partner map[string]interface{}, partnerID int) int {
	if ref, ok := partner["commercial_partner_id"].([]interface{}); ok && len(ref) > 0 {
		if f, ok := ref[0].(float64); ok && f > 0 {
			return int(f)
		}
	}
	return partnerID
}

// refID: the id of a many2one value ([id, name]), 0 when empty.
func refID(v interface{}) int {
	if ref, ok := v.([]interface{}); ok && len(ref) > 0 {
		if f, ok := ref[0].(float64); ok {
			return int(f)
		}
	}
	return 0
}

func invoiceFromRecord(id int, inv map[string]interface{}) MembershipInvoice {
	d, _ := inv["invoice_date"].(string)
	due, _ := inv["invoice_date_due"].(string)
	st, _ := inv["state"].(string)
	ps, _ := inv["payment_state"].(string)
	amt, _ := inv["amount_total"].(float64)
	res, _ := inv["amount_residual"].(float64)
	ref, _ := inv["payment_reference"].(string)
	mt, _ := inv["move_type"].(string)
	return MembershipInvoice{ID: id, Date: d, DueDate: due, State: st, PaymentState: ps, Amount: amt, Residual: res, PaymentReference: ref, Refund: mt == "out_refund"}
}

func buildMembershipSnapshot(products []MembershipProduct, odooURL, salt string, orders []map[string]interface{}, partnerMap, invoiceMap map[int]map[string]interface{}, orderToTemplate map[int]int, extras MembershipExtras) MembershipSnapshot {
	var subs []MembershipSubscription
	for _, order := range orders {
		orderID := int(order["id"].(float64))
		partnerID := 0
		if pid, ok := order["partner_id"].([]interface{}); ok && len(pid) > 0 {
			partnerID = int(pid[0].(float64))
		}
		partner := partnerMap[partnerID]
		if partner == nil {
			continue
		}

		email, _ := partner["email"].(string)
		emailHash := email
		if email != "" {
			emailHash = hashEmail(email, salt)
		} else {
			emailHash = fmt.Sprintf("odoo-noemail-%d", orderID)
		}

		partnerName, _ := partner["name"].(string)
		firstName, lastName := splitSourceName(partnerName)
		nameTokens := providers.NameTokens(strings.Join(sourceEmailPattern.Split(partnerName, -1), " "), salt)
		isCompany, _ := partner["is_company"].(bool)

		tmplID := orderToTemplate[orderID]
		interval := "month"
		for _, product := range products {
			if product.ID == tmplID {
				interval = product.Interval
				break
			}
		}

		subState, _ := order["subscription_state"].(string)
		status := "active"
		switch subState {
		case "4_paused":
			status = "paused"
		case "6_churn":
			status = "churned"
		}
		endDate, _ := order["end_date"].(string)
		var invoices []MembershipInvoice
		if invIDs, ok := order["invoice_ids"].([]interface{}); ok {
			for _, iid := range invIDs {
				inv := invoiceMap[int(iid.(float64))]
				if inv == nil && subState == "6_churn" {
					inv = extras.Invoices[int(iid.(float64))]
				}
				if inv == nil {
					continue
				}
				invoices = append(invoices, invoiceFromRecord(int(iid.(float64)), inv))
			}
		}
		// The partner's other paid invoices for these products, minus the
		// subscription's own (all of them, paid or not).
		ownInvoice := map[int]bool{}
		for _, id := range floatList(order["invoice_ids"]) {
			ownInvoice[id] = true
		}
		var manualInvoices []MembershipInvoice
		for _, mv := range extras.PartnerInvoices[commercialPartnerID(partner, partnerID)] {
			f, ok := mv["id"].(float64)
			if !ok || ownInvoice[int(f)] {
				continue
			}
			ownInvoice[int(f)] = true // dedupe
			inv := invoiceFromRecord(int(f), mv)
			inv.Interval = intervalOf(products, extras.InvoiceTemplate[int(f)])
			manualInvoices = append(manualInvoices, inv)
		}
		sort.Slice(manualInvoices, func(i, j int) bool {
			if manualInvoices[i].Date != manualInvoices[j].Date {
				return manualInvoices[i].Date < manualInvoices[j].Date
			}
			return manualInvoices[i].ID < manualInvoices[j].ID
		})
		var contactHashes []string
		if isCompany {
			seenHash := map[string]bool{emailHash: true}
			for _, ce := range extras.ContactEmails[partnerID] {
				if strings.TrimSpace(ce) == "" {
					continue
				}
				h := hashEmail(ce, salt)
				if !seenHash[h] {
					seenHash[h] = true
					contactHashes = append(contactHashes, h)
				}
			}
			sort.Strings(contactHashes)
		}

		recurringMonthly, _ := order["recurring_monthly"].(float64)
		totalAmount := recurringMonthly
		if interval == "year" {
			totalAmount = recurringMonthly * 12
		}

		startDate, _ := order["start_date"].(string)
		nextInvoice, _ := order["next_invoice_date"].(string)

		var latestPayment *MembershipPayment
		if invIDs, ok := order["invoice_ids"].([]interface{}); ok {
			var bestDate string
			for _, iid := range invIDs {
				inv := invoiceMap[int(iid.(float64))]
				if inv == nil {
					continue
				}
				invDate, _ := inv["invoice_date"].(string)
				if invDate > bestDate {
					bestDate = invDate
					invAmount, _ := inv["amount_total"].(float64)
					latestPayment = &MembershipPayment{
						Date:   invDate,
						Amount: MembershipAmount{Value: invAmount, Decimals: 2, Currency: "EUR"},
						Status: "succeeded",
						URL:    fmt.Sprintf("%s/web#id=%d&model=account.move&view_type=form", odooURL, int(iid.(float64))),
					}
				}
			}
		}

		isOrg := isCompany || tmplID == 104
		subs = append(subs, MembershipSubscription{
			ID:                 fmt.Sprintf("odoo-%d", orderID),
			Source:             Source,
			EmailHash:          emailHash,
			FirstName:          firstName,
			LastName:           lastName,
			NameTokens:         nameTokens,
			EmailHint:          providers.EmailHint(email),
			Plan:               interval + "ly",
			Amount:             MembershipAmount{Value: math.Round(totalAmount*100) / 100, Decimals: 2, Currency: "EUR"},
			Interval:           interval,
			Status:             status,
			CurrentPeriodStart: startDate,
			CurrentPeriodEnd:   nextInvoice,
			LatestPayment:      latestPayment,
			SubscriptionURL:    fmt.Sprintf("%s/web#id=%d&model=sale.order&view_type=form", odooURL, orderID),
			CreatedAt:          startDate,
			IsOrganization:     isOrg,
			ProductID:          tmplID,
			OdooState:          subState,
			EndDate:            endDate,
			OdooPartnerID:      partnerID,
			IsCompany:          isCompany,
			Invoices:           invoices,
			ManualInvoices:     manualInvoices,
			ContactEmailHashes: contactHashes,
		})
	}
	subs = append(subs, invoiceOnlyMembers(products, odooURL, salt, orders, partnerMap, extras)...)

	return MembershipSnapshot{
		Provider:      Source,
		FetchedAt:     time.Now().UTC().Format(time.RFC3339),
		Subscriptions: subs,
	}
}

func intervalOf(products []MembershipProduct, tmplID int) string {
	for _, p := range products {
		if p.ID == tmplID {
			return p.Interval
		}
	}
	return ""
}

// invoiceOnlyMembers: partners who paid for a membership product and never
// had a subscription in Odoo (nor their company). Raw, like the rest:
// generate decides who is a member on its date.
func invoiceOnlyMembers(products []MembershipProduct, odooURL, salt string, orders []map[string]interface{}, partnerMap map[int]map[string]interface{}, extras MembershipExtras) []MembershipSubscription {
	subscribed := map[int]bool{}
	for _, o := range orders {
		if pid := refID(o["partner_id"]); pid > 0 {
			subscribed[pid] = true
			subscribed[commercialPartnerID(partnerMap[pid], pid)] = true
		}
	}
	ids := []int{}
	for pid := range extras.MemberInvoices {
		ids = append(ids, pid)
	}
	sort.Ints(ids)
	var out []MembershipSubscription
	for _, pid := range ids {
		partner := partnerMap[pid]
		if partner == nil || subscribed[pid] || subscribed[commercialPartnerID(partner, pid)] {
			continue
		}
		var invoices []MembershipInvoice
		for _, mv := range extras.MemberInvoices[pid] {
			id := int(mv["id"].(float64))
			inv := invoiceFromRecord(id, mv)
			inv.Interval = intervalOf(products, extras.InvoiceTemplate[id])
			invoices = append(invoices, inv)
		}
		sort.Slice(invoices, func(i, j int) bool {
			if invoices[i].Date != invoices[j].Date {
				return invoices[i].Date < invoices[j].Date
			}
			return invoices[i].ID < invoices[j].ID
		})
		var last *MembershipInvoice
		for i := range invoices {
			if inv := &invoices[i]; !inv.Refund && inv.Interval != "" && (inv.PaymentState == "paid" || inv.PaymentState == "in_payment") {
				last = inv
			}
		}
		if last == nil {
			continue // never paid: not a member
		}
		date, err := time.Parse("2006-01-02", last.Date)
		if err != nil {
			continue
		}
		end := date.AddDate(0, 1, 0)
		if last.Interval == "year" {
			end = date.AddDate(1, 0, 0)
		}
		email, _ := partner["email"].(string)
		emailHash := fmt.Sprintf("odoo-noemail-partner-%d", pid)
		if strings.TrimSpace(email) != "" {
			emailHash = hashEmail(email, salt)
		}
		name, _ := partner["name"].(string)
		firstName, lastName := splitSourceName(name)
		isCompany, _ := partner["is_company"].(bool)
		tmplID := extras.InvoiceTemplate[last.ID]
		amount := MembershipAmount{Value: last.Amount, Decimals: 2, Currency: "EUR"}
		link := fmt.Sprintf("%s/web#id=%d&model=account.move&view_type=form", odooURL, last.ID)
		var contactHashes []string
		seen := map[string]bool{emailHash: true}
		for _, ce := range extras.ContactEmails[pid] {
			if h := hashEmail(ce, salt); !seen[h] {
				seen[h] = true
				contactHashes = append(contactHashes, h)
			}
		}
		sort.Strings(contactHashes)
		out = append(out, MembershipSubscription{
			ID:                 fmt.Sprintf("odoo-partner-%d", pid),
			Source:             Source,
			EmailHash:          emailHash,
			FirstName:          firstName,
			LastName:           lastName,
			NameTokens:         providers.NameTokens(strings.Join(sourceEmailPattern.Split(name, -1), " "), salt),
			EmailHint:          providers.EmailHint(email),
			Plan:               last.Interval + "ly",
			Amount:             amount,
			Interval:           last.Interval,
			Status:             "churned", // nothing renews it: it runs until its paid period ends
			CurrentPeriodStart: last.Date,
			CurrentPeriodEnd:   end.Format("2006-01-02"),
			LatestPayment:      &MembershipPayment{Date: last.Date, Amount: amount, Status: "succeeded", URL: link},
			SubscriptionURL:    link,
			CreatedAt:          invoices[0].Date,
			IsOrganization:     tmplID == 104,
			ProductID:          tmplID,
			OdooPartnerID:      pid,
			// Individuals are often ticked as companies in Odoo: the full name
			// (public for organisations) only for the organisations' product, and not
			// for a person with theirs in brackets ("Ann Example (Her NGO)").
			IsCompany:          isCompany && tmplID == 104 && !strings.Contains(name, "("),
			Invoices:           invoices,
			ContactEmailHashes: contactHashes,
			InvoiceOnly:        true,
		})
	}
	return out
}

// rpcMaxRetries / rpcRetryBaseDelay control how long we wait when Odoo
// returns an HTTP 429 (SaaS rate limit). Each retry doubles the delay,
// capped at 30s — total budget ~63s with the default settings, enough to
// ride out the usual 30–60s burst window Odoo SaaS imposes.
const rpcMaxRetries = 5
const rpcRetryBaseDelay = 2 * time.Second

// rpcHTTPClient bounds every JSON-RPC request with a per-call deadline.
// Go's http.Post uses http.DefaultClient, which has NO timeout: a SaaS
// instance that accepts the TCP connection but never sends a response body
// would hang the caller indefinitely. Under `chb sync` that freezes the
// whole hourly cron on whatever step it reached (e.g. "verifying cache
// freshness"), which is exactly the failure this guards against. A finite
// deadline turns the stall into a clean, surfaced error (handled by
// friendlyOdooNetworkError) so the run fails fast and the next cron retries.
//
// The default is generous enough for large paginated reads; override with
// ODOO_RPC_TIMEOUT_SECONDS for an unusually slow instance (0 / unset uses
// the default).
const defaultRPCHTTPTimeout = 120 * time.Second

var rpcHTTPClient = &http.Client{Timeout: resolveRPCHTTPTimeout()}

func resolveRPCHTTPTimeout() time.Duration {
	if v := strings.TrimSpace(os.Getenv("ODOO_RPC_TIMEOUT_SECONDS")); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return defaultRPCHTTPTimeout
}

func rpc(odooURL, service, method string, args []interface{}) (json.RawMessage, error) {
	payload := map[string]interface{}{
		"jsonrpc": "2.0",
		"method":  "call",
		"params": map[string]interface{}{
			"service": service,
			"method":  method,
			"args":    args,
		},
		"id": time.Now().UnixNano(),
	}
	data, _ := json.Marshal(payload)

	delay := rpcRetryBaseDelay
	for attempt := 0; ; attempt++ {
		resp, err := rpcHTTPClient.Post(odooURL+"/jsonrpc", "application/json", bytes.NewReader(data))
		if err != nil {
			return nil, friendlyOdooNetworkError(odooURL, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		// HTTP 429: Odoo SaaS rate-limit. Honour Retry-After when present,
		// otherwise back off exponentially. Don't surface the HTML page —
		// that's noise; the operator wants to know "we're being throttled,
		// waiting Ns".
		if resp.StatusCode == 429 && attempt < rpcMaxRetries {
			wait := delay
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if secs, err := time.ParseDuration(ra + "s"); err == nil && secs > 0 {
					wait = secs
				}
			}
			if wait > 30*time.Second {
				wait = 30 * time.Second
			}
			time.Sleep(wait)
			delay *= 2
			continue
		}

		var rpcResp rpcResponse
		if err := json.Unmarshal(body, &rpcResp); err != nil {
			if resp.StatusCode == 429 {
				return nil, fmt.Errorf("rate-limited by Odoo (HTTP 429) after %d retries — try again in a minute", attempt)
			}
			return nil, friendlyOdooTransportError(odooURL, resp.StatusCode, body)
		}
		return handleRPCResponse(rpcResp)
	}
}

// friendlyOdooNetworkError turns the raw transport error (DNS failure,
// connection refused, TLS error, timeout) into a one-line actionable
// message that names the host and points at the env var to fix.
func friendlyOdooNetworkError(odooURL string, err error) error {
	host := odooURL
	if u, perr := url.Parse(odooURL); perr == nil && u.Host != "" {
		host = u.Host
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "no such host"), strings.Contains(msg, "dns"):
		return fmt.Errorf("Odoo host %s cannot be resolved (DNS lookup failed). "+
			"Check ODOO_URL in $APP_DATA_DIR/settings/config.env", host)
	case strings.Contains(msg, "connection refused"):
		return fmt.Errorf("Odoo at %s refused the connection — the service may be down", host)
	case strings.Contains(msg, "deadline exceeded"), strings.Contains(msg, "timeout"):
		return fmt.Errorf("Odoo at %s timed out — the instance is slow or unreachable; try again in a moment", host)
	case strings.Contains(msg, "x509"), strings.Contains(msg, "tls"), strings.Contains(msg, "certificate"):
		return fmt.Errorf("Odoo at %s has a TLS/certificate problem: %v", host, err)
	}
	return fmt.Errorf("could not reach Odoo at %s: %v", host, err)
}

// friendlyOdooTransportError turns a non-JSON RPC response into an
// actionable error string. Detects the common SaaS failure modes
// (deleted instance redirect, generic 404, login form, server error)
// so operators don't have to wade through HTML to figure out what
// went wrong. Falls back to a truncated preview when nothing matches.
func friendlyOdooTransportError(odooURL string, status int, body []byte) error {
	host := odooURL
	if u, err := url.Parse(odooURL); err == nil && u.Host != "" {
		host = u.Host
	}
	preview := strings.ToLower(string(body))

	// Odoo SaaS serves a JS redirect to /typo when the subdomain doesn't
	// exist anymore (instance deleted or never existed). The body looks
	// like `<script>window.location = 'https://www.odoo.com/typo?…'</script>`.
	if status == 404 && strings.Contains(preview, "odoo.com/typo") {
		return fmt.Errorf("Odoo instance %s does not exist (or has been removed). "+
			"Check ODOO_URL in $APP_DATA_DIR/settings/config.env, "+
			"or pass --odoo-url=<other-instance> for this call", host)
	}
	if status == 404 {
		return fmt.Errorf("Odoo URL %s returned 404 — the JSON-RPC endpoint is not reachable at this host. "+
			"Verify ODOO_URL points at a live Odoo instance", odooURL)
	}
	// HTML login form ⇒ the host is alive but the request didn't auth.
	// Usually a wrong DB or session expiry.
	if strings.Contains(preview, "<title>odoo") || strings.Contains(preview, "name=\"login\"") {
		return fmt.Errorf("Odoo at %s returned an HTML login page instead of JSON-RPC — "+
			"the database name is likely wrong (set --odoo-db or ODOO_DATABASE)", host)
	}
	if status >= 500 {
		return fmt.Errorf("Odoo at %s is unhealthy (HTTP %d) — try again in a moment", host, status)
	}
	// Generic fallback: short preview, no HTML noise.
	snippet := strings.Join(strings.Fields(string(body)), " ")
	if len(snippet) > 160 {
		snippet = snippet[:160] + "…"
	}
	return fmt.Errorf("Odoo at %s returned an unexpected response (HTTP %d): %s", host, status, snippet)
}

// handleRPCResponse extracts the result or formats the Odoo-side error.
// Split out from rpc() so the retry loop above stays linear.
func handleRPCResponse(rpcResp rpcResponse) (json.RawMessage, error) {
	if rpcResp.Error != nil {
		msg := rpcResp.Error.Message
		if rpcResp.Error.Data.Debug != "" {
			// The debug field is a Python traceback. The most informative
			// line is the last non-empty one (the actual exception
			// message). Walk back to skip trailing blanks.
			lines := strings.Split(rpcResp.Error.Data.Debug, "\n")
			for i := len(lines) - 1; i >= 0; i-- {
				if s := strings.TrimSpace(lines[i]); s != "" {
					msg = s
					break
				}
			}
		}
		if msg == "" {
			msg = "(empty error response)"
		}
		return nil, friendlyOdooRPCError(msg)
	}
	return rpcResp.Result, nil
}

// friendlyOdooRPCError takes the (often Python-traceback) error string
// Odoo returns inside a JSON-RPC envelope and turns the common ones into
// short actionable messages. Unrecognised errors fall through with a
// neutral "odoo error: ..." prefix so the original info is still there.
func friendlyOdooRPCError(msg string) error {
	low := strings.ToLower(msg)
	// `psycopg2.OperationalError: ... database "X" does not exist`
	if strings.Contains(low, "database") && strings.Contains(low, "does not exist") {
		if m := dbNameInError.FindStringSubmatch(msg); len(m) > 1 {
			return fmt.Errorf("Odoo database %q does not exist on this server. "+
				"Set ODOO_DATABASE (or pass --odoo-db=<name>) to a valid DB", m[1])
		}
		return fmt.Errorf("Odoo database does not exist on this server. " +
			"Set ODOO_DATABASE (or pass --odoo-db=<name>) to a valid DB")
	}
	// AccessDenied / wrong credentials
	if strings.Contains(low, "access denied") || strings.Contains(low, "accessdenied") ||
		strings.Contains(low, "invalid login") || strings.Contains(low, "wrong login/password") {
		return fmt.Errorf("Odoo rejected the credentials — check ODOO_LOGIN and ODOO_PASSWORD")
	}
	return fmt.Errorf("odoo error: %s", msg)
}

var dbNameInError = regexp.MustCompile(`database\s+"([^"]+)"\s+does not exist`)

func RPC(odooURL, service, method string, args []interface{}) (json.RawMessage, error) {
	return rpc(odooURL, service, method, args)
}

func dbFromURL(odooURL string) string {
	u := strings.TrimPrefix(odooURL, "https://")
	u = strings.TrimPrefix(u, "http://")
	u = strings.Split(u, ".")[0]
	return u
}

func DBFromURL(odooURL string) string {
	return dbFromURL(odooURL)
}

func auth(odooURL, db, login, password string) (int, error) {
	result, err := rpc(odooURL, "common", "authenticate", []interface{}{
		db, login, password, map[string]interface{}{},
	})
	if err != nil {
		return 0, err
	}
	var uid int
	if err := json.Unmarshal(result, &uid); err != nil || uid == 0 {
		return 0, fmt.Errorf("Odoo rejected the credentials — check ODOO_LOGIN and ODOO_PASSWORD (login=%s, db=%s)", login, db)
	}
	return uid, nil
}

func Auth(odooURL, db, login, password string) (int, error) {
	return auth(odooURL, db, login, password)
}

func exec(odooURL, db string, uid int, password, model, method string, args []interface{}, kwargs map[string]interface{}) (json.RawMessage, error) {
	callArgs := []interface{}{db, uid, password, model, method, args}
	if kwargs == nil {
		kwargs = map[string]interface{}{}
	}
	callArgs = append(callArgs, kwargs)
	return rpc(odooURL, "object", "execute_kw", callArgs)
}

func Exec(odooURL, db string, uid int, password, model, method string, args []interface{}, kwargs map[string]interface{}) (json.RawMessage, error) {
	return exec(odooURL, db, uid, password, model, method, args, kwargs)
}

func intSliceToIface(ids []int) []interface{} {
	out := make([]interface{}, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

func mapKeys(m map[int]bool) []interface{} {
	out := make([]interface{}, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func floatList(v interface{}) []int {
	var out []int
	items, ok := v.([]interface{})
	if !ok {
		return out
	}
	for _, x := range items {
		if f, ok := x.(float64); ok {
			out = append(out, int(f))
		}
	}
	return out
}

func hashEmail(email, salt string) string {
	h := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(email)) + salt))
	return fmt.Sprintf("%x", h)
}

func splitSourceName(name string) (string, string) {
	sanitized := strings.Join(sourceEmailPattern.Split(name, -1), " ")
	sanitized = strings.Join(strings.Fields(sanitized), " ")
	if sanitized == "" {
		return "Member", ""
	}
	parts := strings.Fields(sanitized)
	if len(parts) == 1 {
		return parts[0], ""
	}
	return parts[0], strings.Join(parts[1:], " ")
}
