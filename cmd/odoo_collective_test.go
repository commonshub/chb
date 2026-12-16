package cmd

import (
	"encoding/json"
	"path/filepath"
	"testing"
)

// Analytic account ids in these tests: 41 drinks (a category), 50
// commonshub and 51 regensunite (Collective plan), 99 unknown to chb.
var testCollectiveAccounts = map[int]string{50: "commonshub", 51: "regensunite"}

func TestOdooLineCollective(t *testing.T) {
	cases := []struct {
		name string
		line OdooCacheLine
		want string
	}{
		{"untagged", OdooCacheLine{}, ""},
		{"category only", OdooCacheLine{Analytic: map[int]float64{41: 100}}, ""},
		{"unknown account", OdooCacheLine{Analytic: map[int]float64{99: 100}}, ""},
		{"on the counterpart", OdooCacheLine{Analytic: map[int]float64{41: 100, 51: 100}}, "regensunite"},
		{"on the bank line, as tagged by hand", OdooCacheLine{OtherAnalytic: map[int]float64{50: 100}}, "commonshub"},
		{"counterpart before bank line", OdooCacheLine{Analytic: map[int]float64{51: 100}, OtherAnalytic: map[int]float64{50: 100}}, "regensunite"},
		{"split: largest share", OdooCacheLine{Analytic: map[int]float64{50: 30, 51: 70}}, "regensunite"},
		{"split evenly: by slug", OdooCacheLine{Analytic: map[int]float64{50: 50, 51: 50}}, "commonshub"},
	}
	for _, c := range cases {
		if got := odooLineCollective(c.line, testCollectiveAccounts); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// The December 2026 loan: a rule (every German IBAN → Regens Unite) said
// regensunite, the journal entry is tagged Commonshub in Odoo. Odoo wins and
// the rule's guess stays visible.
func TestApplyCollectiveOdooWinsOverRules(t *testing.T) {
	o := &odooTxCategorizer{
		lineByID:     map[int]OdooCacheLine{7: {ID: 7, OtherAnalytic: map[int]float64{50: 100}}, 8: {ID: 8}},
		lineByImport: map[string]OdooCacheLine{},
		collectives:  testCollectiveAccounts,
	}
	tx := TransactionEntry{Collective: "regensunite", Metadata: map[string]interface{}{"odooLineId": float64(7)}}
	if !o.applyCollective(&tx) || tx.Collective != "commonshub" {
		t.Fatalf("collective = %q, want Odoo's commonshub", tx.Collective)
	}
	if tx.Metadata["ruleCollective"] != "regensunite" || tx.Metadata["collectiveSource"] != "odoo" {
		t.Errorf("metadata = %v", tx.Metadata)
	}

	untagged := TransactionEntry{Collective: "regensunite", Metadata: map[string]interface{}{"odooLineId": float64(8)}}
	if o.applyCollective(&untagged) || untagged.Collective != "regensunite" {
		t.Errorf("no tag in Odoo: the rule's collective stays, got %q", untagged.Collective)
	}
	if _, ok := untagged.Metadata["collectiveSource"]; ok {
		t.Error("collectiveSource must only be set when Odoo has a tag")
	}
}

// The journal lines cache keeps the analytic distributions across a write
// and read (the JSON keys of an int map are strings).
func TestOdooCacheLineAnalyticRoundTrip(t *testing.T) {
	in := OdooCacheLine{ID: 1, Analytic: map[int]float64{50: 100}, OtherAnalytic: map[int]float64{41: 100}}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out OdooCacheLine
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out.Analytic[50] != 100 || out.OtherAnalytic[41] != 100 {
		t.Errorf("round trip lost the analytic: %s → %+v", data, out)
	}
}

// categorize never overwrites a collective already tagged in Odoo with the
// rules' collective; only a trusted annotation replaces it.
func TestKBCCategorizeKeepsOdooCollective(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("APP_DATA_DIR", filepath.Join(tmp, "app"))
	t.Setenv("DATA_DIR", filepath.Join(tmp, "data"))
	acc := &AccountConfig{Slug: "kbc", Provider: "kbcbrussels", IBAN: "BE46 7340 7223 8636"}
	plans := &OdooAnalyticPlansFile{
		Categories:  []OdooAnalyticAccountID{{Slug: "drinks", AccountID: 41}},
		Collectives: []OdooAnalyticAccountID{{Slug: "commonshub", AccountID: 50}, {Slug: "regensunite", AccountID: 51}},
	}
	// Tagged Commonshub by hand, on the bank line.
	lines := []odooCategorizeLine{{StatementLineID: 39976, MoveLineID: 1, ImportID: "no-csv-row", OtherAnalytic: map[int]float64{50: 100}}}
	uri := BuildIBANTxURI(acc.IBAN, "39976")

	anns := map[string]*TxAnnotation{uri: {URI: uri, Category: "drinks", NostrEventID: "ev1"}}
	plan := buildCategorizeJournalPlanWithAnnotations(lines, nil, acc, kbcMergeContext{}, plans, anns, map[string]string{})
	if len(plan.ToUpdate) != 1 {
		t.Fatalf("plan = %+v", plan)
	}
	if d := plan.ToUpdate[0].DesiredDistribution; d[41] != 100 || d[50] != 100 || len(d) != 2 {
		t.Errorf("desired = %v, want drinks + Odoo's commonshub", d)
	}

	anns[uri] = &TxAnnotation{URI: uri, Category: "drinks", Collective: "regensunite", NostrEventID: "ev2"}
	plan = buildCategorizeJournalPlanWithAnnotations(lines, nil, acc, kbcMergeContext{}, plans, anns, map[string]string{})
	if len(plan.ToUpdate) != 1 || plan.ToUpdate[0].DesiredDistribution[51] != 100 || plan.ToUpdate[0].DesiredDistribution[50] != 0 {
		t.Errorf("a trusted annotation's collective replaces Odoo's: %+v", plan.ToUpdate)
	}
}
