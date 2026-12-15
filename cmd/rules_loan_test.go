package cmd

import (
	"encoding/json"
	"testing"
)

// The default rules, applied in order as `chb generate` does.
func defaultRulesCategorizer(t *testing.T) *Categorizer {
	t.Helper()
	data, err := readDefaultSettingsFile("rules.json")
	if err != nil {
		t.Fatal(err)
	}
	var rules []Rule
	if err := json.Unmarshal(data, &rules); err != nil {
		t.Fatal(err)
	}
	return &Categorizer{rules: rules}
}

// A loan received (the December 2026 EURe mints, memo "Loan") is a loan,
// and a loan carries no VAT.
func TestDefaultRulesLoanMemoIsALoanWithoutVAT(t *testing.T) {
	cz := defaultRulesCategorizer(t)
	tx := TransactionEntry{
		Provider: "etherscan", Type: "MINT", Currency: "EURe", Amount: 10000, GrossAmount: 10000,
		Collective: "commonshub",
		Metadata:   map[string]interface{}{"description": "Loan", "moneriumKind": "issue"},
	}
	cz.Apply(&tx)
	if tx.Category != "loan" {
		t.Fatalf("category = %q, want loan", tx.Category)
	}
	if tx.Collective != "commonshub" {
		t.Errorf("collective = %q: the rule must keep the one already resolved", tx.Collective)
	}
	if v := floatMetadata(tx.Metadata, "vatAmount"); v != 0 {
		t.Errorf("vatAmount = %v, want none", v)
	}
}

// The rule is a fallback: a category set earlier (an annotation, a
// processor) stays, and money going out is not a loan received.
func TestDefaultRulesLoanMemoKeepsAnEarlierCategoryAndSkipsOutgoing(t *testing.T) {
	cz := defaultRulesCategorizer(t)
	annotated := TransactionEntry{
		Provider: "etherscan", Type: "MINT", Currency: "EURe", Amount: 500, GrossAmount: 500, Category: "sponsoring",
		Metadata: map[string]interface{}{"description": "Loan"},
	}
	cz.Apply(&annotated)
	if annotated.Category != "sponsoring" {
		t.Errorf("annotated category = %q, want sponsoring", annotated.Category)
	}
	out := TransactionEntry{
		Provider: "etherscan", Type: "BURN", Currency: "EURe", Amount: -500, GrossAmount: 500,
		Metadata: map[string]interface{}{"description": "Loan"},
	}
	cz.Apply(&out)
	if out.Category == "loan" {
		t.Errorf("an outgoing payment with memo Loan became a loan received")
	}
}
