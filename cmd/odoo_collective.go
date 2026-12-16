package cmd

// The collective from Odoo. A bank transaction's collective is the analytic
// account on Odoo's "Collective" plan that its journal entry carries, when
// it carries one: Odoo is the consolidated source of truth, so a tag a
// steward sets or corrects in Odoo wins over what chb's rules guessed (a
// rule like "every German IBAN is Regens Unite" put a Commons Hub loan on
// the wrong collective). Only a trusted Nostr annotation still wins over
// Odoo: it is newer intent that has not been consolidated into Odoo yet.
//
// Where the tag is read: the counterpart line first (where chb writes it),
// then the move's other lines (the bank line, where people tagging by hand
// in Odoo often put it). A line split between collectives takes the one
// with the largest share. Analytic accounts on other plans (categories) and
// accounts chb does not know are ignored. See docs/tagging.md.

import (
	"sort"
	"strings"
)

// odooCollectiveAccounts maps analytic account ids on the Collective plan to
// canonical collective slugs, from the analytic plans cache (`chb odoo pull`)
// and the slug→id bindings of `chb odoo fix`.
func odooCollectiveAccounts() map[int]string {
	return collectiveAccountsFrom(loadOdooAnalyticPlansFile())
}

// collectiveAccountsFrom: as odooCollectiveAccounts, from a given plans cache.
func collectiveAccountsFrom(f *OdooAnalyticPlansFile) map[int]string {
	out := map[int]string{}
	if f != nil {
		for _, a := range f.Collectives {
			if a.AccountID > 0 && strings.TrimSpace(a.Slug) != "" {
				out[a.AccountID] = CanonicalCollectiveSlug(a.Slug)
			}
		}
	}
	for key, id := range loadOdooAnalyticLinks() {
		slug, ok := strings.CutPrefix(key, "collective:")
		if !ok || id <= 0 || strings.TrimSpace(slug) == "" {
			continue
		}
		if _, known := out[id]; !known {
			out[id] = CanonicalCollectiveSlug(slug)
		}
	}
	return out
}

// collectiveFromDistribution: the collective with the largest share of an
// analytic distribution, ties broken by slug; "" when it names none.
func collectiveFromDistribution(dist map[int]float64, accounts map[int]string) string {
	share := map[string]float64{}
	for id, pct := range dist {
		if slug := accounts[id]; slug != "" {
			share[slug] += pct
		}
	}
	slugs := make([]string, 0, len(share))
	for s := range share {
		slugs = append(slugs, s)
	}
	sort.Strings(slugs)
	best, bestShare := "", 0.0
	for _, s := range slugs {
		if share[s] > bestShare {
			best, bestShare = s, share[s]
		}
	}
	return best
}

// odooLineCollective: the collective a cached journal line is tagged with in
// Odoo, the counterpart line's tag first, then the other lines'.
func odooLineCollective(l OdooCacheLine, accounts map[int]string) string {
	if c := collectiveFromDistribution(l.Analytic, accounts); c != "" {
		return c
	}
	return collectiveFromDistribution(l.OtherAnalytic, accounts)
}

// applyCollective sets tx.Collective from Odoo's tag. When a rule had said
// otherwise, its value is kept in metadata.ruleCollective so the
// disagreement can be audited; metadata.collectiveSource = "odoo" marks it.
// Reports whether the collective changed.
func (o *odooTxCategorizer) applyCollective(tx *TransactionEntry) bool {
	if len(o.collectives) == 0 {
		return false
	}
	line, ok := o.lineFor(*tx)
	if !ok {
		return false
	}
	c := odooLineCollective(line, o.collectives)
	if c == "" {
		return false
	}
	setMetadata(tx, "collectiveSource", "odoo")
	if c == tx.Collective {
		return false
	}
	if tx.Collective != "" {
		setMetadata(tx, "ruleCollective", tx.Collective)
	}
	tx.Collective = c
	return true
}
