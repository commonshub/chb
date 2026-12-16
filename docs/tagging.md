# Tagging lines in Odoo

How to tag a bank line in Odoo so that the books, `chb` and the website agree
on whose money it is. Odoo is the consolidated source of truth. When a
journal entry carries a collective tag, that tag is what counts.

## Two tags per line

Every bank line answers two questions, each with its own analytic plan:

| Question | Analytic plan | Examples |
|---|---|---|
| **Whose money is it?** | Collective (plan #3) | Commonshub, Openletter, Citizenwallet, Regensunite… |
| **What is it for?** | Costs (plan #8) or Income | `rent`, `drinks`, `membership`, `consulting`… (categories.json) |

Set both in the line's **Analytic Distribution** column.

## Whose money: the collective

1. **Tag every line with exactly one collective.** Commons Hub's own money is
   **Commonshub**. Use another collective only when the money belongs to a
   project the Hub hosts: their income, their spending, their surplus.
2. **Any line of the entry works.** `chb` reads the collective from the
   counterpart line first (e.g. `174000 Other loans`, a receivable, an
   expense account). If that line has none, it reads the bank line
   (`550020 Monerium Savings Account`). If you tag both, use the same
   collective on both.
3. **Splits:** if one payment really belongs to two collectives, split the
   distribution (e.g. 70 % / 30 %). `chb` gives the whole transaction to the
   collective with the largest share. To get exact figures, split the
   payment into separate lines instead.
4. **An untagged line counts as Commons Hub** on the website, but only after
   `chb`'s rules have had their say. Rules guess from the IBAN, the
   description or the wallet, and they can guess wrong. To be sure, tag it.
5. **Use the existing analytic accounts.** A collective account that `chb`
   doesn't know is ignored. To add a collective, add it to
   `collectives.json` and run `chb odoo pull`, which creates or reuses its
   account. To bind an account that already exists under a different name,
   run `chb odoo fix`.

### What wins

From strongest to weakest:

1. **A trusted Nostr annotation** that hasn't been applied to Odoo yet (see
   [annotations.md](annotations.md)). It's the newest intent; once
   consolidated into Odoo, Odoo's tag is the truth again.
2. **The collective tag in Odoo.**
3. **`chb`'s rules** ([rules.md](rules.md)). They only decide when Odoo has
   no collective tag.

`chb odoo journals <id> categorize` never overwrites a collective already
tagged in Odoo with a rule's guess. It only fills in missing tags, or
applies a trusted annotation.

When Odoo and a rule disagree, the transaction in `transactions.json` shows:

```json
"collective": "commonshub",
"collectiveSource": "odoo",
"ruleCollective": "regensunite"
```

Search for `ruleCollective` to find rules that need fixing.

## What it's for: the category

- **Invoices and bills:** tag the invoice/bill lines with a category on the
  Costs or Income plan. A payment reconciled with the document takes the
  document's category.
- **Bank lines booked straight to an account** (no document): the GL account
  decides (e.g. `580000` → `internal_transfer`, `455000` → `salaries`). An analytic
  category on the line helps the budget report in Odoo.
- Unlike the collective, a category from Odoo only fills in when no rule
  categorised the transaction. To correct a rule's category, fix the rule
  or annotate the transaction.

## Common cases

| Case | Book to | Collective | Category |
|---|---|---|---|
| Loan received or repaid | `174000 Other loans` | Commonshub (or the borrowing project) | `loan`, **no VAT** |
| Transfer between our own accounts | `580000` | the collective whose money moves | `internal_transfer` |
| Rent, utilities, furniture | expense account | Commonshub | `rent`, `utilities`, `furniture` |
| Ticket sales / sponsoring for a hosted project | income account | that project | `ticket`, `sponsoring` |
| Donation to a hosted project | income account | that project | `donation` |

Loans, transfers between our own accounts and other non-sales carry no VAT.
Don't put a tax on those lines.

## After tagging

The website follows Odoo after the next pull and generate:

```sh
chb odoo pull      # refresh the journal lines cache (with their analytic tags)
chb generate       # rebuild transactions.json for the website
```

The first `chb odoo pull` after upgrading re-fetches every journal once,
because the cache now stores analytic tags.
