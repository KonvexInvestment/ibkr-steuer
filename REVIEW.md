# Review instructions

Failure in this repo means a wrong amount in someone's tax return, above all one that nobody notices: income or a premium counted twice or not at all, a value in the wrong form line, or an unclear case that is booked silently instead of shown as a review item. That is always important.

- Back every claim with a file and line, and with a concrete export situation that triggers it.
- Say whether that situation occurs in real IBKR exports or is constructed. Constructed cases without a plausible real trigger belong in one short list at the end, not among the findings.
- If a bug is part of a pattern, name the pattern so that every case gets fixed.
- For tax questions name the rule (EStG, InvStG, BMF letter with margin number). If you are not sure, write it as a question.
- When `ui_model.build_final_values` or a toggle changes, check that GUI, Excel, TXT export and `run_tests.py` still show the same values, for one account and for several.
- When premiums, assignments or FIFO matching change, check that each premium appears exactly once, also across the turn of the year and with an option transferred between accounts.
- When a report field is added, check that adding, appending or "must be equal" is right for several accounts (otherwise an entry in `_MERGE_RULES`) and whether the user needs a notice.
- New real account data in the diff (account numbers, names, real amounts, exports) is always important, because this repository is public.
- Skip what CI already checks: failing tests, em dashes in UI texts.
- Style and naming are nits. Report three at most.
- When you review a pull request again, look only at what changed since the last review.
