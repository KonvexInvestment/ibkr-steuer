# Repository Guidelines

Python/Streamlit tool that calculates the values for the German tax forms Anlage KAP, KAP-INV and SO from Interactive Brokers Flex Query exports. The same code runs locally and in the browser (stlite/Pyodide). GitHub Pages serves `main`, so every merge is live for users within minutes; people copy the results into their tax return.

## Where to look

- `docs/architecture.md`: how each area works, with reasons and the covering tests. Read the section for the area you change (UI, preview, FX, option premiums, Tageskurs, stock splits, withholding tax, transaction taxes, extraction).
- `docs/product_classification_research.md`: sources for the fund and product classification in `etf_classification.py`.
- `REVIEW.md`: what matters when reviewing a change.

## Commands

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install streamlit openpyxl      # openpyxl is only needed for the Excel export

streamlit run app.py
python run_tests.py                 # everything; without test_data/ only the synthetic tests
python run_tests.py test_dedupe     # single test files; running one directly does nothing
python extract_ibkr_data.py <flex_query_export>.xml [<prior_year>.xml ...] /tmp/ibkr_extract
python calculate_tax_report.py /tmp/ibkr_extract
```

`test_data/` holds real account exports and exists only on the maintainer's machine. CI runs `python run_tests.py` on every pull request, there with the synthetic tests only.

## Rules

- **One arithmetic for displayed values.** Changes to toggles or final values belong in `ui_model.build_final_values`; the GUI, the exports and `run_tests.py` read its result, including Zeile 41 (numbering of 2025) and all fund values. It adjusts six components and derives every form line from them. A second calculation in `app.py` drifts as soon as a toggle is switched, and the raw report ignores the InvStG toggle (`etf_wht_eur` still contains the part that cannot be credited).
- **A new adjustment to `zeile_19` needs its own item in `statement_bridge.build_bridge`** and a case in `SCENARIOS` of `tests/test_statement_bridge.py`. Otherwise the bridge shows it as „Übrige Unterschiede“ and the app warns the user.
- **Tests of the view model start from a complete report** (`make_report` in `tests/test_ui_model.py`, built by `calculate_tax`). `ui_model.py` reads fields directly; a default for a missing field would hide the gap from the user.
- **Doubt becomes a review item.** A category, booking code or assignment that cannot be proven is shown to the user (`stillhalter_corrections_dropped`, `register_unhandled_activity_code`, `register_unrouted_category`, notices in `ui_model.collect_notices`), never dropped or booked into the nearest pool. Users cannot check what they do not see.
- **Missing evidence that would change booked amounts stops the calculation** (`FlexExportError`, `UploadValidationError`, `IncompleteReportError`). A failed run commits no snapshot.
- **New categories and booking codes extend the routing tables**, not the branches, with a case in `tests/test_asset_category_routing.py`.
- **Several accounts are merged by one rule** (`merge_report_data` in `calculate_tax_report.py`): numbers add up, lists are appended, dictionaries merge field by field, and texts or flags must be equal, otherwise the merge stops. A new `report_data` or `audit` field where this is wrong (a maximum, a set, a per-account flag) gets an entry in `_MERGE_RULES` and a case in `tests/test_merge_completeness.py`.
- **Raise `SCHEMA_VERSION`** (`ui_model.py`) when the same input gives different values or a different payload, and `VIEW_SCHEMA_VERSION` when the view model or export layout changes. Otherwise open sessions keep showing old results.
- **Stay compatible with Pyodide:** modules mounted in `index.html` use pure Python plus numpy, pandas and openpyxl, and a new production module must be added to that mount list (`tests/test_repo_rules.py` checks it). Local Python is 3.9.
- **IBKR fields:** read numbers with `safe_float`, because non-execution rows carry empty strings. Pass IBKR text through `html.escape` before it reaches a block with `unsafe_allow_html=True`.
- **Identical rows are not duplicates.** Fills without a `tradeID` can match in time, quantity and price and still be separate fills.
- **Line numbers of Anlage KAP depend on the tax year.** The 2026 form is renumbered (19 became 16, and 19 is now the line for stock losses). Texts take the number from `kap_zeilen(tax_year)` in `calculate_tax_report.py`; fields such as `zeile_19`, the code comments and the docs keep the numbering of 2025 (`tests/test_kap_lines.py`, `tests/test_repo_rules.py`).
- **UI and report texts** are German, precise for option traders, without code internals and without em dashes. Cite a legal source only if it covers the case; mark interpretations as such.

## Tests

Tax logic changes need a regression test, preferably a small synthetic fixture in `tests/`. `run_tests.py` picks up every `tests/test_*.py`, both `test_*` functions and `unittest` classes, and runs them in one process: a test must undo what it changes globally. UI flows are covered by `tests/test_app_ui.py` (Streamlit AppTest).

Synthetic fixtures only prove that a branch works, not that IBKR exports look like that. When a change adds or reroutes a category or booking code, check the assumption against a real Flex Query export and say in the pull request which parts are synthetic only.

## Style and pull requests

Four spaces, `snake_case`, constants in `UPPER_SNAKE_CASE`, tax form fields keep names like `zeile_19`. No formatter is configured; stay PEP 8 compatible and avoid broad rewrites. Comments explain why, mainly for tax law edge cases, FIFO behaviour and cross-year options.

Keep commits to one behaviour change. Commit messages and pull requests are preferably German, for example `Prüffall für Exporte ohne Statement of Funds`; English is fine for outside contributors. A pull request describes the tax scenario, the tests you ran and the linked issue, with screenshots when the UI changes.

## Privacy

This repository is public. Never commit or quote real exports, extracted CSVs, reports, account numbers, names or amounts from real accounts, also not in issues, commit messages or test fixtures. Describe such cases with invented numbers. Process exports locally only and do not send them to other services.
