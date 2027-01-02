# Architecture notes

Reference for contributors and coding agents: how the individual areas work, why they work that way, and which test covers them. Read the section for the area you are changing; you do not need the whole file. Repository-wide rules live in `AGENTS.md`.

## User interface (`app.py`)

`app.py` is the Streamlit UI: upload snapshot → per-account compute snapshot → view model → exactly one active page renderer (sidebar navigation with areas for overview, Anlage KAP, KAP-INV, SO, review items, methodology, and export). Duplicate file uploads are dropped, and overlapping report periods for the same account are rejected before any computation runs. Every selected XML must contain exactly one `FlexStatement`; foreign XMLs and bundled multi-account statements fail closed. Sidebar uploads add files to the existing dataset instead of replacing it; the entries of the user stay, except for the groups and legs chosen in the preview.

The form lines in this document follow the numbering of 2025. The app shows the numbers of the tax year: every text takes them from `kap_zeilen(tax_year)`, because the 2026 form of Anlage KAP is renumbered. Regression: `tests/test_kap_lines.py` (every page and export for 2025 and 2026), `tests/test_repo_rules.py` (no fixed number in a text).

A round sun/moon button in the top right switches between the dark default and a light colour scheme for the session; its label, icon and tooltip stay constant (stlite's Streamlit 1.45 derives the widget ID from them, so changing them would drop keyboard focus) and the visible sun/moon glyph comes from CSS (`_design_toggle_glyph_css`).

Scheme-dependent colours of the custom CSS live in `DESIGN_PALETTES` (only the black video overlay is fixed; the button that opens the bridge sits in its own frame and gets its colours from the palette directly); Streamlit's own widgets follow `NATIVE_THEMES`, applied via runtime `theme.*` options and at most `_DESIGN_FOLLOWUP_LIMIT` follow-up reruns at the end of the run (`_finish_run`); the dark entry must match `.streamlit/config.toml` and `index.html`.

Both schemes meet WCAG 2.2 AA contrast (checked by `test_palettes_meet_wcag_aa_contrast`); `_WCAG_CSS` lifts Streamlit's field borders, focus rings, placeholders, captions and uploader file sizes to those levels.

## View model (`ui_model.py`)

`ui_model.py` is the pure view-model layer (no Streamlit imports): toggle inventory and availability, cache keys and the snapshot commit protocol, the shared final-value arithmetic (`build_final_values`: six components, every form line derived from them), manual fund confirmations, and the notice system. `confirm_funds` applies a confirmation to each account's report before the merge, as if the catalog had known the fund, because creditable fund withholding tax is capped per account; everything after it reads one consistent report. Both `app.py` and `run_tests.py` compute user-facing values through this module, so the GUI and the regression tests share a single arithmetic.

## Settings file (`settings_file.py`)

The sidebar group „Einstellungen“ downloads the toggles and the assigned products as a text file (`einstellungen.ini`) and loads it again. Nothing is stored in the browser or on a server. Loading replaces both completely; an error names the place and changes nothing, because a typo must not silently calculate with the default.

- Toggles at their default are written as comments only, so an old file follows a changed default. `setting` in `TOGGLE_INVENTORY` is the name in the file.
- `apply_to_report` assigns a product only if the user could do it in the app: the export lists it as a fund or ETP and the catalog does not know it; a fund kind also needs a sale or income in the report (`no_effect_reason`). Everything else stays in `other_products` of the dataset's inputs, is listed with the reason, is written again with the next download and applies once a fitting export is added.
- The sidebar lists every assignment with ISIN and kind, because the partial exemption depends on it.
- Everything lives in the inputs of the dataset (`_domain`), so „Alle Daten entfernen“ resets it. `settings_epoch` gives the widgets new keys after loading; otherwise they would show the old state.
- Download and upload are rendered before the calculation, so the settings can still be saved if it fails.
- Messages quote the file in one shortened line (`quote`): a blank line would end the HTML block and let Markdown from the file load external content.

Regression: `tests/test_settings_file.py`.

## Bridge from the IBKR statement (`statement_bridge.py`)

`statement_bridge.build_bridge` explains, per account, the difference between the realised total of the IBKR statement (`statement_summary`, the row of `FIFOPerformanceSummaryInBase` without a category) and the `zeile_19` of `build_final_values`. It only reads values that are already calculated. Whatever no item explains is shown as „Übrige Unterschiede“ and as a warning on the export page; a new tax adjustment therefore needs its own item. `build_page` renders the page and lists the titles of the open review items.

The currency item is the whole difference to IBKR's currency result. `currency_note` names a cause only if the report proves it (`fx_source`, `fx_option_a_meta`, and `days_negative` in `fx_results` when the app computed the result from the cash bookings), and says so if a part stays unexplained.

`statement_bridge.build_details` adds what line 19 consists of and the single bookings behind dividends, interest and withholding tax (`income_bookings`: every booking `calculate_tax` counted, with the amount in the currency of the statement). The lists contain exactly the kinds that `build_final_values` counts with the current toggles and end at its values. Written options and other derivatives share one item. Every item except dividends and interest shows gains and losses separately; those two keep their net amount in the gains column, even if it is negative, because line 22 does not contain it. The sums end at lines 19, 20, 22 and 23: the daily-rate adjustment comes per category from `fx_corr_topf2_by_category` (same split per closing trade as `fx_corr_gain_adj` and `fx_corr_loss_adj`), and `short_close_gross` belongs to the options item. A new category of `topf2_by_category` appears under its own name.

There is no bridge for a base currency other than EUR or if an export of the tax year lacks the total (`statement_total` in `account_info.csv`), because the total of a part of the year is not the total of the statement. Regression: `tests/test_statement_bridge.py`.

## Year-to-date preview (`tax_preview.py`)

`tax_preview.py` is the pure year-to-date preview (no Streamlit). A statement that ends before 31 December is a partial year (`ibkr_dates.statement_gaps`, which starts at `dateOpened`/`dateFunded` and stops at `dateClosed` from AccountInformation).

`build_context` groups the open options per account, underlying and expiry and proves every open short by its opening sale or by its incoming transfer from another account (`audit['open_short_lots']`); if the delivering account of a short opened this year is not part of the computation, a note says that its premiums are missing from the estimate.

A short without its opening sale counts as opened before the tax year only if all its Open Positions LOT rows are dated before the year and cover the position, or, without LOT rows, if the statements cover the year from 1 January and contain no opening sale of that contract (`extract_option_short_sales`); it is then compared at its buyback price and listed as a note, otherwise it is a caution.

`compare` estimates the remaining tax at the statement date (`estimate`: §32d, Soli per §4 SolzG, foreign withholding credited per distribution and capped separately for fund and other income, Variante B neutral) and the effect of closing each group before year-end.

`candidates` lists every group held beyond year-end whose close lowers this year's tax, largest saving first; `close_all` is the joint effect of closing all of them (not the sum of the single effects), `deadline` the second-to-last weekday of the year (`close_deadline`), so that a T+1 settlement still falls into the year, and `position_label` names a group by its legs and, for exact structures, by its strategy (`_pattern`: verticals, ratio spreads, backspreads, straddles, strangles, guts, strips, straps, butterflies including broken wings, lizards, condors, iron condors and iron butterflies; boxes come from `_split_box`; anything else stays `UNNAMED`).

Critical review notices and unproven short positions never hide the estimate; they are shown next to it (`cautions`). An unresolved FX section (`fx_incomplete`) does not hide it either: the estimate leaves the missing FX result out and `compare` always adds a caution for the gap (text from `ui_model.fx_preview_caution`, fallback `tax_preview.FX_CAUTION`).

The preview never changes filing values; exports of a partial year are marked as provisional. Covered by `tests/test_tax_preview.py`, `tests/test_preview_regressions.py` and preview cases in `tests/test_ui_model.py` and `tests/test_app_ui.py`.

## Missing evidence and exchange rates

`IncompleteReportError` (base class of `FxCurrencyError`) marks missing evidence that would change booked amounts; the GUI shows it as "Berechnung nicht möglich" and commits no snapshot.

On USD-base accounts `get_rate_for_date` takes the USD/EUR rate of the day or of up to seven days before, otherwise it raises. A booking dated in an earlier year without rates (executed 29 December, booked 2 January) uses the booking day's rate (`get_rate_for_booking`).

The Tageskurs rate series uses direct quotes to EUR only, never an inverted EUR to USD row.

## FX results that IBKR measures in dollars

On USD-base accounts, and on EUR accounts whose `FxTransactions` report `functionalCurrency=USD` (seen after a change of the account base), IBKR measures FX results from the dollar's perspective (EUR as foreign currency). German tax looks at the foreign balance in EUR (BMF letter of 14 May 2025, margin number 131). IBKR's rows are checked (`_raise_fx_currency_error`) but never booked or converted; `fx_dollar_view` in `calculate_tax` switches to an own calculation (Issue #123).

`extract_fx_ledger` writes `fx_ledger.csv`: all cash bookings of every currency except EUR, independent of the account base, with an opening row and the closing cash of the CashReport per statement. Because it is measured in EUR, a prior year with another account base connects without a break.

`calculate_fx_ledger_results` runs a FIFO over these bookings. Every credit is an acquisition and every debit a disposal at the rate of its trade day, also when the balance pays for securities; this matches IBKR's own FIFO on EUR accounts. An inflow first repays debt; the result of a repayment is kept apart (`raw_*`), as for the other sources. An exchange against EUR uses the executed rate of its two legs. `fx_ledger_rate_lookup` values a booking with the same rate series as the securities and income of its export, because a dollar earned and booked on one day must have one value in both results: IBKR's ConversionRates for an EUR-base export, `usd_to_eur_rates` first for a USD-base export.

A balance without known acquisition (before the first export, or after a period without a ledger, unless the balance is unchanged) enters at the rate of its day and is reported with amount and effect (`fx_ledger_opening_estimated`). Between connected statements only the difference to the stated opening balance is adjusted. The closing cash never moves the position; a contradiction is reported (`fx_ledger_gap`). `fx_ledger_no_interest` asks the user to check the tax norm when the balance earned no interest. The evidence per currency is in `audit['fx_ledger']`. Regression: `tests/test_fx_ledger.py`.

Without currency rows in the tax year, an opening balance or a rate, the FX section stays open: `fx_unresolved` carries the account-scoped review details with the `problem`, and `final['fx_incomplete']` marks affected totals as provisional. Zero FX accumulator contributions are not a computed zero result. Preserve this status through account merges, UI, and TXT/XLSX exports; never silently fall back to CSV/FIFO or show the partial totals as ready for filing. Missing or other incompatible FX currency fields still fail closed. Regression: `tests/test_fx_usd_base.py`.

## Tax engine (`calculate_tax_report.py`)

### Symbol variants

Option-to-stock assignment matching resolves IBKR symbol variants (exchange-suffix symbols, ticker renames) via conid/ISIN-based symbol equivalence classes (Issue #83); regression coverage lives in `tests/test_underlying_symbol_matching.py`.

### Opening and closing option trades

Whether an option execution opens or closes a position comes from IBKR's `openCloseIndicator` (`O`, `C`, `C;O`), not from the realized result (`_option_opening_closing_quantities`).

A buyback or long sale at break-even (result 0) is a close; for `C;O` (closes the existing position and opens the rest in the opposite direction) the closed quantity comes from the execution's CLOSED_LOTs (`closingTransactionID`, `_annotate_close_open_lot_quantities`), otherwise from the execution's own `cost` and `fifoPnlRealized` (`_close_open_closing_quantity`; equal to the lot sum in every real case), so an opened short counts as premium inflow in its sale year.

A `C;O` execution whose split cannot be established counts as a full close, and for sales (where an opened short may be missing) it becomes the critical review notice `option_close_open_unresolved`.

Opening and closing rows of a series are linked by account and IBKR's option `conid` (`_option_match_identity`), which stays the same when a corporate action renames the series (MMM to MMM1) or changes its strike and contract count.

Used by the Zufluss FIFO, the missing-history warning and the assignment matching (`_collect_assignment_fifo_matches`). The matching takes the sale named by the CLOSED_LOT of the closing (`_documented_openers`) and falls back to chronological order; covered by `tests/test_assignment_opening_sale.py`; BookTrade buys still separate expiry (result = premium) from assignment (result 0) by the result, because both carry `C`.

The Tageskurs correction skips option lots with result 0 only when the closing execution is not an exchange trade, so a break-even buyback keeps its rate difference. Covered by `tests/test_option_open_close_indicator.py`.

### Buybacks and cash settlements of written options

IBKR reports one result per closing execution: premium minus payment. The form asks for the losses contained in line 19 (Zeile 22 in the numbering of 2025), and the payment belongs there in full. The pools (`options_gain_eur`, `options_loss_eur`) keep IBKR's netting, because the Tageskurs correction moves the result of each execution between gains and losses. `_short_closings` lists every buyback and cash settlement in `audit['short_closings']` with the amount by which gains and losses both grow (`gross_eur`, with the Tageskurs correction `gross_tageskurs_eur`), and `build_final_values` adds it. Line 19 and the stock lines never change.

The payment is `cost` minus `fifoPnlRealized` of the execution, so `cost` is a required field of option rows. That holds for buybacks, for the closing part of `C;O` and for cash settlements, and it is zero for a worthless expiry. Assignments (result 0) are not a payment. Bought options stay net.

| Case | Payment in full from tax year |
|---|---|
| Premium received in an earlier year | always |
| Buyback, premium of the same year | 2024 (`§ 20 Abs. 1 Nr. 11 EStG` as amended by the JStG 2024; interpretation) |
| Cash settlement, premium of the same year | 2025 (from 2021 to 2024 the form had its own line for losses from derivatives, which the app does not fill; review notice `cash_settlement_old_form`) |

The years are in `SHORT_CLOSE_GROSS_FROM`. Covered by `tests/test_short_closings.py`.

### Assigned futures options

Assigned futures options (FOP/FSFOP) never touch the stock path. `_collect_future_assignment_adjustments` (module-level helpers around `_FutureAssignmentContext`) resolves the exact chain option sale → FUT delivery BookTrade → CLOSED_LOT → close by timestamp, conid, quantity, multiplier and strike.

IBKR embeds the premium in the delivered future's cost basis; the resolver removes only the net premium from the realized FUT result (also cross-year) and keeps the assignment fee as acquisition cost of the future, so the premium is counted once in Topf 2.

Any break in the evidence chain becomes a review item (`stillhalter_corrections_dropped`, labels via `get_stillhalter_review_reason_label`), never a silent correction; applied corrections are listed in `audit['future_assignment_corrections']` and added back in the plausibility check. Covered by TC47–TC57 in `tests/test_cross_year_series.py` and `tests/test_plausibility.py`.

### Option positions moved between accounts

Option positions moved between accounts (Flex section `Transfers`, written to `transfers.csv`, also from prior-year exports): IBKR carries the cost basis over, so a buyback or expiry of a transferred short in the receiving account still contains the premium that the delivering account already received in its sale year.

`_option_transfer_events` turns the rows into openings and removals for the Zufluss FIFO (`_run_zufluss_fifo` callbacks `on_transfer_close`, `on_transfer_open`, `on_transfer_out`); an incoming short can be consumed only from the transfer onwards and never counts as inflow in the receiving account.

`_transfer_close_adjustments` removes the carried-over cost basis from the closing execution before routing, like the futures-option path, and from the matching lot in the Tageskurs correction, so the receiving account books only the buyback price (Zeile 22). The basis comes from the closing CLOSED_LOT row, otherwise from the transfer rows; without either the computation raises `IncompleteReportError`.

Review notices cover a delivering account missing from the computation, long transfers without lot data, a CLOSED_LOT that does not match the transfer, and assignments of transferred shorts, which are not corrected.

Shares that another uploaded account received through a put assignment and that were sold here after a transfer carry a cost basis reduced by the premium; the app passes the put assignments of all other uploaded statements to each account (`extract_put_assignment_purchases`, `other_put_assignments` of `extract`), `_transferred_assignment_sales` matches them to the closed lots by the purchase's `transactionID`, which a lot keeps through a transfer and a split, and the critical review notice `transferred_assigned_stock` names the premium (strike minus carried basis) where it is unambiguous. The result itself is not corrected, and the CLI has no such cross-account data.

Both accounts are assumed to belong to the same taxpayer; an outgoing partial transfer carries no lot identity and takes sales in chronological order, except quantities that a CLOSED_LOT assigns to a later closing. Covered by `tests/test_option_transfers.py`.

### Shorts opened in a prior year without that year's XML

Shorts opened in a prior year and closed in the tax year without a loaded prior-year XML (Issue #118): `_reconstruct_prior_openings` turns the CLOSED_LOT rows of the closing executions (`openDateTime`, `cost` = net premium, `transactionID` of the opening) into opening sales appended to `trades`, so buybacks, expiries, stock assignments and futures deliveries run through the same paths as with the prior-year XML. Only openings missing from the loaded trades are added.

The EUR rate of the opening day comes from `opening_day_rate` (daily rate of the exports, for USD the embedded ECB rate, otherwise the nearest available rate) and is also used by the Tageskurs correction of that lot, so with both default toggles it cancels out in Zeile 19.

The rows never supply rates (`loaded_trades` feeds the daily rate series and the FX FIFO), and earlier closes, earlier assignments and outgoing transfers never consume them.

`audit['prior_openings_from_lots']` feeds a normal review notice; without lot evidence the critical notice `zufluss_unmatched` stays. Regression: `tests/test_prior_openings_from_lots.py`.

### Short stock from a call assigned in a prior year

A call assigned without a stock position opens a short that IBKR carries at strike plus net premium. When it is covered in a later year, `_prior_call_short_premiums` proves the premium from IBKR's own booking: the lot's `transactionID` names the stock SELL of the assignment (BookTrade, price = strike, same timestamp as the option row), and lot basis minus the proceeds of that booking is the net premium. The option sale itself need not be loaded. The premium goes through the cross-year correction shared with prior-year puts (`putCall='C'`, target is the covering BUY) and out of the lot basis used by the Tageskurs correction (BMF 14.05.2025, Rn. 26).

A proven lot whose basis does not show the premium becomes a review item (`stillhalter_corrections_dropped`, reason `prior_call_short_uncorrected`); there is no matching by day or symbol. Covers in the assignment year run through `_resolve_call_assignment_targets`, whose fallback to later covers skips every share whose closed lot names another opening. Covered by `tests/test_cross_year_call_short.py`.

### Put assignment that covers a short

A put assignment can close an existing short stock position. IBKR then books the buyback at strike minus net premium, so the premium sits in the cover result and in Topf 2. `_put_cover_premiums` proves it from IBKR's booking: the lot's `closingTransactionID` names the stock BUY of the assignment (BookTrade, price = strike, same timestamp as the option row), and that price minus the buyback price implied by the lot (`-cost - fifoPnlRealized`) is the premium. The covering row loses the premium, its cost (the short's proceeds) stays (BMF 14.05.2025, Rn. 33 and 196).

Only shares with a proven option sale are corrected; without it the premium is not in Topf 2 and must stay in the cover result (`stillhalter_unmatched` for the contracts without a loaded sale). These lots are claimed before `_put_assignment_closed_lot_matches`, which matches the delivered shares and, without transaction IDs, only shorts opened on the assignment day. A call assignment claims its short lots on a side of its own, because the same lot can carry both premiums. Covered by `tests/test_put_assignment_covers_short.py`.

### Tageskurs correction

The Tageskurs correction (CLOSED_LOT, §20 Abs. 4 S. 1 EStG) covers every non-EUR lot with a separate daily rate series per currency (per day: IBKR ConversionRate where the export has one, otherwise the trades' `fxRateToBase` of that day, excluding cancelled fills and currency conversions).

In the app, days missing from an account's own exports are filled from the ConversionRates of every other uploaded statement with the same base currency, including accounts outside the tax year (`other_rates` of `extract`, passed in `_run_compute`; the account's own rows win), because a position moved in from another account keeps its original purchase day, whose rate only the delivering account's export has.

The rate day is IBKR's `tradeDate` of the opening/closing fill, not the calendar day of the ET timestamp; the ET day is only a fallback when the export has no matching fill.

Futures and CFDs are excluded (their lot cost is a notional that never changes hands).

On EUR-base accounts the correction also moves the realized result from IBKR's booking-day rate (ConversionRate of the `reportDate`) to the closing trade day's rate (Issue #99): per lot `cost × (fx_close − fx_open) + result × (fx_close − fx_booked)`, where `fx_booked` is the lot's `fxRateToBase`; the second term is zero whenever the booking day equals the trade day, as for exchange fills. USD-base accounts do not compute the second term yet.

The gain/loss split of the correction starts from the result at the booking rate, including transaction tax; the premium and transaction-tax adjustments are matched to lots by exact closing timestamp for all lots first and only then by trade day (`_claim_exact_tageskurs_adjustments`), so the split does not depend on the order of the CLOSED_LOT rows; adjustments of another asset category, currency or closing execution never count.

The split itself is computed per closing execution (`_tageskurs_closing_trade_key`), not per lot, because the gain/loss pools hold one entry per closing trade and a sale often closes lots of mixed sign. Extraction links every CLOSED_LOT to its closing execution (`closingTransactionID`, taken from the XML order: IBKR writes the lots directly after their closing EXECUTION, the lot's own `transactionID` points at the opening); several executions in the same second are common in real exports and must not be netted.

Without that field (export without Transaction ID) the split falls back to instrument, closing timestamp and side when exactly one closing execution matches (pure openings with `openCloseIndicator` 'O' do not count), otherwise per lot; when the lot-to-execution assignment can change the gain/loss split (lots on different sides, or a lot that took over a premium or transaction-tax correction of a trade row), the lots are counted in `audit['closed_lot_coverage']['lots_without_closing_execution']` and shown as review notice `closing_execution_unlinked` instead of being resolved silently.

An execution that closes and opens at once (code `C;O`) spreads its adjustments over the closed shares only (`_closing_quantity_by_execution`).

When no export has a rate for the opening day or the seven days before it (usually because the purchase year's XML is missing), a USD lot uses the embedded ECB reference rate of that day (`ecb_opening_rate`, currently 2024 and 2025); the lot carries `fx_open_ecb_date` and is listed in the transparency notice `tageskurs_kaufkurs_ezb`. Other currencies and years keep a substitute rate from the series (the last one before the opening day, otherwise the first one), carry `fx_open_substitute_date` and are reported as review notice `tageskurs_kaufkurs_ersatz`. The ECB rate does not repair the cost basis of assigned shares: IBKR nets the option premium into it, and without the opening execution the premium stays in the sale result. `_suspected_prior_assignments` therefore lists stock lots closed in the tax year whose opening execution is in none of the account's exports and was booked at 16:20:00 ET, the time IBKR uses for assignments and exercises (`audit['prior_assignments_suspected']`, review notice `prior_assignment_suspected`, no correction).

Covered by `tests/test_nonusd_tageskurs.py` and `tests/test_opening_rate_ecb.py`; on the real audit data `run_tests.py` additionally cross-checks every lot side whose opening/closing fill is in the export: the rate day must equal the fill's `tradeDate`, and the rate must equal IBKR's `fxRateToBase` (exchange fills) or IBKR's ConversionRate for that day (BookTrades: their `fxRateToBase` is IBKR's rate of the booking day `reportDate`, which for expiries and assignments can be the following business day).

### T-Bills held to maturity

T-Bills held to maturity have no closing trade: IBKR books the redemption as CorporateAction `type=TM` with one CLOSED_LOT row per purchase tranche. `_tbill_maturity_lots` turns those rows into lots (closing day = maturity date, closing execution = the TM DETAIL row), the redemption result is booked from them (`source='tbill_maturity'`) instead of the `pnl_summary` fallback, and the tranches run through the same correction as a sale. Covered by `tests/test_tbill_maturity.py`.

### Stock splits between assignment and sale

Stock splits between a put/call assignment and the later sale of the delivered shares (Issue #98): the split ratio comes from the `CorporateActions` section (`corporate_actions.csv`; chains of splits are followed, old and new conid are linked by `actionID` or, without it, by the security identity in the description; when the symbol changes with the split, the event links old and new symbol for the assignment matching via `_split_symbol_links`, as symbol/conid pairs that go through the same ticker-reuse check as every other sighting; conids of one split event, also without a symbol change, count as one security in that check, so a chain like OLD/401 → NEW/402 → NEW/403 stays linked).

The premium correction is converted to the share count of the selling row and stays bound to that row. A missing ratio, contradicting quantities, a split whose old and new conid cannot be linked, or a long stock lot matching a put assignment whose cost basis lies clearly above the strike (for example a reverse split without corporate-action data) become review items (`stillhalter_corrections_dropped`) instead of an estimated correction.

Applied conversions are listed in `audit['stock_split_adjustments']` (concatenated in the merge) and shown in the methodology area and the TXT report. The Anlage SO lookup for prior-year put assignments is keyed by the opening day of the matched lots (the matcher accepts assignment and trade day), not the booking day.

`account_info.csv` records `corporate_actions_section` as missing if any of the exports, also a prior-year one, lacks the section; `audit['corporate_actions_coverage']` (summed in the merge) drives the review notice `corporate_actions_missing` when stock assignments exist without the section.

Covered by `tests/test_stock_split_assignments.py`.

### Foreign withholding tax

Foreign withholding tax is credited per distribution. Corrections that IBKR books in the tax year for an earlier distribution stay out of Zeile 41.

Tax withheld on IBKR's own credit interest (Ireland, 20 %) is never credited: the treaty rate for interest is 0 %. The rows, including cancellations, are listed in `audit['interest_withholding']`, shown as a review notice and added back in the plausibility check.

They are identified by IBKR's `actionID` (no distribution with that actionID booked in the tax year, and a row of the group dated in a prior year or the group netting to a refund; without actionID: prior-year `date` and no current-year dividend with the same ISIN and date); they are listed in `audit['prior_year_withholding']` and shown as a review notice.

Both rules apply only if the statements cover the tax year without gaps from 1 January (`statement_coverage_from` in `account_info.csv`, computed by `ibkr_dates.coverage_start`; weekends and New Year's Day are no gap). Otherwise the distribution may have been booked in the tax year before the export start (also a 31 December dividend booked in January): the rows stay in the tax year and are listed in `audit['withholding_year_unresolved']` with their own review notice.

A dividend paid on 31 December and booked in January keeps its withholding in the booking year.

### Instrument categories and booking codes

Instrument categories and StmtFunds activity codes are routed via module-level tables, not inline literals: `TOPF2_ASSET_CATEGORIES` / `KNOWN_UNROUTED_ASSET_CATEGORIES` for `assetCategory`, and `INCOME_ACTIVITY_CODES` / `KNOWN_IGNORED_ACTIVITY_CODES` / `FEE_ACTIVITY_CODES` / `MANUAL_REVIEW_ACTIVITY_CODES` for `activityCode`.

Anything not covered is collected by `register_unrouted_category` / `register_unhandled_activity_code` and surfaced as a review item (`audit['unrouted_asset_categories']`, `audit['unhandled_activity_codes']`) instead of being dropped silently. When adding support for a new category or code, extend the table rather than the branch, and add a case to `tests/test_asset_category_routing.py`.

### Transaction taxes (TTAX)

TTAX transaction taxes are the one review-class code with an automated path (`_collect_transaction_tax_adjustments`, covered by `tests/test_transaction_tax.py`): IBKR books the French (0.3 %, 0.4 % since 1 April 2025) and Spanish (0.2 %) financial transaction tax as one daily aggregate per security; its `tradeQuantity` (fallback: the number ending the description) is the day's net purchase quantity, purchases minus same-day sales, because both taxes are levied on the net position (for example a tax row whose text ends in `100` for two purchase fills of 40 and 60 shares, or in `1` for three purchases and two same-day sales of one share each).

For "Daily Trade Charge" rows the amount is distributed pro rata by trade value across the purchase fills of the day (never across sales); other TTAX texts still need a homogeneous group or a single fill confirmed by the quantity; sale-side tax reduces the closing trade, purchase-side tax is carried through CLOSED_LOTs (lot `transactionID` points at the opening fill; several closing fills in the same second share a lot by quantity).

A purchase tax booked in an earlier year (`prior_transaction_taxes.csv`) reduces the result of the tax year by the share of the lots sold in it; the purchase year must be among the loaded exports. Lots sold in earlier years are kept apart in `prior_closed_lots.csv`, which otherwise only proves which option sale a closing used up, so that shares sold before do not count again when a lot does not prove which purchase of the same second it closes. A booking that cannot be assigned becomes a review item if the security is sold in the tax year or one of its lots names the taxed purchase. Covered by `tests/test_prior_year_transaction_tax.py`.

An event is applied completely or not at all; anything unconfirmed stays a review item with a reason code, and the reasons are shown to the user (notice, Rechenwege table, TXT). Both the per-trade form (Italian derivative tax) and the daily aggregate were checked against real exports.

An export without any CLOSED_LOT row (Flex Query "Trades" without the "Closed Lots" level of detail) gets its own review reason `closed_lot_sektion_fehlt` and the notice `closed_lots_missing`, built from `audit['closed_lot_coverage']` (`lot_rows`, `closing_trades`, per-account `closing_trades_without_lots`, all summed in the merge).

## Extraction (`extract_ibkr_data.py`)

`read_export` reads one XML file and `extract` writes all exports of one account as CSV inputs. There is one path: a single export, several exports of the tax year and prior-year exports differ only in which sections are taken. The latest end date is the tax year; earlier years supply only trades, corporate actions, option transfers, transaction taxes, closed lots (for that tax and as proof of which option sale a closing used up), exchange rates and the currency ledger.

Exports of one account must not overlap, otherwise extraction raises `FlexExportError`. Therefore extraction deduplicates nothing: identical rows are separate fills, lots or bookings, and one `transactionID` can cover several bookings. A period that reaches back into the previous year counts from 1 January of its end year. `pnl_summary` rows of one year are summed per category, conid, ISIN, symbol and level, because a symbol can name several securities after a split. A section without rows writes no file. Regression: `tests/test_quarterly_history_extraction.py`.

Every message of `read_export` and `extract` names the file and what to do. The app checks all accounts before it calculates the first one and shows every problem at once (`classify_xmls`, `order_exports`). Regression: `test_unusable_uploads_name_file_and_remedy` in `tests/test_app_ui.py`.

The tax year always comes from the FlexStatement period; a period spanning two calendar years is accepted only if nothing is booked before the end year (opening balances only, `_first_booking_before`). The base currency comes from AccountInformation, or, if IBKR omits that section, from the StmtFunds `BaseCurrency` rows, else from trades at rate 1 (`account_info`). If neither is available, extraction raises instead of falling back to a default currency; exports of one year must share their base currency.

A prior-year export may use the other base (EUR or USD, an account switched its base): its trade rows carry `__base_currency__` and are converted with that base (`_source_base_currency` in `calculate_tax_report.py`), so a prior-year premium is removed at the rate of its selling year; its rows stay out of `fx_transactions.csv`, and any other prior-year base raises `FlexExportError`. Regression: `tests/test_history_base_currency.py`.

`validate_trade_fields` checks every export, also of prior years: a Flex Query whose trade rows lack `symbol`, `conid`, `transactionID` or `tradePrice` (on option rows also `underlyingSymbol`, `underlyingConid`, `openCloseIndicator` or `cost`) is rejected, because premiums could not be computed or assignments not linked to the delivered stock, and premiums would be taxed twice. The tax engine relies on these fields and has no fallback for them. A missing CLOSED_LOT section stays a review notice, critical once put assignments exist.

An export of the tax year without StmtFunds rows has no itemized dividends, interest, withholding tax or transaction taxes: `funds_gap` writes one row per such export to `funds_gaps.csv` (account, period and the base-currency totals of the CashReport `BASE_SUMMARY` row; its `transactionTax` minus the tax already booked in `Trade.taxes`), the core passes it on as `audit['funds_gaps']`, and the UI shows the critical review notice `funds_section_missing`. The totals are evidence only and never enter a form value; a CashReport that proves nothing was booked suppresses the notice. Regression: `tests/test_missing_funds_section.py`.

An export of the tax year without trade executions can lack option premiums and the results of derivatives; securities come at best from the performance summary. `trades_gap` writes one row per such export to `trades_gaps.csv` (account, period, number of trade bookings in StmtFunds and of instruments with realized results in the performance summary), the core passes it on as `audit['trades_gaps']`, and the UI shows the critical review notice `trades_section_missing`. Without such proof there is no notice, so accounts that did not trade stay quiet: currencies do not count, nor do maturities and mergers of securities (StmtFunds shows no sale, or the corporate action carries the realized result). Regression: `tests/test_missing_trades_section.py`.

CLOSED_LOT rows carry `closingTransactionID` (`closing_transaction_id`: transactionID of the directly preceding EXECUTION of the same conid and timestamp, empty otherwise).

### Fills without `tradeID`

Trade rows without a nonempty `tradeID` must retain their multiplicity: identical timestamps, quantities, prices, or PnL do not prove a duplicate fill. The calculator must not collapse them either. Cover changes through extraction, final values, and exports in the existing dedupe/history/UI tests.

## Other modules and folders

`etf_classification.py` maintains the InvStG fund classification table (Teilfreistellung rates) and documented treaty withholding-tax rates; `ecb_rates.py` holds the static ECB reference rates for USD.
