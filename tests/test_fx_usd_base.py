"""FX result of a USD-base account (Issue #123).

IBKR reports FX results of a USD-base account from the dollar's perspective
(functionalCurrency USD, foreign currency e.g. EUR). German tax looks at the
USD balance in EUR. The app computes that from the currency ledger
(tests/test_fx_ledger.py). These tests cover exports without such a ledger:
the FX section stays open (not zero) and the report is provisional, as for an
EUR account whose FX result IBKR reports in USD.
"""
import contextlib
import csv
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ui_model
from calculate_tax_report import FxCurrencyError, calculate_tax

TAX_YEAR = 2026


def _write_csv(path, rows):
    fields = sorted({key for row in rows for key in row})
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _fx_row(day, quantity, realized_pl, code, functional, foreign):
    return {
        'reportDate': day, 'dateTime': f'{day} 10:00:00',
        'functionalCurrency': functional, 'fxCurrency': foreign,
        'activityDescription': 'CASH: EUR.USD', 'quantity': str(quantity),
        'proceeds': '0', 'cost': '0', 'realizedPL': str(realized_pl),
        'code': code, 'levelOfDetail': 'TRANSACTION',
    }


def _report(base, fx_rows=None, account='U1', fx_tx_rows=None, **kwargs):
    with tempfile.TemporaryDirectory() as tmp:
        _write_csv(os.path.join(tmp, 'account_info.csv'), [{
            'accountId': account, 'currency': base,
            'tax_year': str(TAX_YEAR), 'fx_transactions_count': '0'}])
        _write_csv(os.path.join(tmp, 'conversion_rates.csv'), [
            {'reportDate': f'{TAX_YEAR}-{month:02d}-01', 'fromCurrency': 'USD',
             'toCurrency': 'EUR', 'rate': '0.85'} for month in range(1, 13)])
        if fx_rows is not None:
            _write_csv(os.path.join(tmp, 'fx_realized_pnl.csv'), fx_rows)
        if fx_tx_rows is not None:
            _write_csv(os.path.join(tmp, 'fx_transactions.csv'), fx_tx_rows)
        with contextlib.redirect_stdout(io.StringIO()):
            return calculate_tax(tmp, tax_year=TAX_YEAR, **kwargs)


def _final(report):
    toggles = ui_model.effective_toggles(
        ui_model.default_toggles(), ui_model.toggle_availability(report))
    return ui_model.build_final_values(report, toggles)


class UsdBaseFx(unittest.TestCase):
    def test_dollar_view_result_is_not_booked(self):
        # Selling 10,000 EUR for USD: IBKR books +31.40 USD on the EUR lot.
        report = _report('USD', [
            _fx_row('2026-06-15', 10000, 0, 'O', 'USD', 'EUR'),
            _fx_row('2026-06-15', -10000, 31.4, 'C', 'USD', 'EUR'),
        ])
        self.assertEqual(report['fx_source'], 'unresolved')
        self.assertEqual(report['fx_results'], {})
        self.assertEqual(report['fx_total_gain'], 0)
        [issue] = report['fx_unresolved']
        self.assertEqual(issue['reason'], 'usd_base')
        self.assertEqual(issue['account_id'], 'U1')
        self.assertEqual((issue['row_count'], issue['fx_currencies']), (2, ['EUR']))
        final = _final(report)
        self.assertTrue(final['fx_incomplete'])
        self.assertEqual((final['topf_2'], final['zeile_19'], final['zeile_22']), (0, 0, 0))

    def test_no_other_fx_path_books_a_usd_account(self):
        rows = [_fx_row('2026-06-15', -10000, 31.4, 'C', 'USD', 'EUR')]
        cash = [{'currency': 'EUR', 'activityCode': 'DEP', 'activityDescription': '',
                 'amount': '1000', 'fxRateToBase': '1.1', 'date': '2026-03-02',
                 'transactionID': '1', 'balance': '1000', 'symbol': '',
                 'tradePrice': ''}]
        for kwargs in ({'fx_margin_correction_enabled': False},
                       {'fx_csv_path': '/nonexistent/ibkr.csv'}, {}):
            with self.subTest(**kwargs):
                report = _report('USD', rows, fx_tx_rows=cash, **kwargs)
                self.assertEqual(report['fx_source'], 'unresolved')
                self.assertEqual(report['fx_results'], {})
                self.assertEqual(_final(report)['topf_2'], 0)

    def test_inconsistent_currency_fields_still_stop(self):
        # Rows are not booked, but a malformed FX section stays a loud error.
        for functional, foreign in (('', 'EUR'), ('USD', ''), ('CAD', 'CHF'),
                                    ('USD', 'USD')):
            with self.subTest(functional=functional, foreign=foreign):
                with self.assertRaises(FxCurrencyError):
                    _report('USD', [_fx_row('2026-06-15', -100, 1, 'C',
                                            functional, foreign)])

    def test_fx_loss_and_prior_year_rows_leave_other_income_untouched(self):
        # A dollar-view FX loss and rows of other years change nothing booked;
        # only the tax-year rows count for the review details.
        rows = [_fx_row('2025-11-03', -500, -40, 'C', 'USD', 'EUR'),
                _fx_row('2026-06-15', -10000, -120.5, 'C', 'USD', 'EUR'),
                _fx_row('2026-07-06', -800, 3, 'C', 'USD', 'GBP')]
        report = _report('USD', rows)
        baseline = _report('USD')
        self.assertEqual((report['fx_total_gain'], report['fx_total_loss']), (0, 0))
        self.assertNotIn('Devisen', report.get('topf2_by_category', {}))
        final, base = _final(report), _final(baseline)
        for key in ('topf_1', 'topf_2', 'zeile_19', 'zeile_22', 'zeile_23'):
            self.assertEqual(final[key], base[key], key)
        [issue] = report['fx_unresolved']
        self.assertEqual((issue['row_count'], issue['fx_currencies'],
                          issue['first_report_date']), (2, ['EUR', 'GBP'], '2026-06-15'))

    def test_two_usd_accounts_in_note_and_caution(self):
        merged = {'fx_unresolved': _report('USD', account='U1')['fx_unresolved']
                  + _report('USD', account='U2')['fx_unresolved']}
        note = ui_model.fx_review_note(merged)
        self.assertIn('Konto U1: Kontobasiswährung USD', note)
        self.assertIn('Konto U2: Kontobasiswährung USD', note)
        self.assertEqual(note.count('Warum IBKRs Werte nicht passen:'), 1)
        self.assertIn('FX ungeklärt (Konten U1, U2)', ui_model.fx_preview_caution(merged))

    def test_other_base_currency_stops(self):
        # Only EUR and USD accounts are converted; CHF must not pass as EUR.
        with self.assertRaises(FxCurrencyError):
            _report('CHF', [_fx_row('2026-06-15', -100, 100, 'C', 'CHF', 'EUR')])

    def test_empty_base_and_result_currency_stop(self):
        # Direct call without a base: an empty result currency must not pass
        # as matching and be booked 1:1 as EUR.
        with self.assertRaises(FxCurrencyError):
            _report('', [_fx_row('2026-06-15', -5000, 350, 'C', '', 'USD')])

    def test_row_without_report_date_is_ignored(self):
        # No trades, no funds: the undated row must not break the run.
        row = dict(_fx_row('2026-06-15', -100, 1, 'C', 'USD', 'EUR'), reportDate='')
        [issue] = _report('USD', [row])['fx_unresolved']
        self.assertEqual(issue['row_count'], 0)

    def test_without_fx_transactions_still_open(self):
        # No IBKR FX data at all: the USD balance result is still missing.
        report = _report('USD')
        [issue] = report['fx_unresolved']
        self.assertEqual((issue['reason'], issue['row_count']), ('usd_base', 0))
        note = ui_model.fx_review_note(report)
        self.assertIn('Kontobasiswährung USD, Steuerjahr 2026.', note)
        self.assertIn('Statement of Funds', note)
        self.assertNotIn('functionalCurrency=', note)
        ids = {n['id'] for n in ui_model.collect_notices(report)}
        self.assertIn('fx_currency_unresolved', ids)
        self.assertNotIn('missing_fx_transactions', ids)
        caution = ui_model.fx_preview_caution(report)
        self.assertIn('FX ungeklärt (Konto U1)', caution)

    def test_eur_base_keeps_ibkr_result(self):
        report = _report('EUR', [
            _fx_row('2026-06-15', -1000, 10, 'C', 'EUR', 'USD')])
        self.assertEqual(report['fx_source'], 'xml')
        self.assertFalse(report['fx_unresolved'])
        self.assertAlmostEqual(report['fx_total_gain'], 10)

    def test_note_names_both_kinds_of_open_accounts(self):
        usd = _report('USD', account='U1')
        eur = _report('EUR', [
            _fx_row('2026-06-15', -1000, 10, 'C', 'USD', 'HKD')], account='U2')
        self.assertEqual(eur['fx_unresolved'][0]['reason'], 'functional_currency')
        note = ui_model.fx_review_note(
            {'fx_unresolved': eur['fx_unresolved'] + usd['fx_unresolved']})
        self.assertIn('Konto U2: Kontobasiswährung EUR', note)
        self.assertIn('functionalCurrency=USD, Währungen HKD', note)
        self.assertIn('Konto U1: Kontobasiswährung USD', note)
        self.assertEqual(note.count('Warum IBKRs Werte nicht passen:'), 1)


if __name__ == '__main__':
    unittest.main()
