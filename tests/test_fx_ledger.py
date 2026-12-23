"""FX result in EUR from the currency ledger (Issue #123).

IBKR measures FX results in USD on USD-base accounts and on some EUR accounts.
The app then runs its own FIFO in EUR over every cash booking per currency.
All amounts are invented. Hand calculation of the main case (rate = EUR per
USD on the trade day):

    01.01. opening balance   1000 @ 0.90 (rate of the first day, estimated)
    10.01. sale             +1000 @ 0.80
    10.02. purchase         -1500 @ 0.85  1000 x -0.05 + 500 x 0.05 = -25
    10.03. purchase          -800 @ 0.88  500 x 0.08 = +40, 300 becomes debt
    10.04. dividend          +500 @ 0.92  repays 300: -12 (not taxable), 200 left
    11.05. tax               -100 @ 0.95  100 x 0.03 = +3
"""
import contextlib
import copy
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from datetime import date
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))
import extract_ibkr_data
import ui_model
from calculate_tax_report import (
    calculate_fx_ledger_results, calculate_tax, fx_ledger_rate_lookup,
    merge_report_data)

RATES = {'2026-01-01': 0.90, '2026-01-09': 0.80, '2026-02-10': 0.85,
         '2026-03-10': 0.88, '2026-04-10': 0.92, '2026-05-11': 0.95,
         '2026-06-30': 0.95}
BOOKINGS = [  # report day, trade day, code, amount
    ('2026-01-12', '2026-01-10', 'SELL', 1000),  # Saturday: Friday's rate
    ('2026-02-10', '2026-02-10', 'BUY', -1500),
    ('2026-03-10', '2026-03-10', 'BUY', -800),
    ('2026-04-10', '2026-04-10', 'DIV', 500),
    ('2026-05-11', '2026-05-11', 'FRTAX', -100),
]
PRIOR_RATES = {'2025-01-01': 0.95, '2025-06-10': 0.80, '2025-12-31': 0.90}
PRIOR = [('2025-06-10', '2025-06-10', 'SELL', 1000)]


def funds(bookings, start=0.0, currency='USD', extra=''):
    rows, balance = [], start
    for number, (booked, traded, code, amount) in enumerate(bookings):
        balance += amount
        rows.append(
            f'<StatementOfFundsLine levelOfDetail="Currency" currency="{currency}" '
            f'reportDate="{booked}" date="{traded}" activityCode="{code}" '
            f'activityDescription="{code} {number}" amount="{amount}" '
            f'balance="{balance}" fxRateToBase="1" transactionID="{code}{number}" />')
    return ''.join(rows) + extra, balance


def statement(bookings=BOOKINGS, start=1000.0, base='USD', rates=RATES,
              period=('2026-01-01', '2026-06-30'), end=None, extra='',
              body='', account='U1', funds_xml=None):
    """One Flex export. EUR accounts quote USD->EUR, USD accounts EUR->USD."""
    lines, closing = funds(bookings, start, extra=extra)
    if funds_xml is not None:
        lines = funds_xml
    quotes = ''.join(
        f'<ConversionRate reportDate="{day}" fromCurrency="USD" toCurrency="EUR" rate="{rate}" />'
        if base == 'EUR' else
        f'<ConversionRate reportDate="{day}" fromCurrency="EUR" toCurrency="USD" rate="{1 / rate!r}" />'
        for day, rate in rates.items())
    return f'''<FlexQueryResponse><FlexStatements count="1">
<FlexStatement accountId="{account}" fromDate="{period[0]}" toDate="{period[1]}">
<AccountInformation accountId="{account}" currency="{base}" />
<StmtFunds>{lines}</StmtFunds>
<CashReport><CashReportCurrency currency="USD" levelOfDetail="Currency"
 startingCash="{start}" endingCash="{closing if end is None else end}" /></CashReport>
<ConversionRates>{quotes}</ConversionRates>{body}
</FlexStatement></FlexStatements></FlexQueryResponse>'''


def prior(base='EUR', end=None):
    return statement(PRIOR, 0.0, base, PRIOR_RATES,
                     ('2025-01-01', '2025-12-31'), end)


def report(*documents, quarterly=False, ecb=None, **kwargs):
    """Extract (last document = tax year unless quarterly) and calculate.

    ``ecb`` replaces the embedded ECB rates (default: none), so that the
    invented rates of a prior year count.
    """
    with tempfile.TemporaryDirectory() as tmp, \
            contextlib.redirect_stdout(io.StringIO()), \
            patch('calculate_tax_report.fetch_ecb_rates',
                  side_effect=lambda year: {
                      day: rate for day, rate in (ecb or {}).items()
                      if day.year == year}):
        paths = []
        for number, document in enumerate(documents):
            path = os.path.join(tmp, f'{number}.xml')
            Path(path).write_text(document, encoding='utf-8')
            paths.append(path)
        out = os.path.join(tmp, 'out')
        os.makedirs(out)
        if quarterly:
            extract_ibkr_data.extract_quarterly_xmls(paths, out)
        elif len(paths) > 1:
            extract_ibkr_data.extract_fx_multi_xml(paths, out)
        else:
            extract_ibkr_data.parse_ibkr_xml(paths[0], out)
        return calculate_tax(out, **kwargs)


def final(data):
    toggles = ui_model.effective_toggles(
        ui_model.default_toggles(), ui_model.toggle_availability(data))
    return ui_model.build_final_values(data, toggles)


def notices(data):
    return {n['id']: n for n in ui_model.collect_notices(data)}


class FxLedger(unittest.TestCase):
    def assert_usd(self, data, gain, loss, **expected):
        usd = data['fx_results']['USD']
        self.assertAlmostEqual(usd['gain'], gain, 6)
        self.assertAlmostEqual(usd['loss'], loss, 6)
        for key, value in expected.items():
            self.assertAlmostEqual(usd[key], value, 6, key)

    def test_hand_calculation(self):
        data = report(statement())
        self.assertEqual((data['fx_source'], data['fx_unresolved']), ('ledger', []))
        self.assert_usd(data, 43, -25, net=18, raw_net=6,
                        debt_repayments=1, debt_repayment_pnl=-12)
        values = final(data)
        self.assertFalse(values['fx_incomplete'])
        # The dividend itself is income of 500 x 0.92 = 460.
        self.assertAlmostEqual(values['topf_2'], 460 + 18, 6)
        self.assertAlmostEqual(values['zeile_19'], 460 + 18, 6)
        self.assertAlmostEqual(values['zeile_22'], 25, 6)

    def test_toggle_off_includes_debt_repayment(self):
        data = report(statement(), fx_margin_correction_enabled=False)
        self.assert_usd(data, 43, -37, net=6, corrected_net=18)
        self.assertAlmostEqual(final(data)['zeile_19'], 460 + 6, 6)
        # The notice names what is booked, not the corrected value.
        self.assertIn('+6,00 EUR', notices(data)['fx_ledger_computed']['body'])

    def test_opening_balance_without_acquisition_is_a_review_case(self):
        note = notices(report(statement()))['fx_ledger_opening_estimated']
        self.assertEqual(note['class'], 'prueffall')
        self.assertIn('1.000,00 im Steuerjahr verwendet', note['body'])
        self.assertIn('-50,00 EUR', note['body'])

    def test_prior_year_supplies_the_acquisition(self):
        # The account switched its base: the prior year is an EUR export.
        for base in ('EUR', 'USD'):
            with self.subTest(prior_base=base):
                data = report(prior(base), statement())
                self.assert_usd(data, 118, 0)  # 75 + 40 + 3
                self.assertNotIn('fx_ledger_opening_estimated', notices(data))
                self.assertTrue(data['fx_has_prior_data'])

    def test_prior_year_without_ledger_keeps_the_opening_balance(self):
        # Both exports share 31 December; the empty one must not cover it.
        empty = statement(PRIOR, 0.0, period=('2025-01-01', '2025-12-31'),
                          rates=PRIOR_RATES).replace(
            'levelOfDetail="Currency" currency="USD" reportDate',
            'levelOfDetail="BaseCurrency" currency="USD" reportDate')
        for first_day in ('2025-12-31', '2026-01-01'):
            with self.subTest(first_day):
                data = report(empty, statement(period=(first_day, '2026-06-30')))
                self.assert_usd(data, 43, -25)
                self.assertIn('fx_ledger_opening_estimated', notices(data))

    def test_missing_year_between_two_exports_breaks_the_fifo(self):
        # 2024 ends with 1000 @ 0.70. Without 2025 nobody knows whether these
        # dollars are still there, unless the balance did not change.
        old = statement([('2024-06-10', '2024-06-10', 'SELL', 1000)], 0.0,
                        rates={'2024-06-10': 0.70},
                        period=('2024-01-01', '2024-12-31'))
        same = report(old, statement(start=1000.0))
        self.assertAlmostEqual(same['fx_results']['USD']['net'], 218)  # 175+40+3
        data = report(old, statement(start=900.0))
        # 900 x -0.05 + 600 x 0.05, 400 x 0.08, then 400 debt, 100 left: 3
        self.assert_usd(data, 32 + 3, -15)
        [entry] = data['audit']['fx_ledger']
        self.assertAlmostEqual(entry['estimated_quantity'], 900)
        self.assertEqual(entry['gaps'], [])

    def test_interim_cash_report_does_not_move_the_position(self):
        # The closing cash of the first half contradicts its own ledger, but
        # the second half continues exactly where the ledger ended.
        first = statement(BOOKINGS[:2], 1000.0, end=100.0,
                          period=('2026-01-01', '2026-02-28'))
        second = statement(BOOKINGS[2:], 500.0, period=('2026-03-01', '2026-06-30'))
        data = report(first, second, quarterly=True)
        self.assert_usd(data, 43, -25)
        self.assertEqual(data['audit']['fx_ledger'][0]['gaps'], [])

    def test_ledger_and_income_use_the_same_rate(self):
        # A USD account values income with the ECB rate where it has one. The
        # same dollars enter the FIFO at that rate, so that income and FX
        # result together are the euros finally received (900).
        ecb = {date(2025, 1, 2): 0.95, date(2025, 1, 3): 0.90}
        rows = [('2025-01-02', '2025-01-02', 'DIV', 1000),
                ('2025-01-03', '2025-01-03', 'BUY', -1000)]
        data = report(statement(rows, 0.0, rates={'2025-01-02': 0.80},
                                period=('2025-01-01', '2025-12-31')), ecb=ecb)
        self.assertAlmostEqual(data['dividends_eur'], 950)
        self.assert_usd(data, 0, -50)

    def test_prior_year_keeps_the_rate_series_of_its_own_base(self):
        # The EUR export of 2025 valued its income with IBKR's rate (0.80),
        # so its dollars keep that cost in 2026 although an ECB rate exists.
        ecb = {date(2025, 6, 10): 0.70}
        self.assert_usd(report(prior('EUR'), statement(), ecb=ecb), 118, 0)
        self.assert_usd(report(prior('USD'), statement(), ecb=ecb), 218, 0)

    def test_split_tax_year_equals_one_export(self):
        first = statement(BOOKINGS[:2], 1000.0, period=('2026-01-01', '2026-02-28'))
        second = statement(BOOKINGS[2:], 500.0, period=('2026-03-01', '2026-06-30'))
        data = report(first, second, quarterly=True)
        self.assert_usd(data, 43, -25)
        # CLI: a repeated or overlapping export books no day twice.
        data = report(first, statement(), quarterly=True)
        self.assert_usd(data, 43, -25)

    def test_equal_bookings_of_one_export_both_count(self):
        twice = [BOOKINGS[0], ('2026-02-10', '2026-02-10', 'BUY', -500),
                 ('2026-02-10', '2026-02-10', 'BUY', -500)]
        lines, _ = funds(twice, 1000.0)
        lines = lines.replace('BUY 2', 'BUY 1').replace('BUY2', 'BUY1')
        self.assert_usd(report(statement(twice, funds_xml=lines)), 0, -50)

    def test_eur_account_measured_in_dollars(self):
        # functionalCurrency USD on an EUR account: same FIFO, no fallback to
        # IBKR's rows, the CSV or the approximation.
        rows = '''<FxTransactions><FxTransaction reportDate="2026-04-10"
            functionalCurrency="USD" fxCurrency="EUR" quantity="-10"
            realizedPL="999" code="C" levelOfDetail="TRANSACTION" /></FxTransactions>'''
        data = report(statement(base='EUR', body=rows))
        self.assertEqual((data['fx_source'], data['fx_unresolved']), ('ledger', []))
        self.assert_usd(data, 43, -25)
        self.assertEqual(set(data['fx_results']), {'USD'})

    def test_eur_account_with_eur_results_keeps_ibkr(self):
        rows = '''<FxTransactions><FxTransaction reportDate="2026-04-10"
            functionalCurrency="EUR" fxCurrency="USD" quantity="-10"
            realizedPL="7" code="C" levelOfDetail="TRANSACTION" /></FxTransactions>'''
        data = report(statement(base='EUR', body=rows))
        self.assertEqual(data['fx_source'], 'xml')
        self.assertAlmostEqual(data['fx_total_gain'], 7)
        self.assertEqual(data['audit']['fx_ledger'], [])

    def test_exchange_against_euro_uses_the_executed_rate(self):
        def legs(euro):
            return [('2026-05-11', '2026-05-11', 'FOREX', -100)], (
                '<StatementOfFundsLine levelOfDetail="Currency" currency="EUR" '
                'reportDate="2026-05-11" date="2026-05-11" activityCode="FOREX" '
                f'activityDescription="Trading Currency Leg" amount="{euro}" '
                'balance="0" transactionID="FOREX0" />')
        # 0.50 is no rate of this trade.
        for euro, result in ((96, 6), (50, 5)):
            bookings, extra = legs(euro)
            lines, _ = funds(bookings, 1000.0, extra=extra)
            lines = lines.replace('"FOREX 0"', '"Traded Currency Leg"')
            data = report(statement(bookings, funds_xml=lines))
            with self.subTest(euro=euro):
                self.assert_usd(data, result, 0)
        # The commission shares the ID, but is paid at the rate of the day.
        extra = legs(96)[1] + (
            '<StatementOfFundsLine levelOfDetail="Currency" currency="USD" '
            'reportDate="2026-05-11" date="2026-05-11" activityCode="FOREX" '
            'activityDescription="Commission from Forex Trade" amount="-10" '
            'balance="890" transactionID="FOREX0" />')
        lines = funds(legs(96)[0], 1000.0, extra=extra)[0].replace(
            '"FOREX 0"', '"Traded Currency Leg"')
        self.assert_usd(report(statement(legs(96)[0], funds_xml=lines)), 6.5, 0)

    def test_gap_between_ledger_and_closing_cash(self):
        data = report(prior(end=1400.0), statement(start=1400.0))
        [entry] = data['audit']['fx_ledger']
        [gap] = entry['gaps']
        self.assertEqual((gap['date'], round(gap['quantity'], 2)),
                         ('2026-01-01', 400.0))
        self.assertIn('+400,00', notices(data)['fx_ledger_gap']['body'])
        # Known acquisitions, only the difference is adjusted: no opening case.
        self.assertNotIn('fx_ledger_opening_estimated', notices(data))
        # A difference at the very end stays visible, also without a disposal.
        for bookings in (BOOKINGS, [BOOKINGS[0]]):
            late = report(statement(bookings, end=5000.0))
            self.assertIn('fx_ledger_gap', notices(late))
        # Cents stay silent, the ledger still follows the stated balance.
        small = report(prior(end=1000.5), statement(start=1000.5))
        self.assertNotIn('fx_ledger_gap', notices(small))
        # 0.5 @ 0.90 more: 74.95 + 500.5 x 0.08 + 3
        self.assertAlmostEqual(small['fx_results']['USD']['net'], 117.99)

    def test_without_credit_interest_the_tax_norm_is_open(self):
        big = [(b, t, c, a * 100) for b, t, c, a in BOOKINGS]
        self.assertIn('fx_ledger_no_interest',
                      notices(report(statement(big, 100000.0))))
        paid = big + [('2026-06-30', '2026-06-30', 'CINT', 5)]
        for text, asks in (('USD Credit Interest for May-2026', False),
                           ('USD IBKR Managed Securities (SYEP) Interest', True)):
            document = statement(paid, 100000.0).replace('CINT 5', text)
            self.assertEqual(
                'fx_ledger_no_interest' in notices(report(document)), asks, text)

    def test_missing_evidence_keeps_the_section_open(self):
        only_base = ('<StatementOfFundsLine levelOfDetail="BaseCurrency" '
                     'currency="USD" reportDate="2026-04-10" date="2026-04-10" '
                     'activityCode="DEP" activityDescription="x" amount="5" '
                     'balance="5" fxRateToBase="1" transactionID="1" />')
        no_balance = funds(BOOKINGS, 1000.0)[0].replace('balance=', 'x=')
        cases = {
            'missing': (statement(funds_xml=only_base),
                        'Dem Export fehlen die Kontobewegungen je Währung'),
            'balance': (statement(funds_xml=no_balance).replace(
                'startingCash=', 'y='), 'nennt der Export keinen Anfangssaldo'),
            'rate': (statement([('2026-03-02', '2026-03-02', 'BUY', -5)]),
                     'fehlt am 2026-03-02 ein Umrechnungskurs'),
        }
        for problem, (document, text) in cases.items():
            with self.subTest(problem):
                data = report(document)
                [issue] = data['fx_unresolved']
                self.assertEqual((issue['reason'], issue['problem']),
                                 ('usd_base', problem))
                self.assertEqual((data['fx_results'], data['fx_total_gain']), ({}, 0))
                self.assertTrue(final(data)['fx_incomplete'])
                self.assertIn(text, ui_model.fx_review_note(data))
                self.assertIn('FX ungeklärt', ui_model.fx_preview_caution(data))

    def test_quiet_account_has_no_fx_result(self):
        data = report(statement([], 1000.0, funds_xml=''))
        self.assertEqual((data['fx_source'], data['fx_results']), ('ledger', {}))
        self.assertFalse(final(data)['fx_incomplete'])

    def test_rates_of_other_currencies(self):
        rate = fx_ledger_rate_lookup([
            {'reportDate': '2026-03-06', 'fromCurrency': 'EUR',
             'toCurrency': 'USD', 'rate': '1.25'},
            {'reportDate': '2026-03-06', 'fromCurrency': 'GBP',
             'toCurrency': 'USD', 'rate': '1.5'},
            {'reportDate': '2026-03-06', 'fromCurrency': 'CHF',
             'toCurrency': 'EUR', 'rate': '1.1'}], {'2026-03-20': 0.7})
        self.assertAlmostEqual(rate('USD', '2026-03-06'), 0.8)
        self.assertAlmostEqual(rate('GBP', '2026-03-08'), 1.2)  # cross, Sunday
        self.assertAlmostEqual(rate('CHF', '2026-03-06'), 1.1)
        self.assertAlmostEqual(rate('USD', '2026-03-20'), 0.7)  # fills a missing day
        self.assertIsNone(rate('USD', '2026-03-05'))
        self.assertAlmostEqual(rate('USD', '2026-03-05', forward=True), 0.8)
        self.assertIsNone(rate('USD', '2026-03-14'))  # older than seven days

    def test_split_lot_and_debt_opening(self):
        rows = [{'kind': 'start', 'currency': 'USD', 'amount': '-100',
                 'periodFrom': '2026-01-01', 'periodTo': '2026-12-31'},
                {'kind': 'booking', 'currency': 'USD', 'amount': '300',
                 'reportDate': '2026-02-10', 'date': '2026-02-10',
                 'periodFrom': '2026-01-01', 'periodTo': '2026-12-31'},
                {'kind': 'booking', 'currency': 'USD', 'amount': '-250',
                 'reportDate': '2026-03-10', 'date': '2026-03-10',
                 'periodFrom': '2026-01-01', 'periodTo': '2026-12-31'}]
        rates = {'2026-01-01': 0.9, '2026-02-10': 0.8, '2026-03-10': 0.85}
        ledger = calculate_fx_ledger_results(
            rows, lambda _c, day, _base, forward=False: rates[day], 2026)
        usd = ledger['results']['USD']
        self.assertAlmostEqual(usd['debt_repayment_pnl'], 10)
        # Only 200 of the 300 became a lot, the last 50 are new debt.
        self.assertAlmostEqual(usd['net'], 10)

    def test_two_accounts(self):
        a, b = report(statement()), report(statement(account='U2'))
        merged = merge_report_data([copy.deepcopy(a), copy.deepcopy(b)])
        self.assertEqual([e['account_id'] for e in merged['audit']['fx_ledger']],
                         ['U1', 'U2'])
        self.assertAlmostEqual(merged['fx_results']['USD']['net'], 36)
        text = notices(merged)['fx_ledger_computed']['body']
        self.assertIn('USD (Konto U1) +18,00 EUR; USD (Konto U2) +18,00 EUR', text)
