"""Prior-year export with another base currency than the tax year.

An account can switch its base between EUR and USD. fxRateToBase of a
prior-year row then converts into the prior year's base. Real case: EUR-base
2025, USD-base 2026; the prior-year premium correction was converted twice
(EUR rate x USD/EUR) and 35,600 EUR too small.
"""
import contextlib
import csv
import io
import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import calculate_tax_report as ct
from calculate_tax_report import calculate_tax
from extract_ibkr_data import (
    HISTORY_BASE_FIELD,
    FlexExportError,
    extract_fx_multi_xml,
)
from tests.test_tageskurs_gross_bucket import _write_csv

PREMIUM_NET = 5 * 100 - 1.26  # tradePrice 5, multiplier 100, commission 1.26


def _xml(tmp, name, base, from_date, to_date, body):
    path = os.path.join(tmp, name)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse>
  <FlexStatements count="1">
    <FlexStatement accountId="U1" fromDate="{from_date}" toDate="{to_date}">
      <AccountInformation accountId="U1" name="Synthetic" currency="{base}" />
      {body}
    </FlexStatement>
  </FlexStatements>
</FlexQueryResponse>
""")
    return path


def _option(trade_id, day, buy_sell, quantity, price, commission, pnl, fx,
            open_close):
    return f"""<Trade tradeID="{trade_id}" transactionID="{trade_id}"
        accountId="U1" levelOfDetail="EXECUTION" assetCategory="OPT"
        conid="555" symbol="RUTW 260130P02520000" underlyingSymbol="RUTW"
        strike="2520" putCall="P" expiry="2026-01-30" multiplier="100"
        currency="USD" dateTime="{day} 10:00:00" tradeDate="{day}"
        reportDate="{day}" buySell="{buy_sell}" openCloseIndicator="{open_close}"
        quantity="{quantity}" tradePrice="{price}" closePrice="{price}"
        ibCommission="{commission}" fifoPnlRealized="{pnl}"
        fxRateToBase="{fx}" transactionType="ExchTrade" />"""


def _rates(days, from_currency, to_currency, rate):
    return ''.join(
        f'<ConversionRate reportDate="{day}" fromCurrency="{from_currency}" '
        f'toCurrency="{to_currency}" rate="{rate}" />' for day in days)


def _read_csv(path):
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))


def _run(history_base, history_fx, main_base, main_fx, main_rates,
         year=2026, history_rates='', history_trades=''):
    """Short put sold 12.12. of the prior year (history), bought back 09.01."""
    prior = year - 1
    # FX ledger row in the tax year's foreign currency (kept on same base).
    foreign = 'EUR' if main_base == 'USD' else 'USD'
    with tempfile.TemporaryDirectory() as tmp:
        history = _xml(tmp, f'history_{prior}.xml', history_base,
                       f'{prior}-01-01', f'{prior}-12-31', f"""
      <Trades>{_option('S1', f'{prior}-12-12', 'SELL', '-1', '5', '-1.26',
                       '0', history_fx, 'O')}{history_trades}</Trades>
      <StmtFunds>
        <StatementOfFunds transactionID="FX_HIST" levelOfDetail="Currency"
               activityDescription="Starting Balance" date="{prior}-01-01"
               currency="{foreign}" amount="1000" balance="1000"
               fxRateToBase="{history_fx}" />
      </StmtFunds>
      <ConversionRates>{history_rates}</ConversionRates>""")
        main = _xml(tmp, f'main_{year}.xml', main_base, f'{year}-01-01',
                    f'{year}-12-18', f"""
      <Trades>{_option('B1', f'{year}-01-09', 'BUY', '1', '1', '0', '398.74',
                       main_fx, 'C')}</Trades>
      <ConversionRates>{main_rates}</ConversionRates>""")
        out = os.path.join(tmp, 'out')
        os.mkdir(out)
        with contextlib.redirect_stdout(io.StringIO()):
            extract_fx_multi_xml([history, main], out)
            report = calculate_tax(out)
        trades = _read_csv(os.path.join(out, 'trades.csv'))
        fx_path = os.path.join(out, 'fx_transactions.csv')
        fx_ids = ({r.get('transactionID') for r in _read_csv(fx_path)}
                  if os.path.exists(fx_path) else set())
        return report, trades, fx_ids


class HistoryBaseCurrency(unittest.TestCase):
    def test_eur_history_premium_keeps_rate_of_selling_year(self):
        # Real case: EUR-base 2025 (USD->EUR 0.85178), USD-base 2026.
        report, trades, fx_ids = _run(
            'EUR', '0.85178', 'USD', '1',
            _rates(['2026-01-08', '2026-01-09'], 'EUR', 'USD', '1.17'))
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM_NET * 0.85178, places=6)
        sell = next(t for t in trades if t['tradeID'] == 'S1')
        close = next(t for t in trades if t['tradeID'] == 'B1')
        self.assertEqual(sell[HISTORY_BASE_FIELD], 'EUR')
        self.assertFalse(close.get(HISTORY_BASE_FIELD))
        # EUR balances of the EUR-base year are no FX lots of a USD base.
        self.assertNotIn('FX_HIST', fx_ids)

    def test_usd_history_premium_in_eur_year_uses_usd_eur_rate(self):
        report, trades, fx_ids = _run(
            'USD', '1', 'EUR', '0.85',
            _rates(['2026-01-08', '2026-01-09'], 'USD', 'EUR', '0.85'))
        usd_eur = ct.fetch_ecb_rates(2025)[date(2025, 12, 12)]
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM_NET * usd_eur, places=6)
        sell = next(t for t in trades if t['tradeID'] == 'S1')
        self.assertEqual(sell[HISTORY_BASE_FIELD], 'USD')
        self.assertNotIn('FX_HIST', fx_ids)

    def test_usd_history_without_rates_is_loud(self):
        # No bundled ECB rates for 2023 and no ConversionRates in the prior
        # year: never 1:1 USD as EUR.
        with self.assertRaises(ct.FxCurrencyError):
            _run('USD', '1', 'EUR', '0.91',
                 _rates(['2024-01-09'], 'USD', 'EUR', '0.91'), year=2024)

    def test_usd_history_uses_its_own_conversion_rates(self):
        report, _, _ = _run(
            'USD', '1', 'EUR', '0.91',
            _rates(['2024-01-09'], 'USD', 'EUR', '0.91'), year=2024,
            history_rates=_rates(['2023-12-12'], 'EUR', 'USD', '1.10'))
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM_NET / 1.10, places=6)

    def test_usd_history_eur_trade_rate_wins_as_in_selling_year(self):
        # In the USD-base year IBKR's EUR trades rank before ECB and
        # ConversionRates; the correction must use the same rate.
        eur_trade = """<Trade tradeID="E1" transactionID="E1" accountId="U1"
            levelOfDetail="EXECUTION" assetCategory="STK" conid="999"
            symbol="EURSTK" currency="EUR" dateTime="2023-12-12 11:00:00"
            tradeDate="2023-12-12" reportDate="2023-12-12" buySell="BUY"
            openCloseIndicator="O" quantity="1" tradePrice="100"
            closePrice="100" ibCommission="0" fifoPnlRealized="0"
            fxRateToBase="1.25" transactionType="ExchTrade" />"""
        report, _, _ = _run(
            'USD', '1', 'EUR', '0.91',
            _rates(['2024-01-09'], 'USD', 'EUR', '0.91'), year=2024,
            history_rates=_rates(['2023-12-12'], 'EUR', 'USD', '1.10'),
            history_trades=eur_trade)
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM_NET / 1.25, places=6)

    def test_unrelated_usd_history_row_without_rates_is_quiet(self):
        # A USD-base prior year without rates only fails where a booked
        # amount needs its rate; an unrelated purchase does not.
        common = dict(assetCategory='STK', currency='USD', subCategory='COMMON',
                      multiplier='1', ibCommission='0',
                      transactionType='ExchTrade')
        old_buy = dict(common, tradeID='old', transactionID='old', conid='1',
                       symbol='OLD', isin='US0000000001', underlyingSymbol='OLD',
                       dateTime='2023-06-01 10:00:00', tradeDate='2023-06-01',
                       reportDate='2023-06-01', buySell='BUY',
                       openCloseIndicator='O', quantity='1', cost='100',
                       proceeds='-100', tradePrice='100', fifoPnlRealized='0',
                       fxRateToBase='1', **{HISTORY_BASE_FIELD: 'USD'})
        new = dict(common, conid='2', symbol='NEW', isin='US0000000002',
                   underlyingSymbol='NEW', fxRateToBase='0.9')
        opening = dict(new, tradeID='open', transactionID='open',
                       dateTime='2024-02-01 10:00:00', tradeDate='2024-02-01',
                       reportDate='2024-02-01', buySell='BUY',
                       openCloseIndicator='O', quantity='10', cost='1000',
                       proceeds='-1000', tradePrice='100', fifoPnlRealized='0')
        closing = dict(new, tradeID='close', transactionID='close',
                       dateTime='2024-03-01 10:00:00', tradeDate='2024-03-01',
                       reportDate='2024-03-01', buySell='SELL',
                       openCloseIndicator='C', quantity='-10', cost='-1000',
                       proceeds='1010', tradePrice='101', fifoPnlRealized='10')
        lot = dict(new, openDateTime=opening['dateTime'],
                   dateTime=closing['dateTime'], tradeDate='',
                   reportDate=closing['reportDate'], transactionID='open',
                   buySell='SELL', quantity='10', cost='1000',
                   fifoPnlRealized='10')
        rates = [dict(reportDate=day, fromCurrency='USD', toCurrency='EUR',
                      rate='0.9') for day in ('2024-02-01', '2024-03-01')]
        with tempfile.TemporaryDirectory() as tmp:
            for name, rows in [
                    ('trades', [old_buy, opening, closing]),
                    ('closed_lots', [lot]),
                    ('account_info', [dict(currency='EUR', tax_year='2024',
                                           fx_transactions_count='0')]),
                    ('conversion_rates', rates)]:
                _write_csv(str(Path(tmp) / (name + '.csv')), rows)
            with contextlib.redirect_stdout(io.StringIO()):
                report = calculate_tax(tmp)
        self.assertAlmostEqual(report['stocks_gain_eur'], 9.0, places=6)

    def test_future_assignment_evidence_needs_no_usd_eur_rate(self):
        # The future-option evidence chain compares trade-currency amounts;
        # a USD-base prior-year SELL in an EUR tax year must not abort it.
        sell = {'tradePrice': '1', 'quantity': '-1', 'multiplier': '100',
                'ibCommission': '-2', 'fxRateToBase': '1',
                'tradeDate': '2023-12-12', HISTORY_BASE_FIELD: 'USD'}
        match = {'sell': sell, 'sell_quantity': 1, 'assignment_quantity': 1}
        premium_raw, commission_raw, _, premium_eur, _, qty = (
            ct._consume_assignment_fifo_matches([match], 100, raw_only=True))
        self.assertAlmostEqual(premium_raw + commission_raw, 98.0)
        self.assertEqual((premium_eur, qty), (0.0, 1))
        with self.assertRaises(ct.FxCurrencyError):
            ct._consume_assignment_fifo_matches([match], 100)

    def test_same_base_history_is_not_marked(self):
        report, trades, fx_ids = _run(
            'EUR', '0.85178', 'EUR', '0.85',
            _rates(['2026-01-09'], 'USD', 'EUR', '0.85'))
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM_NET * 0.85178, places=6)
        self.assertTrue(all(not t.get(HISTORY_BASE_FIELD) for t in trades))
        self.assertIn('FX_HIST', fx_ids)

    def test_fx_history_starts_after_last_base_switch(self):
        # EUR 2024, USD 2025, EUR 2026: the 2024 balances do not connect to
        # 2026 and must not displace the tax year's opening balance.
        def funds(tx, day, currency):
            return f"""<StmtFunds><StatementOfFunds transactionID="{tx}"
                levelOfDetail="Currency" activityDescription="Starting Balance"
                date="{day}" currency="{currency}" amount="1000"
                balance="1000" fxRateToBase="0.9" /></StmtFunds>"""
        with tempfile.TemporaryDirectory() as tmp:
            files = [
                _xml(tmp, 'h2024.xml', 'EUR', '2024-01-01', '2024-12-31',
                     '<Trades></Trades>' + funds('FX24', '2024-01-01', 'USD')),
                _xml(tmp, 'h2025.xml', 'USD', '2025-01-01', '2025-12-31',
                     '<Trades></Trades>' + funds('FX25', '2025-01-01', 'EUR')),
                _xml(tmp, 'm2026.xml', 'EUR', '2026-01-01', '2026-12-18',
                     '<Trades></Trades>' + funds('FX26', '2026-01-01', 'USD')),
            ]
            out = os.path.join(tmp, 'out')
            os.mkdir(out)
            with contextlib.redirect_stdout(io.StringIO()):
                extract_fx_multi_xml(files, out)
            fx_ids = {r.get('transactionID') for r in
                      _read_csv(os.path.join(out, 'fx_transactions.csv'))}
        self.assertEqual(fx_ids, {'FX26'})

    def test_unsupported_history_base_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            history = _xml(tmp, 'h.xml', 'CHF', '2025-01-01', '2025-12-31',
                           '<Trades></Trades>')
            main = _xml(tmp, 'm.xml', 'EUR', '2026-01-01', '2026-12-18',
                        '<Trades></Trades>')
            out = os.path.join(tmp, 'out')
            os.mkdir(out)
            with contextlib.redirect_stdout(io.StringIO()), \
                    self.assertRaises(FlexExportError):
                extract_fx_multi_xml([history, main], out)

    def test_tageskurs_purchase_rate_of_eur_history_row(self):
        # CHF stock bought 2024-12-02 in an EUR-base year (CHF->EUR 1.10),
        # sold 2025-02-03 in a USD-base year (CHF->USD 2.00, USD->EUR 0.50).
        # The EUR value of 1,000 CHF moves 1,100 -> 1,000: correction -100.
        # Converting the EUR rate again (1.10 x 0.50) gave +450.
        common = dict(assetCategory='STK', currency='CHF', symbol='TEST',
                      subCategory='COMMON', isin='CH0000000001',
                      multiplier='1', conid='123', underlyingSymbol='TEST',
                      ibCommission='0', transactionType='ExchTrade')
        opening = dict(common, tradeID='open', transactionID='open',
                       dateTime='2024-12-02 10:00:00', tradeDate='2024-12-02',
                       reportDate='2024-12-02', buySell='BUY',
                       openCloseIndicator='O', quantity='10', cost='1000',
                       proceeds='-1000', tradePrice='100', fifoPnlRealized='0',
                       fxRateToBase='1.1', **{HISTORY_BASE_FIELD: 'EUR'})
        closing = dict(common, tradeID='close', transactionID='close',
                       dateTime='2025-02-03 10:00:00', tradeDate='2025-02-03',
                       reportDate='2025-02-03', buySell='SELL',
                       openCloseIndicator='C', quantity='-10', cost='-1000',
                       proceeds='1010', tradePrice='101', fifoPnlRealized='10',
                       fxRateToBase='2')
        lot = dict(common, openDateTime=opening['dateTime'],
                   dateTime=closing['dateTime'], tradeDate='',
                   reportDate=closing['reportDate'], transactionID='open',
                   buySell='SELL', quantity='10', cost='1000',
                   fifoPnlRealized='10', fxRateToBase='2')
        rates = [dict(reportDate=day, fromCurrency='USD', toCurrency='EUR',
                      rate='0.5') for day in ('2024-12-02', '2025-02-03')]
        with tempfile.TemporaryDirectory() as tmp:
            for name, rows in [
                    ('trades', [opening, closing]), ('closed_lots', [lot]),
                    ('account_info', [dict(currency='USD', tax_year='2025',
                                           fx_transactions_count='0')]),
                    ('conversion_rates', rates)]:
                _write_csv(str(Path(tmp) / (name + '.csv')), rows)
            with contextlib.redirect_stdout(io.StringIO()), patch(
                    'calculate_tax_report.fetch_ecb_rates', return_value={
                        date(2024, 12, 2): .5, date(2025, 2, 3): .5}):
                report = calculate_tax(tmp)
        self.assertAlmostEqual(report['fx_correction_total'], -100)
        detail = report['fx_correction_details'][0]
        self.assertAlmostEqual(detail['fx_open'], 1.1)

    def test_usd_eur_series_ignores_eur_base_history_rows(self):
        # EUR trade of an EUR-base year: fxRateToBase 1 is no EUR->USD rate.
        history_row = {'currency': 'EUR', 'fxRateToBase': '1',
                       'dateTime': '2025-12-12 10:00:00',
                       HISTORY_BASE_FIELD: 'EUR'}
        main_row = {'currency': 'EUR', 'fxRateToBase': '1.17',
                    'dateTime': '2026-01-09 10:00:00'}
        rates, _ = ct.get_exchange_rates([history_row, main_row], [])
        self.assertNotIn(date(2025, 12, 12), rates)
        self.assertAlmostEqual(rates[date(2026, 1, 9)], 1 / 1.17)

    def test_open_long_option_basis_of_eur_history_row(self):
        bought = {'assetCategory': 'OPT', 'conid': '777', 'currency': 'USD',
                  'transactionType': 'ExchTrade', 'buySell': 'BUY',
                  'openCloseIndicator': 'O', 'quantity': '1', 'cost': '500',
                  'tradeDate': '2025-12-12', 'fxRateToBase': '0.85',
                  HISTORY_BASE_FIELD: 'EUR'}
        bases = ct._open_long_option_bases(
            [bought], 'USD', {date(2025, 12, 12): 0.9}, {})
        self.assertEqual(len(bases), 1)
        self.assertAlmostEqual(bases[0]['cost_eur'], 500 * 0.85)


if __name__ == '__main__':
    unittest.main()
