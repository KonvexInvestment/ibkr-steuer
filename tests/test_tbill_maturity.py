"""T-Bill-Rückzahlung bei Fälligkeit: Tageskurs je Kauf-Tranche.

Ein bis zur Fälligkeit gehaltenes T-Bill hat keine schließende Trade-Zeile;
IBKR bucht die Rückzahlung als CorporateAction vom Typ TM (DETAIL plus je
Kauf-Tranche ein CLOSED_LOT). §20 Abs. 4 S. 1 EStG: Anschaffungskosten zum
Kurs des Kauftags, Rückzahlung zum Kurs des Fälligkeitstags.

Zahlen: Tranche A 6.000 USD nominal, gekauft 2025-01-02 für 5.880 USD
(USD/EUR 1,00); Tranche B 4.000 USD nominal, gekauft 2025-02-03 für
3.930 USD (0,95); Rückzahlung 2025-06-02 zu 0,90.
  IBKR (Gewinn in USD × Kurs am Fälligkeitstag): 190 × 0,90 = 171,00 EUR
  §20 Abs. 4: A 5.400 − 5.880 = −480,00; B 3.600 − 3.733,50 = −133,50
              zusammen −613,50 EUR (Verlust, Zeile 22)
"""
import contextlib
import io
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from calculate_tax_report import _tbill_maturity_lots, calculate_tax
from tests.test_tageskurs_gross_bucket import _write_csv
from ui_model import (build_final_values, collect_notices, default_toggles,
                      effective_toggles, toggle_availability)

ISIN = 'US912797RZ29'
CONID = '700000001'
# Der Jahresendkurs weicht ab: Auf USD-Basis darf die Rückzahlung nicht zum
# letzten Kurs der Reihe umgerechnet werden (alter pnl_summary-Fallback).
RATES = {'2025-01-02': 1.0, '2025-02-03': 0.95, '2025-06-02': 0.9,
         '2025-12-30': 0.8}
IBKR_EUR = 171.0
CORRECT_EUR = -613.5


def _bill(**fields):
    row = dict(assetCategory='BILL', subCategory='', symbol='912797RZ2',
               description='B 06/02/25', isin=ISIN, conid=CONID,
               currency='USD', underlyingSymbol='', multiplier='1',
               putCall='', strike='', expiry='')
    row.update(fields)
    return row


def _purchase(tx, when, nominal, cost, fx):
    return _bill(tradeID=tx, transactionID=tx, dateTime=when,
                 tradeDate=when[:10], reportDate=when[:10],
                 transactionType='ExchTrade', levelOfDetail='EXECUTION',
                 buySell='BUY', openCloseIndicator='O', quantity=str(nominal),
                 cost=str(cost), proceeds=str(-cost), tradePrice='98',
                 fifoPnlRealized='0', fxRateToBase=str(fx), ibCommission='0')


def _maturity(fx, action='900', detail_tx='tm-detail', report_date='2025-06-02',
              with_detail=True, tranches=None):
    tranches = tranches if tranches is not None else [
        ('buy-a', '2025-01-02 10:00:00', 6000, 5880, 120),
        ('buy-b', '2025-02-03 10:00:00', 4000, 3930, 70),
    ]
    common = dict(type='TM', actionID=action, reportDate=report_date,
                  fxRateToBase=str(fx))
    rows = []
    if with_detail:
        nominal = sum(t[2] for t in tranches)
        rows.append(_bill(**common, levelOfDetail='DETAIL',
                          transactionID=detail_tx,
                          dateTime='2025-06-01 20:25:00',
                          description='(US912797RZ29) TBILL MATURITY',
                          quantity=str(-nominal), proceeds=str(nominal),
                          amount=str(-nominal), costBasis='',
                          fifoPnlRealized=str(sum(t[4] for t in tranches))))
    for tx, when, nominal, cost, pnl in tranches:
        rows.append(_bill(**common, levelOfDetail='CLOSED_LOT',
                          transactionID=tx, dateTime=when, code='ST',
                          quantity=str(nominal), costBasis=str(cost),
                          fifoPnlRealized=str(pnl), proceeds=''))
    return rows


def calculate(base='EUR', with_summary=True, extra_actions=(), toggles=None,
              tranches=None, trades=None, rates=None):
    fx = 1.0 if base == 'USD' else None
    if trades is None:
        trades = [
            _purchase('buy-a', '2025-01-02 10:00:00', 6000, 5880,
                      fx or RATES['2025-01-02']),
            _purchase('buy-b', '2025-02-03 10:00:00', 4000, 3930,
                      fx or RATES['2025-02-03']),
        ]
    actions = (_maturity(fx or RATES['2025-06-02'], tranches=tranches)
               + list(extra_actions))
    rates = RATES if rates is None else rates
    rates = [dict(reportDate=day, fromCurrency='USD', toCurrency='EUR',
                  rate=str(rate)) for day, rate in rates.items()]
    summary = [dict(assetCategory='BILL', subCategory='', symbol='912797RZ2',
                    description='B 06/02/25', isin=ISIN,
                    realizedSTProfit=str(190 * (fx or RATES['2025-06-02'])),
                    realizedSTLoss='0', realizedLTProfit='0',
                    realizedLTLoss='0')]
    files = [('trades', trades), ('corporate_actions', actions),
             ('conversion_rates', rates),
             ('account_info', [dict(currency=base, tax_year='2025',
                                    fx_transactions_count='0')])]
    if with_summary:
        files.append(('pnl_summary', summary))
    ecb = {date.fromisoformat(day[:10]): float(row['rate'])
           for row in rates for day in [row['reportDate']]}
    with tempfile.TemporaryDirectory() as tmp:
        for name, rows in files:
            _write_csv(str(Path(tmp) / (name + '.csv')), rows)
        with contextlib.redirect_stdout(io.StringIO()), patch(
                'calculate_tax_report.fetch_ecb_rates', return_value=ecb):
            report = calculate_tax(tmp)
    chosen = effective_toggles(dict(default_toggles(), **(toggles or {})),
                               toggle_availability(report))
    report['_toggles'] = chosen
    return report, build_final_values(report, chosen)


def notice_ids(report):
    return {n['id'] for n in collect_notices(
        report, {'tageskurs_on': report['_toggles']['tageskurs']})}


class TbillMaturityLots(unittest.TestCase):
    def test_lots_carry_purchase_and_maturity_side(self):
        lots = _tbill_maturity_lots(_maturity(0.9), 2025)
        self.assertEqual(len(lots), 2)
        first = lots[0]
        self.assertEqual(first['openDateTime'], '2025-01-02 10:00:00')
        self.assertEqual(first['transactionID'], 'buy-a')
        self.assertEqual(first['tradeDate'], '2025-06-02')
        self.assertEqual(first['cost'], '5880')
        self.assertEqual(first['buySell'], 'SELL')
        self.assertEqual({lot['closingTransactionID'] for lot in lots},
                         {'tm-detail'})

    def test_other_years_and_levels_are_ignored(self):
        prior = _maturity(0.9, action='800', detail_tx='old',
                          report_date='2024-11-01')
        self.assertEqual(_tbill_maturity_lots(prior, 2025), [])
        bond = [dict(row, assetCategory='BOND') for row in _maturity(0.9)]
        self.assertEqual(_tbill_maturity_lots(bond, 2025), [])

    def test_missing_detail_groups_by_action(self):
        lots = _tbill_maturity_lots(_maturity(0.9, with_detail=False), 2025)
        self.assertEqual({lot['closingTransactionID'] for lot in lots},
                         {f'TM:900:{CONID}'})


class TbillMaturityTax(unittest.TestCase):
    def test_purchase_rate_turns_ibkr_gain_into_loss(self):
        report, final = calculate()
        self.assertAlmostEqual(report['fx_correction_by_topf']['Topf2'],
                               CORRECT_EUR - IBKR_EUR)
        self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)
        self.assertAlmostEqual(final['zeile_22'], -CORRECT_EUR)
        deltas = sorted(round(d['delta_eur'], 2)
                        for d in report['fx_correction_details'])
        self.assertEqual(deltas, [-588.0, -196.5])
        self.assertTrue(all(d.get('tbill_maturity')
                            for d in report['fx_correction_details']))
        self.assertNotIn('tageskurs_kaufkurs_ersatz', notice_ids(report))
        row = next(r for r in report['trade_details']
                   if r['source'] == 'tbill_maturity')
        # Fälligkeitstag, nicht der ET-Vorabend der DETAIL-Zeile.
        self.assertEqual(row['dateTime'], '2025-06-02')

    def test_tageskurs_off_keeps_ibkr_value(self):
        _, final = calculate(toggles={'tageskurs': False})
        self.assertAlmostEqual(final['zeile_19'], IBKR_EUR)
        self.assertAlmostEqual(final['zeile_22'], 0)

    def test_summary_is_not_counted_twice_and_not_needed(self):
        for with_summary in (True, False):
            with self.subTest(with_summary=with_summary):
                report, final = calculate(with_summary=with_summary)
                self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)
                sources = [row['source'] for row in report['trade_details']
                           if row['assetCategory'] == 'BILL']
                self.assertEqual(sources, ['tbill_maturity'])

    def test_prior_year_maturity_in_history_is_ignored(self):
        prior = _maturity(0.95, action='800', detail_tx='old',
                          report_date='2024-11-01',
                          tranches=[('buy-x', '2024-08-01 10:00:00',
                                     1000, 980, 20)])
        _, final = calculate(extra_actions=prior)
        self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)

    def test_purchase_before_export_is_review_case(self):
        # Kauf im Vorjahr, Vorjahres-XML fehlt: kein Fill, kein Kurs vom
        # Kauftag. Ersatz ist der früheste Kurs der Reihe (2025-01-02).
        tranches = [('buy-x', '2024-11-14 10:00:00', 10000, 9870, 130)]
        report, final = calculate(tranches=tranches, trades=[],
                                  with_summary=False)
        detail, = report['fx_correction_details']
        self.assertEqual(detail['fx_open_date'], '2024-11-14')
        self.assertEqual(detail['fx_open_substitute_date'], '2025-01-02')
        # 10.000 × 0,90 − 9.870 × 1,00 (Ersatzkurs)
        self.assertAlmostEqual(final['zeile_19'], 9000 - 9870)
        self.assertIn('tageskurs_kaufkurs_ersatz', notice_ids(report))
        off, _ = calculate(tranches=tranches, trades=[], with_summary=False,
                           toggles={'tageskurs': False})
        self.assertNotIn('tageskurs_kaufkurs_ersatz', notice_ids(off))

    def test_purchase_with_prior_year_rate_is_exact(self):
        tranches = [('buy-x', '2024-11-14 10:00:00', 10000, 9870, 130)]
        report, final = calculate(
            tranches=tranches, with_summary=False,
            trades=[_purchase('buy-x', '2024-11-14 10:00:00', 10000, 9870,
                              0.94)],
            rates=dict(RATES, **{'2024-11-14': 0.94}))
        detail, = report['fx_correction_details']
        self.assertEqual(detail['fx_open_substitute_date'], '')
        self.assertAlmostEqual(final['zeile_19'], 9000 - 9870 * 0.94)
        self.assertNotIn('tageskurs_kaufkurs_ersatz', notice_ids(report))

    def test_gap_in_rate_series_is_review_case(self):
        # Kaufjahr fehlt, ein älteres Jahr ist geladen: der letzte frühere
        # Kurs liegt Monate vor dem Kauf und ist ebenfalls nur geschätzt.
        tranches = [('buy-x', '2024-11-14 10:00:00', 10000, 9870, 130)]
        report, _ = calculate(tranches=tranches, trades=[],
                              with_summary=False,
                              rates=dict(RATES, **{'2024-03-01': 0.92}))
        detail, = report['fx_correction_details']
        self.assertEqual(detail['fx_open_substitute_date'], '2024-03-01')
        self.assertIn('tageskurs_kaufkurs_ersatz', notice_ids(report))

    def test_missing_maturity_conversion_rate_uses_tm_rate(self):
        rates = {day: rate for day, rate in RATES.items()
                 if day != '2025-06-02'}
        report, final = calculate(rates=rates)
        self.assertTrue(all(d['fx_close'] == 0.9
                            for d in report['fx_correction_details']))
        self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)

    def test_incomplete_tranche_sends_whole_maturity_to_summary(self):
        # Fehlt nur einer Tranche ein Rechenfeld, fällt die ganze Rückzahlung
        # zurück: eine halb übernommene verfälschte Zeile 22.
        for field in ('costBasis', 'fifoPnlRealized', 'fxRateToBase',
                      'dateTime'):
            with self.subTest(field=field):
                actions = _maturity(0.9)
                actions[-1] = dict(actions[-1], **{field: ''})
                self.assertEqual(_tbill_maturity_lots(actions, 2025), [])
        # Andere Rückzahlungen bleiben davon unberührt.
        actions = _maturity(0.9)
        actions[-1] = dict(actions[-1], costBasis='')
        other = _maturity(0.9, action='901', detail_tx='tm-2')
        other = [dict(row, conid='700000002') for row in other]
        lots = _tbill_maturity_lots(actions + other, 2025)
        self.assertEqual({lot['conid'] for lot in lots}, {'700000002'})

    def test_other_instruments_booktrade_does_not_replace_tm_rate(self):
        rates = {day: rate for day, rate in RATES.items()
                 if day != '2025-06-02'}
        trades = [
            _purchase('buy-a', '2025-01-02 10:00:00', 6000, 5880, 1.0),
            _purchase('buy-b', '2025-02-03 10:00:00', 4000, 3930, 0.95),
            dict(_purchase('other', '2025-06-02 12:00:00', 1, 1, 0.91),
                 conid='999', isin='US0000000999', symbol='OTHER',
                 transactionType='BookTrade'),
        ]
        report, final = calculate(rates=rates, trades=trades)
        self.assertTrue(all(d['fx_close'] == 0.9
                            for d in report['fx_correction_details']
                            if d.get('tbill_maturity')))
        self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)

    def test_usd_base_uses_daily_eur_rates(self):
        _, final = calculate(base='USD')
        self.assertAlmostEqual(final['zeile_19'], CORRECT_EUR)
        self.assertAlmostEqual(final['zeile_22'], -CORRECT_EUR)
        _, final_off = calculate(base='USD', toggles={'tageskurs': False})
        self.assertAlmostEqual(final_off['zeile_19'], IBKR_EUR)


if __name__ == '__main__':
    unittest.main()
