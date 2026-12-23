"""Call ohne Aktienbestand angedient, Short erst im Folgejahr eingedeckt.

IBKR führt den Short mit Strike plus Nettoprämie. Die Prämie zählt im Jahr des
Optionsverkaufs als Stillhalterprämie und darf im Ergebnis der Eindeckung
nicht noch einmal stecken (BMF 14.05.2025 Rn. 26). Alle Beträge sind erfunden.
"""
import copy
import os
import sys
import unittest
from functools import partial
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as ct
from tests.test_prior_openings_from_lots import (
    CALL as LATER_CALL, STOCK, compute, final, lot, notice, statement, trade)

SOLD, ASSIGNED, COVERED = '2025-10-06', '2025-10-17', '2026-02-10'
CALL = dict(LATER_CALL, expiry=ASSIGNED, symbol='XYZ   251017C00050000')
FUND = dict(STOCK, isin='US46090E1038', subCategory='ETF')      # Aktienfonds
FX_SOLD, FX_ASSIGNED, FX_COVERED = 0.90, 0.86, 0.80
PREMIUM, STRIKE = 499.0, 5000.0         # 5,00 x 100 minus 1,00; 50 x 100
PRIOR_RATES = {SOLD: FX_SOLD, ASSIGNED: FX_ASSIGNED}
RATES = {'2026-01-02': 0.85, COVERED: FX_COVERED, '2026-02-11': 0.81}


def call_sale():
    return trade(CALL, 'S1', SOLD, 'SELL', -1, 5, 0, FX_SOLD, 'O', cost=-PREMIUM)


def assignment(stock=STOCK):
    return (trade(CALL, 'A1', ASSIGNED, 'BUY', 1, 0, 0, FX_ASSIGNED, 'C',
                  cost=PREMIUM, commission=0, kind='BookTrade', time='16:20:00')
            + trade(stock, 'K1', ASSIGNED, 'SELL', -100, 50, 0, FX_ASSIGNED, 'O',
                    cost=-STRIKE, commission=0, kind='BookTrade', time='16:20:00'))


def cover(price=48, qty=100, day=COVERED, tx='K2', stock=STOCK, fx=FX_COVERED,
          basis=(STRIKE + PREMIUM) / 100, time='16:20:00', opener='K1'):
    cost, paid = basis * qty, price * qty
    return (trade(stock, tx, day, 'BUY', qty, price, cost - paid, fx, 'C',
                  cost=cost, commission=0)
            + lot(stock, opener, tx, ASSIGNED, day, 'BUY', -qty, -cost,
                  cost - paid, fx, openDateTime=f'{ASSIGNED} {time}'))


def prior(body=None, **extra):
    return statement(call_sale() + assignment() if body is None else body,
                     year=2025, rates=PRIOR_RATES, **extra)


class CallShortCoveredInFollowingYear(unittest.TestCase):
    def test_premium_counts_once_over_both_years(self):
        main = statement(cover(), rates=RATES)
        report = compute(main, prior())
        values = final(report)
        # 5.000 x 0,86 - 4.800 x 0,80 = 460 (vorher 889,14 mit der Prämie).
        self.assertAlmostEqual(values['zeile_20'], 460, places=6)
        self.assertAlmostEqual(values['zeile_19'], 460, places=6)
        self.assertAlmostEqual(final(compute(prior()))['zeile_19'],
                               PREMIUM * FX_SOLD, places=6)
        # Ohne Tageskurs: (699 - 499) x 0,80.
        self.assertAlmostEqual(final(report, tageskurs=False)['zeile_20'], 160,
                               places=6)
        correction, = report['audit']['cross_year_put_corrections']
        self.assertEqual((correction['putCall'], correction['shares'],
                          correction['assignment_year']), ('C', 100, 2025))
        self.assertAlmostEqual(report['audit']['cross_year_put_total'],
                               PREMIUM * FX_COVERED, places=4)
        detail, = report['fx_correction_details']
        self.assertAlmostEqual(detail['cost'], -STRIKE, places=6)
        row = next(r for r in report['trade_details']
                   if r['assetCategory'] == 'STK' and r['buySell'] == 'BUY')
        self.assertAlmostEqual(row['cost'], STRIKE, places=6)

    def test_loss_goes_to_line_23(self):
        report = compute(statement(cover(price=60), rates=RATES), prior())
        # 5.000 x 0,86 - 6.000 x 0,80 = -500.
        self.assertAlmostEqual(final(report)['zeile_23'], 500, places=6)
        self.assertAlmostEqual(final(report)['zeile_20'], 0, places=6)

    def test_only_shares_covered_this_year(self):
        # 60 Stück noch 2025 eingedeckt, 40 im Steuerjahr in zwei Ausführungen.
        early = prior(call_sale() + assignment()
                      + cover(qty=60, day='2025-11-03', tx='K0', fx=0.87))
        main = statement(cover(qty=30) + cover(qty=10, day='2026-02-11', tx='K3',
                                               price=47, fx=0.81), rates=RATES)
        report = compute(main, early)
        expected = 40 * 50 * FX_ASSIGNED - 30 * 48 * 0.80 - 10 * 47 * 0.81
        self.assertAlmostEqual(final(report)['zeile_20'], expected, places=6)
        self.assertEqual(sorted(c['shares'] for c in
                                report['audit']['cross_year_put_corrections']),
                         [10, 30])

    def test_fund_is_corrected_in_kap_inv(self):
        report = compute(statement(cover(stock=FUND), rates=RATES),
                         prior(call_sale() + assignment(FUND)))
        self.assertAlmostEqual(final(report)['etf_net_taxable'], 460 * 0.7, places=6)
        self.assertAlmostEqual(final(report)['zeile_19'], 0, places=6)

    def test_usd_base(self):
        def usd(xml, rates):
            for fx in (FX_SOLD, FX_ASSIGNED, FX_COVERED):
                xml = xml.replace(f'fxRateToBase="{fx}"', 'fxRateToBase="1"')
            return xml
        report = compute(
            usd(statement(cover(), rates={d: 1 / r for d, r in RATES.items()},
                          base='USD', quote=('EUR', 'USD')), RATES),
            usd(prior(base='USD', quote=('EUR', 'USD')), PRIOR_RATES))
        assigned = ct.ecb_opening_rate('USD', ct.parse_date(ASSIGNED))[0]
        self.assertAlmostEqual(final(report)['zeile_20'],
                               STRIKE * assigned - 4800 * FX_COVERED, places=2)

    def test_missing_prior_year_is_a_review_case(self):
        report = compute(statement(cover(), rates=RATES))
        self.assertEqual(report['audit']['cross_year_put_corrections'], [])
        self.assertIn('rechnet die Prämie dann heraus',
                      notice(report, 'prior_assignment_suspected')['body'])

    def test_option_sale_need_not_be_loaded(self):
        # Verkauf noch ein Jahr früher: IBKRs Basis des Shorts belegt die
        # Prämie, das XML der Andienung genügt.
        report = compute(statement(cover(), rates=RATES), prior(assignment()))
        self.assertAlmostEqual(final(report)['zeile_20'], 460, places=6)
        self.assertIsNone(notice(report, 'stillhalter_prior_lot_unmatched'))

    def test_later_sale_of_the_same_series_is_irrelevant(self):
        # Dieselbe Serie im Steuerjahr teurer verkauft und zurückgekauft.
        later = (trade(LATER_CALL, 'S2', '2026-02-11', 'SELL', -1, 7, 0, 0.81, 'O',
                       cost=-699)
                 + trade(LATER_CALL, 'B2', '2026-02-11', 'BUY', 1, 6.98, 0, 0.81,
                         'C', cost=699, time='11:00:00'))
        early = prior().replace('251017C', '260320C').replace(
            f'expiry="{ASSIGNED}"', 'expiry="2026-03-20"')
        report = compute(statement(cover() + later, rates=RATES), early)
        self.assertAlmostEqual(final(report)['zeile_20'], 460, places=6)

    def test_short_from_an_exercised_put_stays_untouched(self):
        # Zur selben Minute und zum selben Preis: Long-Put mit 3,00 Prämie
        # ausgeübt. Dessen Short liegt unter dem Strike.
        exercised = trade(STOCK, 'P1', ASSIGNED, 'SELL', -100, 50, 0, FX_ASSIGNED,
                          'O', cost=-STRIKE, commission=0, kind='BookTrade',
                          time='16:20:00', notes='Ex')
        report = compute(statement(cover(basis=47, opener='P1', price=45),
                                   rates=RATES),
                         prior(call_sale() + assignment() + exercised))
        self.assert_untouched(report, 4700 * FX_ASSIGNED - 4500 * FX_COVERED)

    def assert_untouched(self, report, expected):
        self.assertEqual(report['audit']['cross_year_put_corrections'], [])
        self.assertEqual(report['audit']['stillhalter_corrections_dropped'], [])
        self.assertAlmostEqual(final(report)['zeile_20'], expected, places=6)

    def test_market_short_of_the_same_day_stays_untouched(self):
        # Am Andienungstag zusätzlich 100 Stück am Markt zu 55 leerverkauft.
        # Der Short aus der Andienung ist noch offen oder schon 2025 gedeckt.
        market = trade(STOCK, 'M1', ASSIGNED, 'SELL', -100, 55, 0, FX_ASSIGNED,
                       'O', cost=-5500, commission=0)
        main = statement(cover(basis=55, time='10:00:00', opener='M1'), rates=RATES)
        for name, closed in (('offen', ''), ('2025 gedeckt', cover(
                day='2025-11-03', tx='K0', fx=0.87))):
            with self.subTest(name):
                self.assert_untouched(
                    compute(main, prior(call_sale() + assignment() + market + closed)),
                    5500 * FX_ASSIGNED - 4800 * FX_COVERED)

    def second_call(self, opener='K45'):
        """Call mit Strike 45, Nettoprämie 799, in derselben Minute angedient."""
        call = dict(CALL, conid='745', strike='45', symbol='XYZ   251017C00045000')
        return (trade(call, 'S45', SOLD, 'SELL', -1, 8, 0, FX_SOLD, 'O', cost=-799)
                + trade(call, 'A45', ASSIGNED, 'BUY', 1, 0, 0, FX_ASSIGNED, 'C',
                        cost=799, commission=0, kind='BookTrade', time='16:20:00')
                + trade(STOCK, opener, ASSIGNED, 'SELL', -100, 45, 0, FX_ASSIGNED,
                        'O', cost=-4500, commission=0, kind='BookTrade',
                        time='16:20:00'))

    def test_two_strikes_assigned_in_the_same_minute(self):
        both = prior(self.second_call() + call_sale() + assignment())
        # Nur der Short zu 50 wird gedeckt: seine Prämie, nicht die andere.
        report = compute(statement(cover(), rates=RATES), both)
        self.assertAlmostEqual(final(report)['zeile_20'], 460, places=6)
        # Beide am selben Tag zu 51 gedeckt, Reihenfolge im XML vertauscht.
        report = compute(statement(
            cover(price=51) + cover(price=51, basis=52.99, opener='K45', tx='K4'),
            rates=RATES), both)
        self.assertAlmostEqual(final(report)['zeile_20'],
                               STRIKE * FX_ASSIGNED - 5100 * FX_COVERED, places=6)
        self.assertAlmostEqual(final(report)['zeile_23'],
                               5100 * FX_COVERED - 4500 * FX_ASSIGNED, places=6)

    def test_new_call_short_does_not_claim_the_old_cover(self):
        # Im Januar entsteht ein weiterer Short (Prämie 299), gedeckt wird im
        # Februar nur der alte.
        new, day = dict(CALL, conid='779', expiry='2026-01-16',
                        symbol='XYZ   260116C00050000'), '2026-01-16'
        rates = dict(RATES, **{'2026-01-05': 0.85, day: 0.84})
        january = (trade(new, 'S3', '2026-01-05', 'SELL', -1, 3, 0, 0.85, 'O', cost=-299)
                   + trade(new, 'A3', day, 'BUY', 1, 0, 0, 0.84, 'C', cost=299,
                           commission=0, kind='BookTrade', time='16:20:00')
                   + trade(STOCK, 'K3', day, 'SELL', -100, 50, 0, 0.84, 'O',
                           cost=-STRIKE, commission=0, kind='BookTrade',
                           time='16:20:00'))
        report = compute(statement(january + cover(), rates=rates), prior())
        self.assertAlmostEqual(final(report)['zeile_20'], 460, places=6)
        opened, = report['audit']['stillhalter_open_short']
        self.assertEqual((opened['shares'], opened['assignment_date']), (100, day))

    def test_cover_of_a_market_short_belongs_to_the_market_short(self):
        # 2025: Markt-Short zu 55, danach Short aus der Andienung. Gedeckt wird
        # 2025 nur der Markt-Short, der andere 2026. Die Prämie geht genau
        # einmal ab, und zwar 2026.
        market = (trade(STOCK, 'M1', SOLD, 'SELL', -100, 55, 0, FX_SOLD, 'O',
                        cost=-5500, commission=0)
                  + trade(STOCK, 'M2', '2025-11-03', 'BUY', 100, 52, 300, 0.87, 'C',
                          cost=5500, commission=0)
                  + lot(STOCK, 'M1', 'M2', SOLD, '2025-11-03', 'BUY', -100, -5500,
                        300, 0.87))
        early = statement(call_sale() + assignment() + market, year=2025,
                          rates=dict(PRIOR_RATES, **{'2025-11-03': 0.87}))
        first = compute(early)
        self.assertAlmostEqual(final(first)['topf_1'],
                               5500 * FX_SOLD - 5200 * 0.87, places=6)
        self.assertEqual(len(first['audit']['stillhalter_open_short']), 1)
        second = compute(statement(cover(), rates=RATES), early)
        self.assertAlmostEqual(final(second)['topf_1'], 460, places=6)

    def test_unproven_premium_is_a_review_case(self):
        # Lot stammt aus der Andienung, seine Basis liegt aber unter dem Strike
        # (zum Beispiel Split 2:1 ohne Kapitalmaßnahmen im Export).
        split = cover(price=24, qty=200, basis=(STRIKE + PREMIUM) / 200)
        report = compute(statement(split, rates=RATES), prior())
        self.assertEqual(report['audit']['cross_year_put_corrections'], [])
        item = notice(report, 'stillhalter_corrections_dropped')
        self.assertEqual((item['class'], item['count']), ('prueffall', 1))
        reason = item['data'][0]['reason']
        self.assertIn('Vorjahres', ct.get_stillhalter_review_reason_label(reason))

    def test_split_with_proven_ratio(self):
        lots = [dict(STOCK, transactionID='K1', quantity='-200', cost='-5499',
                     reportDate=COVERED, _split_factor=2.0)]
        premium, = ct._prior_call_short_premiums(self.rows(), lots, 2026)[0]
        self.assertAlmostEqual(premium['premium_raw'], PREMIUM)
        lots[0]['_split_factor'] = None
        self.assertEqual([len(part) for part in
                          ct._prior_call_short_premiums(self.rows(), lots, 2026)],
                         [0, 1])

    def rows(self):
        when = dict(dateTime=f'{ASSIGNED} 16:20:00', reportDate=ASSIGNED,
                    transactionType='BookTrade')
        return [dict(CALL, **when, buySell='BUY', quantity='1', fifoPnlRealized='0'),
                dict(STOCK, **when, buySell='SELL', quantity='-100', tradePrice='50',
                     ibCommission='0', transactionID='K1')]

    def test_export_without_transaction_ids(self):
        rows = self.rows()
        rows[1]['transactionID'] = ''
        lots = [dict(STOCK, quantity='-100', cost='-5499', reportDate=COVERED,
                     openDateTime=f'{ASSIGNED} 16:20:00')]
        before = copy.deepcopy((rows, lots))
        find = ct._prior_call_short_premiums
        premium, = find(rows, lots, 2026)[0]
        self.assertAlmostEqual(premium['premium_raw'], PREMIUM)
        self.assertEqual((rows, lots), before)
        # Zwei Andienungen zur selben Minute sind so nicht zu trennen.
        self.assertEqual([len(part) for part in
                          find(rows + [dict(rows[1], tradePrice='45')], lots, 2026)],
                         [0, 1])
        # Gleicher Strike und gleiche Minute, aber Call auf eine andere Aktie.
        other = [dict(rows[0], underlyingConid='99'), rows[1]]
        self.assertEqual(find(other, lots, 2026), ([], []))
        # Andienung im Steuerjahr selbst: eigener Weg, hier nichts.
        self.assertEqual(find(rows, lots, 2025), ([], []))

    def test_anlage_so_is_reported_not_corrected(self):
        with patch.object(ct, 'calculate_tax', partial(
                ct.calculate_tax, anlage_so_overrides={FUND['isin']})):
            report = compute(statement(cover(stock=FUND), rates=RATES),
                             prior(call_sale() + assignment(FUND)))
        self.assertEqual(report['audit']['cross_year_put_corrections'], [])
        self.assertEqual(len(report['audit']['stillhalter_corrections_dropped']), 1)


if __name__ == '__main__':
    unittest.main()
