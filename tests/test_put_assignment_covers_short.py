"""Put-Andienung deckt einen offenen Aktien-Short.

IBKR bucht den Rückkauf zu Strike minus Nettoprämie. Die Prämie zählt schon als
Stillhalterprämie und darf nicht noch einmal im Ergebnis der Eindeckung stecken
(BMF 14.05.2025 Rn. 33, 196). Alle Beträge sind erfunden.
"""
import os
import sys
import unittest
from functools import partial
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as ct
from tests.test_cross_year_call_short import (
    assignment as call_assignment, call_sale, prior as call_year)
from tests.test_prior_openings_from_lots import (
    PUT as LATER_PUT, STOCK, compute, final, lot, notice, statement, trade)

OPENED, SOLD, ASSIGNED = '2026-01-05', '2026-01-12', '2026-02-20'
PUT = dict(LATER_PUT, expiry=ASSIGNED, symbol='XYZ   260220P00050000')
FUND = dict(STOCK, isin='US46090E1038', subCategory='ETF')      # Aktienfonds
RATES = {'2026-01-02': 0.90, OPENED: 0.88, SOLD: 0.86, ASSIGNED: 0.80,
         '2026-03-02': 0.82, '2026-03-03': 0.82}
PREMIUM, STRIKE, SHORT = 499.0, 5000.0, 5500.0


def short_sale(stock=STOCK, day=OPENED, tx='V1'):
    return trade(stock, tx, day, 'SELL', -100, 55, 0, RATES[day], 'O', cost=-SHORT,
                 commission=0)


def put_sale(contracts=1):
    return trade(PUT, 'P1', SOLD, 'SELL', -contracts, 5, 0, RATES[SOLD], 'O',
                 cost=-PREMIUM * contracts, commission=-contracts)


def put_assigned(qty=100, indicator='C', contract=PUT, stock=STOCK, tx='K1',
                 price=50, premium=PREMIUM, closes=100, opener='V1',
                 opened=OPENED, opened_time='10:00:00'):
    """Options-BookTrade, Aktien-BUY und das Lot des gedeckten Shorts."""
    pnl = SHORT - price * 100 + premium
    return (trade(contract, 'A' + tx, ASSIGNED, 'BUY', qty // 100, 0, 0,
                  RATES[ASSIGNED], 'C', cost=premium, commission=0,
                  kind='BookTrade', time='16:20:00')
            + trade(stock, tx, ASSIGNED, 'BUY', qty, price, pnl if closes else 0,
                    RATES[ASSIGNED], indicator, cost=SHORT, commission=0,
                    kind='BookTrade', time='16:20:00')
            + (lot(stock, opener, tx, opened, ASSIGNED, 'BUY', -closes, -SHORT, pnl,
                   RATES[ASSIGNED], time='16:20:00',
                   openDateTime=f'{opened} {opened_time}') if closes else ''))


class PutAssignmentCoversShort(unittest.TestCase):
    CORRECT = SHORT * 0.88 - STRIKE * 0.80      # 840 statt 1.239,20

    def run_year(self, body, *history):
        return compute(statement(body, rates=RATES), *history)

    def test_premium_counts_once(self):
        report = self.run_year(short_sale() + put_sale() + put_assigned())
        values = final(report)
        self.assertAlmostEqual(values['zeile_20'], self.CORRECT, places=6)
        self.assertAlmostEqual(values['zeile_19'],
                               self.CORRECT + PREMIUM * 0.86, places=6)
        self.assertAlmostEqual(final(report, tageskurs=False)['zeile_20'],
                               (SHORT - STRIKE) * 0.80, places=6)
        row = next(r for r in report['trade_details']
                   if r['assetCategory'] == 'STK' and r['buySell'] == 'BUY')
        # Basis des Shorts ist sein Verkaufserlös, den ändert die Prämie nicht.
        self.assertAlmostEqual(row['cost'], SHORT, places=6)
        self.assertAlmostEqual(row['fifoPnlRealized'], 500, places=6)

    def test_assignment_closes_and_opens(self):
        # Zwei Puts: 100 Stück decken den Short, 100 kommen neu ins Depot und
        # werden im März zu 52 verkauft.
        body = (short_sale() + put_sale(2) + put_assigned(200, 'C;O')
                + trade(STOCK, 'V9', '2026-03-02', 'SELL', -100, 52, 699, 0.82, 'C',
                        cost=-(STRIKE - PREMIUM), commission=0)
                + lot(STOCK, 'K1', 'V9', ASSIGNED, '2026-03-02', 'SELL', 100,
                      STRIKE - PREMIUM, 699, 0.82,
                      openDateTime=f'{ASSIGNED} 16:20:00'))
        report = self.run_year(body)
        self.assertAlmostEqual(final(report)['zeile_20'], self.CORRECT
                               + 5200 * 0.82 - STRIKE * 0.80, places=6)
        self.assertEqual(report['audit']['stillhalter_corrections_dropped'], [])

    def test_two_strikes_in_the_same_minute(self):
        # Nur der Put zu 50 deckt den Short, der zu 53 eröffnet einen Bestand.
        other = dict(PUT, conid='778', strike='53', symbol='XYZ   260220P00053000')
        body = (short_sale()
                + trade(other, 'S2', SOLD, 'SELL', -1, 8, 0, 0.86, 'O', cost=-799)
                + put_assigned(contract=other, tx='K2', price=53, premium=799,
                               indicator='O', closes=0)
                + put_sale() + put_assigned())
        self.assertAlmostEqual(final(self.run_year(body))['zeile_20'],
                               self.CORRECT, places=6)
        # Ohne Verkauf des 50ers belegt der des 53ers seine Prämie nicht.
        report = self.run_year(body.replace(put_sale(), ''))
        self.assertAlmostEqual(final(report)['zeile_20'],
                               SHORT * 0.88 - (STRIKE - PREMIUM) * 0.80, places=6)

    def test_short_of_the_day_and_new_shares_in_one_assignment(self):
        # Zwei Puts decken einen Short vom selben Tag (49, unter dem Strike) und
        # liefern 100 Stück. Zusätzlich 100 Stück am Markt zu 48 gekauft.
        with patch.dict(globals(), SHORT=4900):
            body = (short_sale(day=ASSIGNED) + put_sale(2)
                    + put_assigned(200, 'C;O', opened=ASSIGNED)
                    + trade(STOCK, 'M1', ASSIGNED, 'BUY', 100, 48, 0, 0.80, 'O',
                            cost=4800, commission=0, time='11:00:00'))
            report = self.run_year(body)
            # Eine der beiden Prämien steckt in noch gehaltenen Aktien.
            self.assertAlmostEqual(report['audit']['put_nosell_premium_eur'],
                                   PREMIUM * 0.86, places=6)
            for tx, day, basis, opener, time in (
                    ('V8', '2026-03-02', STRIKE - PREMIUM, 'K1', '16:20:00'),
                    ('V9', '2026-03-03', 4800, 'M1', '11:00:00')):
                body += (trade(STOCK, tx, day, 'SELL', -100, 52, 5200 - basis, 0.82,
                               'C', cost=-basis, commission=0)
                         + lot(STOCK, opener, tx, ASSIGNED, day, 'SELL', 100, basis,
                               5200 - basis, 0.82, openDateTime=f'{ASSIGNED} {time}'))
            report = self.run_year(body)
            self.assertAlmostEqual(final(report)['topf_1'], (4900 - STRIKE) * 0.80
                                   + 2 * 5200 * 0.82 - (STRIKE + 4800) * 0.80,
                                   places=6)
            # Jede Zeile trägt ihre eigene Prämie, die Marktaktien keine.
            pnl = [round(r['fifoPnlRealized'], 6) for r in report['trade_details']
                   if r['assetCategory'] == 'STK' and r['source'] == 'trades']
            self.assertEqual(sorted(pnl), [-100, 200, 400])

    def test_short_of_the_assignment_day_is_corrected_once(self):
        # Am Andienungstag über und unter dem Strike eröffnet; darunter griff
        # schon die Zuordnung nach dem Eröffnungstag.
        for basis in (5500, 4900):
            with self.subTest(basis=basis), patch.dict(globals(), SHORT=basis):
                report = self.run_year(short_sale(day=ASSIGNED) + put_sale()
                                       + put_assigned(opened=ASSIGNED))
                self.assertAlmostEqual(final(report)['topf_1'],
                                       (basis - STRIKE) * 0.80, places=6)
                self.assertEqual(
                    report['audit']['stillhalter_corrections_dropped'], [])

    def test_fund_is_corrected_in_kap_inv(self):
        report = self.run_year(short_sale(FUND) + put_sale()
                               + put_assigned(stock=FUND))
        self.assertAlmostEqual(final(report)['etf_net_taxable'],
                               self.CORRECT * 0.7, places=6)
        self.assertAlmostEqual(final(report)['zeile_19'], PREMIUM * 0.86, places=6)

    def test_short_from_a_call_assigned_in_the_prior_year(self):
        # Beide Prämien verlassen dieselbe Eindeckung: Call-Strike 50 gegen
        # Put-Strike 50, es bleibt nur die Kursdifferenz.
        pnl = STRIKE + PREMIUM - STRIKE + PREMIUM
        cover = (trade(PUT, 'A9', ASSIGNED, 'BUY', 1, 0, 0, 0.80, 'C', cost=PREMIUM,
                       commission=0, kind='BookTrade', time='16:20:00')
                 + trade(STOCK, 'K9', ASSIGNED, 'BUY', 100, 50, pnl, 0.80, 'C',
                         cost=STRIKE + PREMIUM, commission=0, kind='BookTrade',
                         time='16:20:00')
                 + lot(STOCK, 'K1', 'K9', '2025-10-17', ASSIGNED, 'BUY', -100,
                       -(STRIKE + PREMIUM), pnl, 0.80, time='16:20:00',
                       openDateTime='2025-10-17 16:20:00'))
        report = self.run_year(put_sale() + cover,
                               call_year(call_sale() + call_assignment()))
        self.assertAlmostEqual(final(report)['zeile_20'],
                               STRIKE * (0.86 - 0.80), places=6)
        self.assertAlmostEqual(final(report)['topf_2'], PREMIUM * 0.86, places=6)

    CALL = dict(PUT, conid='779', putCall='C', symbol='XYZ   260220C00050000')

    def call_short(self, day, tx, contract):
        """Call zu 50 für netto 499 verkauft und ohne Bestand angedient."""
        return (trade(contract, 'S' + tx, SOLD, 'SELL', -1, 5, 0, 0.86, 'O',
                      cost=-PREMIUM)
                + trade(contract, 'A' + tx, day, 'BUY', 1, 0, 0, RATES[day], 'C',
                        cost=PREMIUM, commission=0, kind='BookTrade',
                        time='16:20:00')
                + trade(STOCK, tx, day, 'SELL', -100, 50, 0, RATES[day], 'O',
                        cost=-STRIKE, commission=0, kind='BookTrade',
                        time='16:20:00'))

    def test_call_and_put_assigned_in_the_same_minute(self):
        # Short-Call 50 und Short-Put 48: Der Put deckt den eben entstandenen
        # Short. Beide Prämien verlassen die Eindeckung, es bleiben 50 - 48.
        put = dict(PUT, strike='48', symbol='XYZ   260220P00048000')
        sale = trade(put, 'P1', SOLD, 'SELL', -1, 3, 0, 0.86, 'O', cost=-299)
        with patch.dict(globals(), SHORT=STRIKE + PREMIUM):
            call = self.call_short(ASSIGNED, 'K8', self.CALL)
            cover = put_assigned(contract=put, price=48, premium=299, opener='K8',
                                 opened=ASSIGNED, opened_time='16:20:00')
            for body in (sale + call + cover, sale + cover + call):
                report = self.run_year(body)
                self.assertAlmostEqual(final(report)['topf_1'], 200 * 0.80, places=6)
                self.assertEqual(report['audit']['stillhalter_open_short'], [])

    def test_other_cover_between_call_and_put(self):
        # Short aus Call-Andienung im Januar; danach wird ein älterer
        # Markt-Short mit Verlust gedeckt, im Februar deckt der Put den Rest.
        early = dict(self.CALL, conid='780', expiry=SOLD,
                     symbol='XYZ   260112C00050000')
        market = (trade(STOCK, 'M1', OPENED, 'SELL', -100, 46, 0, 0.88, 'O',
                        cost=-4600, commission=0)
                  + trade(STOCK, 'M2', '2026-02-02', 'BUY', 100, 49, -300, 0.84, 'C',
                          cost=4600, commission=0)
                  + lot(STOCK, 'M1', 'M2', OPENED, '2026-02-02', 'BUY', -100, -4600,
                        -300, 0.84))
        with patch.dict(globals(), SHORT=STRIKE + PREMIUM), patch.dict(
                RATES, {'2026-02-02': 0.84}):
            body = (self.call_short(SOLD, 'K8', early) + market + put_sale()
                    + put_assigned(opener='K8', opened=SOLD, opened_time='16:20:00'))
            values = final(self.run_year(body), tageskurs=False)
        self.assertAlmostEqual(values['zeile_20'], 0, places=6)
        self.assertAlmostEqual(values['zeile_23'], 300 * 0.84, places=6)

    def test_other_trades_of_the_share_keep_their_result(self):
        # Am selben Tag ein zweiter Short am Markt gedeckt, und derselbe Strike
        # wurde im Januar schon einmal angedient.
        first = dict(PUT, conid='781', expiry=SOLD, symbol='XYZ   260112P00050000')
        body = (trade(first, 'P0', OPENED, 'SELL', -1, 2, 0, 0.88, 'O', cost=-199)
                + trade(first, 'A0', SOLD, 'BUY', 1, 0, 0, 0.86, 'C', cost=199,
                        commission=0, kind='BookTrade', time='16:20:00')
                + trade(STOCK, 'K0', SOLD, 'BUY', 100, 50, 0, 0.86, 'O',
                        cost=STRIKE - 199, commission=0, kind='BookTrade',
                        time='16:20:00')
                + trade(STOCK, 'M2', ASSIGNED, 'BUY', 100, 52, 300, 0.80, 'C',
                        cost=5500, commission=0, time='09:40:00')
                + lot(STOCK, 'V2', 'M2', OPENED, ASSIGNED, 'BUY', -100, -5500, 300,
                      0.80, time='09:40:00')
                + short_sale() + put_sale() + put_assigned())
        report = self.run_year(body)
        pnl = [round(r['fifoPnlRealized'], 6) for r in report['trade_details']
               if r['assetCategory'] == 'STK' and r['source'] == 'trades']
        self.assertEqual(sorted(pnl), [300, 500])

    def test_missing_option_sale_keeps_the_premium(self):
        # Ohne Verkauf fehlt die Prämie in Topf 2; sie auch aus der Eindeckung
        # zu nehmen, ließe sie ganz verschwinden.
        report = self.run_year(short_sale() + put_assigned())
        self.assertAlmostEqual(final(report)['zeile_20'],
                               SHORT * 0.88 - (STRIKE - PREMIUM) * 0.80, places=6)
        self.assertIsNotNone(notice(report, 'stillhalter_unmatched'))

    def test_only_shares_with_a_proven_sale(self):
        fill = dict(STOCK, transactionID='K1', transactionType='BookTrade',
                    buySell='BUY', quantity='200', tradePrice='50', ibCommission='0',
                    dateTime=f'{ASSIGNED} 16:20:00')
        lots = [dict(STOCK, closingTransactionID='K1', quantity='-200', cost='-11000',
                     fifoPnlRealized='1998', openDateTime=f'{OPENED} 10:00:00')]
        detail = dict(PUT, quantity=1, multiplier=100, assignment_date=ASSIGNED,
                      assignment_datetime=f'{ASSIGNED} 16:20:00')
        covers, review = ct._put_cover_premiums([detail], [fill], lots)
        cover, = covers[id(detail)]
        self.assertEqual((cover['shares'], review), (100, []))
        self.assertAlmostEqual(cover['premium_per_share_raw'], 4.99)
        # Drei Details derselben Andienung teilen sich die 200 Stück des Lots.
        details = [detail, dict(detail), dict(detail)]
        covers, _ = ct._put_cover_premiums(details, [fill], lots)
        self.assertEqual([sum(c['shares'] for c in covers[id(d)]) for d in details],
                         [100, 100, 0])
        # Die Gebühr der Andienung gehört zum Rückkauf, nicht zur Prämie.
        covers, _ = ct._put_cover_premiums(
            [detail], [dict(fill, ibCommission='-2')], [dict(lots[0], fifoPnlRealized='1996')])
        self.assertAlmostEqual(covers[id(detail)][0]['premium_per_share_raw'], 4.99)
        # Gleicher Strike und gleiche Minute, aber Put auf eine andere Aktie.
        self.assertEqual(ct._put_cover_premiums(
            [dict(detail, underlyingConid='99')], [fill], lots), ({}, []))
        # Der Rückkauf im Lot trägt keine Prämie: Prüffall.
        lots[0]['fifoPnlRealized'] = '1000'
        covers, review = ct._put_cover_premiums([detail], [fill], lots)
        self.assertEqual((dict(covers), len(review)), ({}, 1))
        self.assertIn('Put-Andienung', ct.get_stillhalter_review_reason_label(
            review[0]['reason']))

    def test_anlage_so_is_reported_not_corrected(self):
        with patch.object(ct, 'calculate_tax', partial(
                ct.calculate_tax, anlage_so_overrides={FUND['isin']})):
            report = self.run_year(short_sale(FUND) + put_sale()
                                   + put_assigned(stock=FUND))
        dropped, = report['audit']['stillhalter_corrections_dropped']
        self.assertAlmostEqual(dropped['leftover_raw'], PREMIUM, places=6)


if __name__ == '__main__':
    unittest.main()
