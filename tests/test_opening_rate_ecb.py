"""Eröffnungskurs von USD-Lots, deren Eröffnungstag in keinem Export steht.

Fehlt das XML des Eröffnungsjahres, nahm die Tageskurs-Methode den ersten Kurs
des Steuerjahres. Für USD gilt jetzt der eingebettete EZB-Referenzkurs des
Eröffnungstags; andere Währungen und Jahre ohne EZB-Kurse bleiben beim
Ersatzkurs samt Prüffall. Alle Beträge sind erfunden.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as ct
from tests.test_merge_completeness import load_merge_report_data
from tests.test_prior_openings_from_lots import (
    CLOSED, PUT, STOCK, compute, final, lot, notice, statement, trade)

FIRST, CLOSE = 0.90, 0.80           # erster Exportkurs, Kurs des Verkaufstags
ECB_2025_10_20 = 1 / 1.1655         # EZB: 1,1655 USD je EUR
ECB_2025_12_24 = 1 / 1.1787
ECB_2024_12_31 = 1 / 1.0389
HKD = dict(STOCK, conid='88', symbol='700', isin='KYG875721634', currency='HKD')
ERSATZ, EZB = 'tageskurs_kaufkurs_ersatz', 'tageskurs_kaufkurs_ezb'
ANDIENUNG = 'prior_assignment_suspected'


def sold_stock(opened, contract=STOCK, closed=CLOSED, fx=CLOSE, time='10:00:00'):
    """100 Stück: Kauf 5.000 vor dem Export, Verkauf 5.500."""
    return (trade(contract, 'K2', closed, 'SELL', -100, 55, 500, fx, 'C',
                  cost=-5000, commission=0)
            + lot(contract, 'K1', 'K2', opened, closed, 'SELL', 100, 5000, 500, fx,
                  openDateTime=f'{opened} {time}'))


class OpeningRateFromEcb(unittest.TestCase):
    def check(self, report, rate, day='', substitute=''):
        detail, = report['fx_correction_details']
        self.assertAlmostEqual(detail['fx_open'], rate, places=12)
        self.assertEqual((detail['fx_open_ecb_date'],
                          detail['fx_open_substitute_date']), (day, substitute))
        for notice_id, expected in ((EZB, day), (ERSATZ, substitute)):
            item = notice(report, notice_id)
            self.assertEqual(bool(item), bool(expected), notice_id)

    def test_stock_uses_ecb_rate_of_the_purchase_day(self):
        report = compute(statement(sold_stock('2025-10-20')))
        self.check(report, ECB_2025_10_20, '2025-10-20')
        values = final(report)
        # 5.500 × 0,80 − 5.000 / 1,1655 = 110,00 (mit dem Ersatzkurs −100).
        self.assertAlmostEqual(values['zeile_20'], 4400 - 5000 * ECB_2025_10_20)
        self.assertAlmostEqual(values['zeile_19'], values['zeile_20'])
        self.assertAlmostEqual(values['zeile_23'], 0)
        self.assertAlmostEqual(final(report, tageskurs=False)['zeile_20'], 400)

    def test_day_without_ecb_rate_takes_the_last_one_before(self):
        # Sonntag nach Weihnachten: letzter EZB-Kurs ist der vom 24.12., nicht
        # der fünf Tage spätere erste Exportkurs.
        report = compute(statement(sold_stock('2025-12-28')))
        self.check(report, ECB_2025_12_24, '2025-12-24')

    def test_gap_between_exports(self):
        # Älteres Jahr geladen, Kaufjahr nicht: Der letzte Kurs davor liegt
        # mehr als eine Woche zurück.
        rates = {'2024-03-01': 0.92, '2026-01-02': FIRST, CLOSED: CLOSE}
        report = compute(statement(sold_stock('2025-10-20'), rates=rates))
        self.check(report, ECB_2025_10_20, '2025-10-20')

    def test_exported_rate_wins(self):
        for day in ('2025-10-20', '2025-10-14'):   # Kauftag, sechs Tage davor
            rates = {day: 0.87, '2026-01-02': FIRST, CLOSED: CLOSE}
            with self.subTest(day=day):
                report = compute(statement(sold_stock('2025-10-20'), rates=rates))
                self.check(report, 0.87)

    def test_year_without_ecb_rates_keeps_the_substitute(self):
        report = compute(statement(sold_stock('2023-10-20')))
        self.check(report, FIRST, substitute='2026-01-02')
        self.assertAlmostEqual(final(report)['zeile_19'], 4400 - 5000 * FIRST)

    def test_day_after_the_end_of_the_table_keeps_the_substitute(self):
        # Die Tabelle endet am 31.12.2025. Ein Kauf am 7. Januar bekommt nicht
        # still den Kurs aus dem alten Jahr.
        rates = {'2026-01-12': 0.89, CLOSED: CLOSE}
        report = compute(statement(sold_stock('2026-01-07'), rates=rates))
        self.check(report, 0.89, substitute='2026-01-12')
        report = compute(statement(sold_stock('2025-12-31'), rates=rates))
        self.check(report, 1 / 1.175, '2025-12-31')

    def test_other_currency_keeps_the_substitute(self):
        report = compute(statement(
            sold_stock('2025-10-20', HKD, fx=0.10),
            rates={'2026-01-02': 0.11, CLOSED: 0.10}, quote=('HKD', 'EUR')))
        self.check(report, 0.11, substitute='2026-01-02')

    def test_usd_base_with_older_purchase_year(self):
        # Die USD/EUR-Reihe reicht nur bis ins Vorjahr zurück, der Kauf liegt
        # davor.
        report = compute(statement(sold_stock('2024-12-31', fx=1), base='USD'))
        self.check(report, ECB_2024_12_31, '2024-12-31')
        self.assertAlmostEqual(final(report)['zeile_19'],
                               4400 - 5000 * ECB_2024_12_31)

    def test_long_option(self):
        body = (trade(PUT, 'B2', CLOSED, 'SELL', -1, 6, 100, CLOSE, 'C',
                      cost=-500, commission=0)
                + lot(PUT, 'B1', 'B2', '2025-10-20', CLOSED, 'SELL', 1, 500, 100,
                      CLOSE))
        report = compute(statement(body))
        self.check(report, ECB_2025_10_20, '2025-10-20')
        self.assertAlmostEqual(final(report)['zeile_19'],
                               600 * CLOSE - 500 * ECB_2025_10_20)
        # Der Satz zu Put-Andienungen gilt nur für Aktien und Fonds.
        self.assertNotIn('Put-Andienung', notice(report, EZB)['body'])

    def test_notice(self):
        report = compute(statement(sold_stock('2025-10-20')))
        item = notice(report, EZB)
        self.assertEqual((item['class'], item['count']), ('transparenz', 1))
        self.assertEqual(item['data'][0]['ezb_kurs_vom'], '2025-10-20')
        for text in ('20.10.2025', 'EZB-Referenzkurs', 'Put-Andienung'):
            self.assertIn(text, item['body'])
        self.assertIsNone(notice(report, EZB, tageskurs_on=False))
        self.assertIsNone(notice(report, ANDIENUNG))

    def test_usd_base_notice_promises_no_ibkr_rate(self):
        # USD-Basis nimmt EZB-Kurse der Vorjahre auch mit geladenem XML.
        text = {}
        for base, fx in (('EUR', CLOSE), ('USD', 1)):
            report = compute(statement(sold_stock('2024-12-31', fx=fx), base=base))
            text[base] = notice(report, EZB)['body']
        self.assertIn('IBKRs Kurs verwendet der Rechner', text['EUR'])
        self.assertNotIn('IBKRs Kurs verwendet der Rechner', text['USD'])


class SuspectedPriorAssignment(unittest.TestCase):
    """Der richtige Kurs heilt die Prämie nicht, die IBKR bei einer Andienung
    in die Kostenbasis eingerechnet hat."""

    def suspected(self, *xmls):
        return notice(compute(*xmls), ANDIENUNG)

    def test_missing_opening_at_assignment_time(self):
        rate_known = {'2025-10-20': 0.87, '2026-01-02': FIRST, CLOSED: CLOSE}
        for name, xml in (
                ('EZB', statement(sold_stock('2025-10-20', time='16:20:00'))),
                ('Ersatzkurs', statement(sold_stock('2023-10-20', time='16:20:00'))),
                # Ein bekannter Kurs belegt die Eröffnung nicht: Er kann aus
                # dem Export eines anderen Kontos stammen.
                ('Kurs', statement(sold_stock('2025-10-20', time='16:20:00'),
                                   rates=rate_known)),
                ('USD-Basis', statement(sold_stock('2025-10-20', fx=1,
                                                   time='16:20:00'), base='USD'))):
            with self.subTest(name):
                item = self.suspected(xml)
                self.assertEqual((item['class'], item['count']), ('prueffall', 1))
                self.assertIn('(XYZ)', item['body'])
                self.assertIn('Puts rechnet der Rechner', item['body'])
                self.assertNotIn('Short', item['body'])
        self.assertIsNone(self.suspected(statement(sold_stock('2025-10-20'))))

    def test_loaded_opening_is_quiet(self):
        bought = trade(STOCK, 'K1', '2025-10-20', 'BUY', 100, 50, 0, 0.87, 'O',
                       cost=5000, commission=0, kind='BookTrade', time='16:20:00')
        main = statement(sold_stock('2025-10-20', time='16:20:00'))
        prior = statement(bought, year=2025, rates={'2025-10-20': 0.87})
        self.assertIsNone(self.suspected(main, prior))
        # Ohne Transaktionsnummer zählen Wertpapier und Zeitstempel.
        self.assertIsNone(self.suspected(main, prior.replace(
            'transactionID="K1"', 'transactionID=""')))

    def test_short_gets_no_wrong_promise(self):
        body = (trade(STOCK, 'K2', CLOSED, 'BUY', 100, 45, 500, CLOSE, 'C',
                      cost=5000, commission=0)
                + lot(STOCK, 'K1', 'K2', '2025-10-20', CLOSED, 'BUY', -100, -5000,
                      500, CLOSE, openDateTime='2025-10-20 16:20:00'))
        text = self.suspected(statement(body))['body']
        self.assertIn('1 davon sind Short-Positionen', text)
        self.assertNotIn('Puts rechnet der Rechner', text)

    def test_merge_keeps_both_accounts(self):
        reports = [compute(statement(sold_stock('2025-10-20', time='16:20:00')))
                   for _ in range(2)]
        merged = load_merge_report_data()(reports)
        self.assertEqual(notice(merged, ANDIENUNG)['count'], 2)

    def test_assignment_in_another_account_has_its_own_notice(self):
        row = dict(STOCK, transactionID='K1', openDateTime='2025-10-20 16:20:00',
                   reportDate=CLOSED, cost='5000', quantity='100')
        find = ct._suspected_prior_assignments
        self.assertEqual(len(find([row], [], [], 2026, 'U1')), 1)
        self.assertEqual(find([row], [], [{'transactionID': 'K1'}], 2026), [])
        self.assertEqual(find([row], [], [], 2025), [])
        self.assertEqual(find([dict(row, assetCategory='OPT')], [], [], 2026), [])


if __name__ == '__main__':
    unittest.main()
