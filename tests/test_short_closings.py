"""Zeile 22: Rückkauf und Barausgleich getrennt von der Prämie (Issue #114).

Handrechnung (erfunden): Put für 5,00 x 100 - 1,00 Provision = 499 USD
verkauft, für 3,00 x 100 + 1,00 = 301 USD zurückgekauft. IBKR weist nur
198 USD Gewinn aus. Kurs am Verkaufstag 0,90, am Rückkauftag 0,80:
Prämie 449,10 EUR bei den Gewinnen, 240,80 EUR in Zeile 22, Zeile 19
208,30 EUR wie bisher.
"""
import io
import itertools
import os
import sys
import unittest

from openpyxl import load_workbook

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as ct
import ui_model
from tests.test_app_ui import all_markdown, assert_no_exception, make_dataset, run_app
from tests.test_prior_openings_from_lots import (
    BUYBACK, CALL, PREMIUM, PUT, STOCK, compute, final, lot, notice, statement, trade)

RATE_OPEN, RATE_CLOSE = 0.90, 0.80
CASH = 800.0  # Barausgleich 8,00 x 100, ohne Gebühr


def year_of(body, year, base='EUR', quote=('USD', 'EUR'),
            rates=(RATE_OPEN, RATE_CLOSE)):
    """Export des Jahres; ``body`` nennt Tage als 01-02 (Kauf), 02-10 (Schluss)."""
    return statement(body, year=year, base=base, quote=quote, rates={
        f'{year}-01-02': rates[0], f'{year}-02-10': rates[1]})


def sold(year, tx='S1', contract=PUT, **extra):
    return trade(contract, tx, f'{year}-01-02', 'SELL', -1, 5, 0,
                 RATE_OPEN, 'O', cost=-PREMIUM, **extra)


def bought_back(year, tx='B1', openers=('S1',), opened=None, contract=PUT,
                lots=True, **extra):
    n, day = len(openers), f'{year}-02-10'
    pnl = PREMIUM - BUYBACK
    return trade(contract, tx, day, 'BUY', n, 3, n * pnl, RATE_CLOSE, 'C',
                 cost=n * PREMIUM, commission=-n, **extra) + ''.join(
        lot(contract, opener, tx, (opened or {}).get(opener, f'{year}-01-02'), day,
            'BUY', -1, -PREMIUM, pnl, RATE_CLOSE) for opener in openers if lots)


def settled(year, payment=CASH, tx='B1', opened=None):
    """Barausgleich: Ausbuchung ohne Preis und Erlös, Code A, Ergebnis ≠ 0."""
    day, pnl = f'{year}-02-10', PREMIUM - payment
    return trade(PUT, tx, day, 'BUY', 1, 0, pnl, RATE_CLOSE, 'C', cost=PREMIUM,
                 commission=0, kind='BookTrade', time='16:20:00', notes='A',
                 proceeds=0) + lot(
        PUT, 'S1', tx, opened or f'{year}-01-02', day, 'BUY', -1, -PREMIUM, pnl,
        RATE_CLOSE, time='16:20:00')


def before(report):
    """Derselbe Report mit der Verrechnung je Ausführung (Stand vorher)."""
    return {**report, 'audit': {**report['audit'], 'short_closings': []}}


class ShortClosings(unittest.TestCase):
    def assert_lines(self, report, loss, gain=None, **toggles):
        """Zeile 22 und Gewinne; alle anderen Werte bleiben wie ohne Trennung."""
        values = final(report, **toggles)
        self.assertAlmostEqual(values['zeile_22'], loss, places=6)
        if gain is not None:
            self.assertAlmostEqual(values['options_gain'], gain, places=6)
        for combination in itertools.product((True, False), repeat=3):
            chosen = dict(zip(('zufluss', 'invstg', 'tageskurs'), combination))
            new, old = final(report, **chosen), final(before(report), **chosen)
            for field in ('zeile_19', 'zeile_20', 'zeile_23', 'topf_2'):
                self.assertEqual(new[field], old[field], msg=field)
            self.assertGreaterEqual(new['zeile_22'], old['zeile_22'] - 1e-9)

    def test_buyback_counts_in_full(self):
        report = compute(year_of(sold(2026) + bought_back(2026), 2026))
        self.assert_lines(report, BUYBACK * RATE_CLOSE, PREMIUM * RATE_OPEN)
        # Ohne Tageskurs-Methode rechnet IBKR beides zum Schlusskurs.
        self.assert_lines(report, BUYBACK * RATE_CLOSE, PREMIUM * RATE_CLOSE,
                          tageskurs=False)
        self.assertAlmostEqual(final(before(report))['zeile_22'], 0)
        closing, = report['audit']['short_closings']
        self.assertEqual(closing['kind'], 'rueckkauf')
        self.assertAlmostEqual(closing['payment_eur'], BUYBACK * RATE_CLOSE)
        self.assertAlmostEqual(report['zeile_22_other_losses_eur'],
                               BUYBACK * RATE_CLOSE)

    def test_same_year_buyback_is_separate_since_2024(self):
        for year, loss in ((2022, 0), (2023, 0), (2024, BUYBACK * RATE_CLOSE),
                           (2025, BUYBACK * RATE_CLOSE)):
            self.assert_lines(compute(year_of(sold(year) + bought_back(year), year)),
                              loss)

    def test_losing_buyback_before_2024_stays_net(self):
        day = '2023-02-10'
        body = sold(2023) + trade(
            PUT, 'B1', day, 'BUY', 1, 7, PREMIUM - 701, RATE_CLOSE, 'C',
            cost=PREMIUM) + lot(PUT, 'S1', 'B1', '2023-01-02', day, 'BUY', -1,
                                -PREMIUM, PREMIUM - 701, RATE_CLOSE)
        self.assert_lines(compute(year_of(body, 2023)),
                          701 * RATE_CLOSE - PREMIUM * RATE_OPEN)

    def test_prior_year_premium_counts_in_full_in_every_year(self):
        """Die Prämie gehört ins Verkaufsjahr, hier bleibt die Zahlung."""
        for year in (2022, 2023, 2024, 2026):
            opened = f'{year - 1}-12-01'
            history = statement(
                trade(PUT, 'S1', opened, 'SELL', -1, 5, 0, RATE_OPEN, 'O',
                      cost=-PREMIUM), year=year - 1, rates={opened: RATE_OPEN})
            report = compute(
                year_of(bought_back(year, opened={'S1': opened}), year), history)
            self.assert_lines(report, BUYBACK * RATE_CLOSE)
            self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * RATE_CLOSE)
            self.assertAlmostEqual(
                final(report, zufluss=False)['zeile_22'], BUYBACK * RATE_CLOSE)

    def test_lines_fit_together_for_elster(self):
        """Aktiengewinne dürfen Saldo und ausgewiesene Verluste nicht übersteigen."""
        opened = '2025-12-01'
        history = statement(
            trade(PUT, 'S1', opened, 'SELL', -1, 5, 0, RATE_OPEN, 'O', cost=-PREMIUM),
            year=2025, rates={opened: RATE_OPEN})
        share = trade(STOCK, 'K2', '2026-02-10', 'SELL', -1, 200, 100, RATE_CLOSE,
                      'C', cost=-100, commission=0)
        report = compute(
            year_of(bought_back(2026, opened={'S1': opened}) + share, 2026), history)

        def fits(values):
            return values['zeile_20'] <= (values['zeile_19'] + values['zeile_22']
                                          + values['zeile_23'] + 0.01)
        self.assertTrue(fits(final(report)))
        self.assertFalse(fits(final(before(report))))

    def test_mixed_execution_before_2024_separates_only_the_prior_year(self):
        """Eine Ausführung schließt je einen Kontrakt aus Vorjahr und Steuerjahr."""
        opened = '2022-12-01'
        history = statement(
            trade(PUT, 'S0', opened, 'SELL', -1, 5, 0, RATE_OPEN, 'O', cost=-PREMIUM),
            year=2022, rates={opened: RATE_OPEN})
        body = sold(2023) + bought_back(2023, openers=('S0', 'S1'),
                                        opened={'S0': opened})
        report = compute(year_of(body, 2023), history)
        # Nur die halbe Zahlung: der andere Kontrakt bringt netto Gewinn.
        self.assert_lines(report, BUYBACK * RATE_CLOSE)
        body = body.replace('2023-', '2024-').replace('2022-', '2023-')
        report = compute(year_of(body, 2024), history.replace('2022', '2023'))
        self.assert_lines(report, 2 * BUYBACK * RATE_CLOSE)

    def test_cash_settlement_is_separate_since_2025(self):
        net = CASH * RATE_CLOSE - PREMIUM * RATE_OPEN
        for year, loss in ((2024, net), (2025, CASH * RATE_CLOSE),
                           (2026, CASH * RATE_CLOSE)):
            report = compute(year_of(sold(year) + settled(year), year))
            self.assert_lines(report, loss)
            closing, = report['audit']['short_closings']
            self.assertEqual(closing['kind'], 'barausgleich')
            item = notice(report, 'cash_settlement_old_form')
            self.assertEqual(item is not None, year == 2024)
        item = notice(compute(year_of(sold(2024) + settled(2024), 2024)),
                      'cash_settlement_old_form')
        self.assertIn('640,00 EUR', item['body'])
        self.assertIn('Zeile 24', item['body'])

    def test_cash_settlement_without_tageskurs(self):
        """Beides zum Schlusskurs; die Beträge mit und ohne Tageskurs sind
        bei einem Verlust verschieden."""
        report = compute(year_of(sold(2026) + settled(2026), 2026))
        self.assert_lines(report, CASH * RATE_CLOSE, PREMIUM * RATE_CLOSE,
                          tageskurs=False)

    def test_cash_settlement_booked_after_the_weekend(self):
        """Verfall am Freitag, Buchung am Montag: Es gilt der Kurs vom Freitag."""
        body = (sold(2026) + settled(2026)).replace(
            'dateTime="2026-02-10', 'dateTime="2026-02-06').replace(
            'tradeDate="2026-02-10"', 'tradeDate="2026-02-06"').replace(
            'reportDate="2026-02-10"', 'reportDate="2026-02-09"').replace(
            'fxRateToBase="0.8"', 'fxRateToBase="0.7"')
        report = compute(statement(body, year=2026, rates={
            '2026-01-02': RATE_OPEN, '2026-02-06': RATE_CLOSE, '2026-02-09': 0.7}))
        self.assert_lines(report, CASH * RATE_CLOSE, PREMIUM * RATE_OPEN)
        self.assert_lines(report, CASH * 0.7, tageskurs=False)

    def test_buyback_booked_in_the_next_year(self):
        """Handel am 31.12., Buchung im Januar: Es zählt das Buchungsjahr."""
        opened, day = '2025-12-01', '2025-12-31'
        history = statement(
            trade(PUT, 'S1', opened, 'SELL', -1, 5, 0, RATE_OPEN, 'O', cost=-PREMIUM),
            year=2025, rates={opened: RATE_OPEN, day: RATE_CLOSE})
        pnl = PREMIUM - BUYBACK
        body = trade(PUT, 'B1', day, 'BUY', 1, 3, pnl, RATE_CLOSE, 'C', cost=PREMIUM,
                     reportDate='2026-01-02') + lot(
            PUT, 'S1', 'B1', opened, day, 'BUY', -1, -PREMIUM, pnl, RATE_CLOSE,
            reportDate='2026-01-02')
        report = compute(statement(body, year=2026, rates={
            day: RATE_CLOSE, '2026-01-02': 0.7}), history)
        self.assert_lines(report, BUYBACK * RATE_CLOSE)

    def test_future_options(self):
        for category in ('FOP', 'FSFOP'):
            contract = dict(PUT, assetCategory=category)
            report = compute(year_of(sold(2026, contract=contract)
                                     + bought_back(2026, contract=contract), 2026))
            self.assert_lines(report, BUYBACK * RATE_CLOSE, PREMIUM * RATE_OPEN)

    def test_cash_settlement_with_remaining_profit(self):
        """Ergebnis positiv: früher ganz bei den Gewinnen."""
        report = compute(year_of(sold(2026) + settled(2026, payment=100), 2026))
        self.assert_lines(report, 100 * RATE_CLOSE, PREMIUM * RATE_OPEN)

    def test_expiry_assignment_and_long_options_are_no_payment(self):
        day = '2026-02-10'
        expiry = trade(PUT, 'B1', day, 'BUY', 1, 0, PREMIUM, RATE_CLOSE, 'C',
                       cost=PREMIUM, commission=0, kind='BookTrade', notes='Ep')
        assignment = trade(
            PUT, 'B1', day, 'BUY', 1, 0, 0, RATE_CLOSE, 'C', cost=PREMIUM,
            commission=0, kind='BookTrade', notes='A', time='16:20:00') + trade(
            STOCK, 'K1', day, 'BUY', 100, 50, 0, RATE_CLOSE, 'O', cost=5000,
            commission=0, kind='BookTrade', notes='A', time='16:20:00')
        long_option = trade(PUT, 'L1', '2026-01-02', 'BUY', 1, 5, 0, RATE_OPEN, 'O',
                            cost=501) + trade(
            PUT, 'L2', day, 'SELL', -1, 3, -202, RATE_CLOSE, 'C', cost=-501)
        for body in (sold(2026) + expiry, sold(2026) + assignment, long_option):
            report = compute(year_of(body, 2026))
            self.assertEqual(report['audit']['short_closings'], [])

    def test_break_even_buyback(self):
        """Ergebnis 0: keine Trade-Zeile, die Zahlung zählt trotzdem."""
        day = '2026-02-10'
        body = sold(2026) + trade(
            PUT, 'B1', day, 'BUY', 1, 4.98, 0, RATE_CLOSE, 'C', cost=PREMIUM) + lot(
            PUT, 'S1', 'B1', '2026-01-02', day, 'BUY', -1, -PREMIUM, 0, RATE_CLOSE)
        report = compute(year_of(body, 2026))
        self.assert_lines(report, PREMIUM * RATE_CLOSE, PREMIUM * RATE_OPEN)

    def test_close_and_open_counts_only_the_closing_part(self):
        """Kauf über 3 Kontrakte schließt 1 Short und eröffnet 2 Long."""
        day, pnl = '2026-02-10', PREMIUM - BUYBACK
        body = sold(2026) + trade(
            PUT, 'B1', day, 'BUY', 3, 3, pnl, RATE_CLOSE, 'C;O', cost=PREMIUM,
            commission=-3) + lot(
            PUT, 'S1', 'B1', '2026-01-02', day, 'BUY', -1, -PREMIUM, pnl, RATE_CLOSE)
        self.assert_lines(compute(year_of(body, 2026)), BUYBACK * RATE_CLOSE)

    def test_without_lots_the_booked_rate_applies(self):
        body = sold(2026) + bought_back(2026, lots=False)
        self.assert_lines(compute(year_of(body, 2026)), BUYBACK * RATE_CLOSE)

    def test_usd_base(self):
        body = (sold(2026) + bought_back(2026)).replace(
            f'fxRateToBase="{RATE_OPEN}"', 'fxRateToBase="1"').replace(
            f'fxRateToBase="{RATE_CLOSE}"', 'fxRateToBase="1"')
        report = compute(year_of(body, 2026, base='USD', quote=('EUR', 'USD'),
                                 rates=(1 / RATE_OPEN, 1 / RATE_CLOSE)))
        self.assert_lines(report, 240.80, 449.10)
        self.assert_lines(report, 240.80, tageskurs=False)

    def test_euro_option_in_a_usd_account(self):
        """Eine Zahlung in Euro braucht keinen Umweg über den Dollarkurs."""
        contract = dict(PUT, currency='EUR')
        # Verfall am selben Tag, gebucht zum Kurs des nächsten Buchungstags.
        expired = dict(CALL, currency='EUR')
        later = sold(2026, tx='S9', contract=expired) + trade(
            expired, 'B9', '2026-02-10', 'BUY', 1, 0, PREMIUM, 1.26, 'C',
            cost=PREMIUM, commission=0, kind='BookTrade', notes='Ep')
        body = (sold(2026, contract=contract)
                + bought_back(2026, contract=contract) + later).replace(
            f'fxRateToBase="{RATE_OPEN}"', 'fxRateToBase="1.10"').replace(
            f'fxRateToBase="{RATE_CLOSE}"', 'fxRateToBase="1.25"')
        report = compute(year_of(body, 2026, base='USD', quote=('EUR', 'USD'),
                                 rates=(1.10, 1.26)))
        self.assert_lines(report, BUYBACK)

    def test_breakdown_and_accounts_add_up(self):
        report = compute(year_of(sold(2026) + bought_back(2026), 2026))
        merged = ct.merge_report_data([report, compute(year_of(
            (sold(2026) + bought_back(2026)).replace('"U1"', '"U2"'), 2026).replace(
                '"U1"', '"U2"'))])
        self.assert_lines(merged, 2 * BUYBACK * RATE_CLOSE)
        values = final(merged)
        breakdown = ct.build_topf2_breakdown(
            merged['topf2_by_category'], values['dividends'], values['interest'],
            tageskurs_gain_adjustment=merged['fx_corr_gain_adj']['Topf2'],
            tageskurs_loss_adjustment=merged['fx_corr_loss_adj']['Topf2'],
            zufluss_adjustment=values['zufluss_shift'],
            short_close_gross=values['short_close_gross'])
        self.assertAlmostEqual(breakdown['net'], values['topf_2'])
        self.assertAlmostEqual(-breakdown['total_loss'], values['zeile_22'])
        row = next(r for r in breakdown['rows'] if r['label'] == ct.SHORT_CLOSE_LABEL)
        self.assertEqual(row['net'], 0)

    def test_app_shows_the_same_values_everywhere(self):
        """Rückkauf mit Vorjahresprämie (Put) und mit laufender Prämie (Call):
        Aufschlüsselung, Excel und TXT enden bei Zeile 22 (2026: Zeile 18)."""
        opened = '2025-12-01'
        history = statement(
            trade(PUT, 'S1', opened, 'SELL', -1, 5, 0, RATE_OPEN, 'O', cost=-PREMIUM),
            year=2025, rates={opened: RATE_OPEN})
        main = year_of(bought_back(2026, opened={'S1': opened})
                       + sold(2026, tx='S9', contract=CALL)
                       + bought_back(2026, tx='B9', openers=('S9',), contract=CALL), 2026)
        for zufluss, gain in ((True, PREMIUM * RATE_OPEN), (False, 2 * PREMIUM * RATE_OPEN)):
            at = run_app(make_dataset([('2025.xml', history), ('2026.xml', main)]),
                         nav='kap')
            if not zufluss:
                dataset_id = at.session_state['dataset']['dataset_id']
                at.checkbox(key=f'_ui_tg_zufluss_{dataset_id[:12]}').uncheck().run()
            assert_no_exception(at, 'Anlage KAP')
            loss = ui_model.fmt_de(2 * BUYBACK * RATE_CLOSE)   # 481,60
            total = f'| **Saldo Topf 2** | **{ui_model.fmt_de(gain)} EUR** | **-{loss} EUR** |'
            page = all_markdown(at)
            self.assertIn(total, page)
            self.assertIn(f'| {ct.SHORT_CLOSE_LABEL} |', page)
            at.session_state['nav'] = 'export'
            at.run()
            assert_no_exception(at, 'Export')
            exports = at.session_state['export_cache']
            saldo = next(line for line in exports['txt'].split('\n')
                         if line.startswith('  Saldo Topf 2'))
            self.assertIn(f'-{loss}', saldo)
            self.assertIn(ui_model.fmt_de(gain), saldo)
            summary = {row[1]: row[2] for row in load_workbook(
                io.BytesIO(exports['xlsx']))['Zusammenfassung'].values}
            self.assertAlmostEqual(summary['Sonstige Verluste'], -481.60)
            self.assertAlmostEqual(summary['Sonstige Gewinne'], gain)
            self.assertAlmostEqual(summary['Zeile 18 - Verluste ohne Aktien'], 481.60)
            self.assertAlmostEqual(summary[ct.SHORT_CLOSE_LABEL], 481.60)


if __name__ == '__main__':
    unittest.main()
