"""Andienung und Prämie: Welcher Verkauf wurde angedient?

Derselbe Put wird zweimal verkauft, erst zu 2,50, dann zu 5,00. Ein Kontrakt
wird angedient, der andere später zurückgekauft oder bleibt offen. Die Prämie
der Andienung ist die des Verkaufs, den IBKR im Closed Lot nennt, ohne Closed
Lot die des ältesten offenen Verkaufs (Issue #101). Alle Beträge sind erfunden.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from calculate_tax_report import (
    _collect_assignment_fifo_matches, _collect_option_series_events,
    _documented_openers, _run_zufluss_fifo)
from tests.test_prior_openings_from_lots import (
    PUT, STOCK, compute, final, lot, notice, statement, trade)

FIRST, SECOND, ASSIGNED, LATER = (
    '2026-03-03', '2026-03-04', '2026-03-10', '2026-03-12')
PREMIUM = {'S1': 250, 'S2': 500}
DAY = {'S1': FIRST, 'S2': SECOND}


def sold(tx, day=None):
    return trade(PUT, tx, day or DAY[tx], 'SELL', -1, PREMIUM[tx] / 100, 0, 1, 'O',
                 cost=-PREMIUM[tx], commission=0)


def assigned(opener, lots=True, day=ASSIGNED, opened=None):
    """Options-BookTrade, Aktienlieferung und das Lot des Verkaufs."""
    premium = PREMIUM[opener]
    body = trade(PUT, 'A1', day, 'BUY', 1, 0, 0, 1, 'C', cost=premium,
                 commission=0, kind='BookTrade', time='16:20:00')
    if lots:    # steht im Export direkt unter seiner Schließung
        body += lot(PUT, opener, 'A1', opened or DAY[opener], day, 'BUY', -1,
                    -premium, 0, 1, time='16:20:00')
    return body + trade(STOCK, 'K1', day, 'BUY', 100, 50, 0, 1, 'O', cost=5000,
                        commission=0, kind='BookTrade', time='16:20:00')


def bought_back(opener, lots=True, day=LATER, opened=None):
    pnl = PREMIUM[opener] - 100
    body = trade(PUT, 'B1', day, 'BUY', 1, 1, pnl, 1, 'C', cost=PREMIUM[opener],
                 commission=0)
    if lots:
        body += lot(PUT, opener, 'B1', opened or DAY[opener], day, 'BUY', -1,
                    -PREMIUM[opener], pnl, 1)
    return body


def year(body, number=2026, day='2026-01-02'):
    return statement(body, year=number, rates={day: 1})


class AssignmentOpeningSale(unittest.TestCase):
    def check(self, report, premium, line_19):
        details = report['audit']['stillhalter_details']
        self.assertEqual([d['premium_raw'] for d in details], [premium])
        self.assertAlmostEqual(final(report)['zeile_19'], line_19, places=6)

    def test_later_sale_bought_back_after_assignment(self):
        for lots in (True, False):
            with self.subTest(lots=lots):
                self.check(compute(year(
                    sold('S1') + sold('S2') + assigned('S1', lots)
                    + bought_back('S2', lots))), 250, 250 + 400)

    def test_later_sale_stays_open(self):
        for lots in (True, False):
            with self.subTest(lots=lots):
                report = compute(year(
                    sold('S1') + sold('S2') + assigned('S1', lots)))
                self.check(report, 250, 250 + 500)
                self.assertEqual([row['premium_eur'] for row in
                                  report['audit']['open_short_lots']], [500])

    def test_sale_named_by_the_lot_wins_over_the_order(self):
        # Nicht FIFO: IBKR bucht für die Andienung den jüngeren Verkauf aus.
        self.check(compute(year(sold('S1') + sold('S2') + assigned('S2')
                                + bought_back('S1'))), 500, 500 + 150)
        # Ebenso, wenn der Rückkauf vorher den jüngeren Verkauf schließt.
        self.check(compute(year(
            sold('S1') + sold('S2') + bought_back('S2', day='2026-03-06')
            + assigned('S1'))), 250, 250 + 400)

    def test_unloaded_sale_takes_no_other_premium(self):
        # Das Lot nennt einen Verkauf, der im Export fehlt.
        body = (sold('S1') + sold('S2')
                + assigned('S1').replace('transactionID="S1"', 'transactionID="X9"')
                + bought_back('S2'))
        report = compute(year(body))
        self.assertEqual(report['audit']['stillhalter_details'], [])
        self.assertEqual(len(report['audit']['stillhalter_unmatched']), 1)

    def test_assignment_in_the_prior_year(self):
        # Beide Verkäufe und die Andienung 2025, Rückkauf 2025, die Aktie wird
        # 2026 zu 55 verkauft: Gewinn 5.500 minus Strike 5.000.
        for lots in (True, False):
            with self.subTest(lots=lots):
                history = year(
                    sold('S1', '2025-10-13') + sold('S2', '2025-10-14')
                    + assigned('S1', lots, day='2025-10-20', opened='2025-10-13')
                    + bought_back('S2', lots, day='2025-10-22', opened='2025-10-14'),
                    2025, '2025-10-13')
                report = compute(year(
                    trade(STOCK, 'V1', LATER, 'SELL', -100, 55, 750, 1, 'C',
                          cost=-4750, commission=0)
                    + lot(STOCK, 'K1', 'V1', '2025-10-20', LATER, 'SELL', 100,
                          4750, 750, 1, openDateTime='2025-10-20 16:20:00')),
                    history)
                self.assertAlmostEqual(final(report)['zeile_20'], 500, places=6)

    def test_older_sale_stays_open(self):
        # Angedient wird laut Lot der jüngere Verkauf, der ältere bleibt offen.
        report = compute(year(sold('S1') + sold('S2') + assigned('S2')))
        self.check(report, 500, 500 + 250)
        self.assertEqual([row['premium_eur'] for row in
                          report['audit']['open_short_lots']], [250])


def option(tx, day, side, qty, price, pnl=0, lots=(), kind='ExchTrade'):
    """Options-Ausführung mit ihren Lots (Verkauf, Tag, Menge, Prämie, Ergebnis)."""
    body = trade(PUT, tx, day, side, qty, price, pnl, 1, 'O' if side == 'SELL' else 'C',
                 cost=(qty * price * 100 if side == 'SELL'
                       else sum(row[3] for row in lots)),
                 commission=0, kind=kind)
    return body + ''.join(
        lot(PUT, opener, tx, opened, day, 'BUY', -count, -premium, result, 1)
        for opener, opened, count, premium, result in lots)


def shares(tx, day, side, qty, price, pnl=0, lots=(), cost=0):
    body = trade(STOCK, tx, day, side, qty, price, pnl, 1,
                 'O' if side == 'BUY' else 'C', cost=cost, commission=0,
                 kind='BookTrade' if side == 'BUY' else 'ExchTrade')
    return body + ''.join(lot(STOCK, opener, tx, opened, day, side, count, basis,
                              result, 1) for opener, opened, count, basis, result in lots)


class ProofFromPriorYear(unittest.TestCase):
    def test_prior_closing_names_its_sales(self):
        # 2025: S1 (zwei Kontrakte) und S2; der Rückkauf schließt je einen.
        # 2026 wird der Rest von S1 zurückgekauft: Es zählt nur der Kaufpreis.
        history = year(
            option('S1', '2025-10-13', 'SELL', -2, 2.5)
            + option('S2', '2025-10-14', 'SELL', -1, 5)
            + option('B1', '2025-10-20', 'BUY', 2, 1, 550, [
                ('S1', '2025-10-13', 1, 250, 150), ('S2', '2025-10-14', 1, 500, 400)]),
            2025, '2025-10-13')
        report = compute(year(option('B2', LATER, 'BUY', 1, 1, 150, [
            ('S1', '2025-10-13', 1, 250, 150)])), history)
        self.assertAlmostEqual(final(report)['zeile_19'], -100, places=6)

    def test_partly_missing_sale_is_a_review_item(self):
        # Zwei Puts angedient, einer davon 2024 verkauft und nicht geladen.
        # Seine Prämie (400) bleibt im Aktienergebnis, der Bericht sagt es.
        history = year(
            option('S1', '2025-10-13', 'SELL', -1, 2.5)
            + option('S2', '2025-10-14', 'SELL', -1, 5)
            + option('A1', '2025-10-20', 'BUY', 2, 0, 0, [
                ('X9', '2024-10-14', 1, 400, 0), ('S1', '2025-10-13', 1, 250, 0)],
                'BookTrade')
            + shares('K1', '2025-10-20', 'BUY', 200, 50, cost=10000)
            + option('B1', '2025-10-22', 'BUY', 1, 1, 400, [
                ('S2', '2025-10-14', 1, 500, 400)]), 2025, '2025-10-13')
        report = compute(year(shares('V1', LATER, 'SELL', -200, 55, 1650, [
            ('K1', '2025-10-20', 200, 9350, 1650)], cost=-9350)), history)
        self.assertAlmostEqual(final(report)['zeile_20'], 1000 + 400, places=6)
        missing, = report['audit']['stillhalter_unmatched']
        self.assertEqual((missing['quantity'], missing['type']), (1, 'cross_year'))
        self.assertIsNotNone(notice(report, 'stillhalter_prior_lot_unmatched'))

    def test_prior_buyback_leaves_sales_of_a_later_assignment(self):
        # X (2024, zwei Kontrakte) ist nicht geladen; der Rückkauf 2025 darf
        # keinen der drei Verkäufe Y verbrauchen, die danach angedient werden.
        history = year(
            option('Y', '2025-10-13', 'SELL', -3, 2)
            + option('B1', '2025-10-15', 'BUY', 1, 1, 150, [
                ('X', '2024-10-14', 1, 250, 150)])
            + option('A1', '2025-10-20', 'BUY', 3, 0, 0, [
                ('Y', '2025-10-13', 3, 600, 0)], 'BookTrade')
            + shares('K1', '2025-10-20', 'BUY', 300, 50, cost=15000),
            2025, '2025-10-13')
        report = compute(year(
            option('B2', '2026-03-10', 'BUY', 1, 1, 150, [
                ('X', '2024-10-14', 1, 250, 150)])
            + shares('V1', LATER, 'SELL', -300, 52, 1200, [
                ('K1', '2025-10-20', 300, 14400, 1200)], cost=-14400)), history)
        self.assertAlmostEqual(final(report)['zeile_20'], 600, places=6)
        self.assertAlmostEqual(final(report)['zeile_19'], 600 - 100, places=6)


def row(tx, day, side, qty, cost, **extra):
    return {**PUT, **dict(
        transactionID=tx, buySell=side, quantity=str(qty), cost=str(cost),
        transactionType='ExchTrade', openCloseIndicator='O' if side == 'SELL' else 'C',
        fifoPnlRealized='0' if side == 'SELL' else '1', dateTime=f'{day} 10:00:00',
        tradeDate=day, reportDate=day), **extra}


def proof(closing, opening, qty, cost):
    return dict(assetCategory='OPT', buySell='BUY', closingTransactionID=closing,
                transactionID=opening, quantity=str(-qty), cost=str(-cost))


def consumed(trades, lots, transfers=()):
    """[(Verkauf, Schließung, Kontrakte des Verkaufs, Kontrakte der Schließung)]"""
    found = []
    _run_zufluss_fifo(
        _collect_option_series_events(trades, 2026, transfers), 2026,
        on_prior_close=lambda *args: None, on_current_open=lambda *args: None,
        on_consume=lambda sell, close, old, new, exact: found.append(
            (sell['transactionID'], close['transactionID'],
             round(old, 6), round(new, 6))),
        openers=_documented_openers(lots))
    return found


class QuantityPerSale(unittest.TestCase):
    ASSIGNED = dict(transactionType='BookTrade', fifoPnlRealized='0')

    def test_outgoing_transfer_leaves_documented_sales(self):
        assignment = row('A1', '2026-03-10', 'BUY', 2, 1000, **self.ASSIGNED)
        out = row('', '2026-03-06', 'BUY', 1, 300, transactionType='TransferOut',
                  _transfer_out={'to_account': 'U2'})
        trades = [row('Y1', FIRST, 'SELL', -1, -500),
                  row('Y2', SECOND, 'SELL', -1, -500), assignment]
        matches = _collect_assignment_fifo_matches(
            trades, 2026, [out], _documented_openers(
                [proof('A1', 'Y1', 1, 500), proof('A1', 'Y2', 1, 500)]))
        self.assertEqual([m['sell']['transactionID'] for m in matches[id(assignment)]],
                         ['Y1', 'Y2'])

    def test_documented_quantity_counts_once_over_split_rows(self):
        # Aus Closed Lots ergänzte Verkäufe: zwei Zeilen mit derselben Nummer.
        incoming = row('', '2026-01-05', 'SELL', -1, -500,
                       _transfer_in={'available_from': '2026-01-05 10:00:00'})
        trades = [row('X', '2026-01-02', 'SELL', -1, -250),
                  row('X', '2026-01-02', 'SELL', -1, -250),
                  row('B1', FIRST, 'BUY', 2, 750),
                  row('A1', ASSIGNED, 'BUY', 1, 250, **self.ASSIGNED)]
        self.assertEqual(
            consumed(trades, [proof('B1', 'T', 1, 500), proof('B1', 'X', 1, 250),
                              proof('A1', 'X', 1, 250)], [incoming]),
            [('X', 'B1', 1, 1), ('', 'B1', 1, 1), ('X', 'A1', 1, 1)])

    def test_split_uses_the_basis_of_each_lot(self):
        # Split 2:1. A brachte 600, B 300; drei der vier neuen Kontrakte werden
        # angedient (zweimal A, einmal B), der letzte B später zurückgekauft.
        after = dict(strike='25', symbol='XYZ   260320P00025000')
        trades = [row('A', '2026-01-05', 'SELL', -1, -600),
                  row('B', '2026-01-06', 'SELL', -1, -300),
                  row('K1', ASSIGNED, 'BUY', 3, 750, **after, **self.ASSIGNED),
                  row('K2', LATER, 'BUY', 1, 150, **after)]
        self.assertEqual(
            consumed(trades, [proof('K1', 'A', 2, 600), proof('K1', 'B', 1, 150),
                              proof('K2', 'B', 1, 150)]),
            [('A', 'K1', 1, 2), ('B', 'K1', 0.5, 1), ('B', 'K2', 0.5, 1)])


if __name__ == '__main__':
    unittest.main()
