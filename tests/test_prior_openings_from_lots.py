"""Vorjahres-Shorts ohne Vorjahres-XML (Issue #118).

Ein Short wird im Vorjahr verkauft und im Steuerjahr zurückgekauft, verfällt
oder wird angedient. Liegt nur das XML des Steuerjahres vor, fehlt der
Verkauf. Ohne Korrektur zählte die Prämie im Steuerjahr ein zweites Mal. Die
Closed Lots der Schließung belegen Eröffnungstag und Nettoprämie; daraus muss
derselbe Bericht entstehen wie mit Vorjahres-XML. Alle Werte sind erfunden.
"""
import contextlib
import io
import os
import sys
import tempfile
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as ct
import ui_model
from extract_ibkr_data import extract_fx_multi_xml, parse_ibkr_xml

PUT = dict(assetCategory='OPT', conid='777', symbol='XYZ   260320P00050000',
           underlyingSymbol='XYZ', underlyingConid='77', strike='50', putCall='P',
           expiry='2026-03-20', multiplier='100', currency='USD')
CALL = dict(PUT, conid='778', symbol='XYZ   260320C00050000', putCall='C')
STOCK = dict(assetCategory='STK', subCategory='COMMON', conid='77', symbol='XYZ',
             isin='US0000000077', multiplier='1', currency='USD')

SOLD = '2025-10-14'      # Eröffnung: EZB-Kurs liegt eingebettet vor
CLOSED = '2026-02-10'
RATES = {'2026-01-02': 0.90, CLOSED: 0.80, '2026-03-20': 0.84, '2026-04-15': 0.88}
TRUE_OPEN_RATE = 0.86    # Kurs im Vorjahres-XML
PREMIUM = 499.0          # 5,00 x 100 abzüglich 1,00 Provision
BUYBACK = 301.0          # 3,00 x 100 zuzüglich 1,00 Provision


def attrs(**values):
    return ' '.join(f'{key}="{value}"' for key, value in values.items())


def trade(contract, tx, day, side, qty, price, pnl, fx, indicator, *, cost,
          commission=-1, kind='ExchTrade', time='10:00:00', **extra):
    return f"""<Trade {attrs(**{**contract, **dict(
        accountId='U1', levelOfDetail='EXECUTION', tradeID='T' + tx,
        transactionID=tx, transactionType=kind, buySell=side,
        openCloseIndicator=indicator, quantity=qty, tradePrice=price,
        closePrice=price, ibCommission=commission, cost=cost,
        fifoPnlRealized=pnl, fxRateToBase=fx, dateTime=f'{day} {time}',
        tradeDate=day, reportDate=day), **extra})} />"""


def lot(contract, opener, closer, opened, closed, side, qty, cost, pnl, fx,
        time='10:00:00', **extra):
    row = {**contract, **dict(
        accountId='U1', levelOfDetail='CLOSED_LOT', transactionID=opener,
        closingTransactionID=closer, buySell=side, openCloseIndicator='C',
        quantity=qty, cost=cost, fifoPnlRealized=pnl, fxRateToBase=fx,
        openDateTime=f'{opened} 10:00:00', dateTime=f'{closed} {time}',
        tradeDate=closed, reportDate=closed), **extra}
    return f'<Trade {attrs(**{k: v for k, v in row.items() if v is not None})} />'


def statement(body, year=2026, rates=RATES, base='EUR', quote=('USD', 'EUR'),
              extra=''):
    quotes = ''.join(
        f'<ConversionRate reportDate="{day}" fromCurrency="{quote[0]}" '
        f'toCurrency="{quote[1]}" rate="{rate}" />' for day, rate in rates.items())
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse><FlexStatements count="1">
<FlexStatement accountId="U1" fromDate="{year}-01-01" toDate="{year}-12-31">
<AccountInformation accountId="U1" currency="{base}" />
<Trades>{body}</Trades>{extra}<ConversionRates>{quotes}</ConversionRates>
</FlexStatement></FlexStatements></FlexQueryResponse>"""


def compute(main, *history):
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for index, xml in enumerate((*history, main)):
            paths.append(os.path.join(tmp, f'{index}.xml'))
            with open(paths[-1], 'w', encoding='utf-8') as f:
                f.write(xml)
        out = os.path.join(tmp, 'out')
        os.mkdir(out)
        with contextlib.redirect_stdout(io.StringIO()):
            if history:
                extract_fx_multi_xml(paths, out)
            else:
                parse_ibkr_xml(paths[0], out)
            return ct.calculate_tax(out)


def final(report, **toggles):
    chosen = {**ui_model.default_toggles(), **toggles}
    return ui_model.build_final_values(report, ui_model.effective_toggles(
        chosen, ui_model.toggle_availability(report)))


def notice(report, notice_id, **context):
    return next((n for n in ui_model.collect_notices(report, context)
                 if n['id'] == notice_id), None)


def sale(contract=PUT, tx='S1', day=SOLD, fx=TRUE_OPEN_RATE, **extra):
    return trade(contract, tx, day, 'SELL', -1, 5, 0, fx, 'O', cost=-PREMIUM, **extra)


def buyback(contract=PUT, tx='B1', day=CLOSED, qty=1, pnl=PREMIUM - BUYBACK,
            fx=0.80, cost=PREMIUM, **extra):
    return trade(contract, tx, day, 'BUY', qty, 3, pnl, fx, 'C', cost=cost, **extra)


def buyback_lot(opener='S1', closer='B1', opened=SOLD, contract=PUT, **extra):
    return lot(contract, opener, closer, opened, CLOSED, 'BUY', -1, -PREMIUM,
               PREMIUM - BUYBACK, 0.80, **extra)


PRIOR_YEAR = statement(sale(), year=2025, rates={SOLD: TRUE_OPEN_RATE})


class PriorOpeningsFromLots(unittest.TestCase):
    def assert_same(self, first, second, **toggles):
        a, b = final(first, **toggles), final(second, **toggles)
        for field in ('zeile_19', 'zeile_20', 'zeile_22', 'zeile_23', 'topf_1',
                      'topf_2'):
            self.assertAlmostEqual(a[field], b[field], places=6, msg=field)

    def test_buyback_counts_only_the_buyback_price(self):
        main = statement(buyback() + buyback_lot())
        alone, complete = compute(main), compute(main, PRIOR_YEAR)
        self.assertAlmostEqual(final(alone)['zeile_19'], -BUYBACK * 0.80, places=6)
        self.assert_same(alone, complete)
        audit = alone['audit']
        self.assertEqual(audit['zufluss_unmatched'], [])
        self.assertEqual(audit['open_short_lots'], [])
        # Eigener Hinweis, nicht zusätzlich die Hinweise zum Eröffnungskurs.
        self.assertIsNone(notice(alone, 'tageskurs_kaufkurs_ersatz'))
        self.assertIsNone(notice(alone, 'tageskurs_kaufkurs_ezb'))
        # Mit Vorjahres-XML wird nichts rekonstruiert.
        self.assertEqual(complete['audit']['prior_openings_from_lots'], [])
        self.assertAlmostEqual(complete['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * TRUE_OPEN_RATE, places=6)

    def test_missing_rate_of_opening_day_uses_ecb(self):
        report = compute(statement(buyback() + buyback_lot()))
        ecb = ct.fetch_ecb_rates(2025)[date.fromisoformat(SOLD)]
        opening, = report['audit']['prior_openings_from_lots']
        self.assertEqual((opening['fx_source'], opening['fx_day']), ('ecb', SOLD))
        self.assertAlmostEqual(opening['premium_raw'], PREMIUM, places=9)
        self.assertAlmostEqual(opening['premium_eur'], PREMIUM * ecb, places=9)
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * ecb, places=6)
        # Ohne Tageskurs-Methode bleibt nur der Kursunterschied der Prämie.
        self.assertAlmostEqual(
            final(report, tageskurs=False)['zeile_19'],
            (PREMIUM - BUYBACK) * 0.80 - PREMIUM * ecb, places=6)
        # Zuflussprinzip aus: Vergleichsrechnung mit der Prämie im Steuerjahr.
        self.assertAlmostEqual(final(report, zufluss=False)['zeile_19'],
                               PREMIUM * ecb - BUYBACK * 0.80, places=6)

    def test_unknown_rate_is_estimated_and_reported(self):
        # Für 2023 gibt es weder einen Export- noch einen eingebetteten Kurs.
        opened = '2023-06-01'
        report = compute(statement(buyback() + buyback_lot(opened=opened)))
        self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)
        opening, = report['audit']['prior_openings_from_lots']
        self.assertEqual((opening['fx_source'], opening['fx_day'], opening['fx_to_eur']),
                         ('substitute', '2026-01-02', 0.90))
        item = notice(report, 'prior_openings_from_lots')
        self.assertIn('geschätzt', item['body'])
        # Prämienabzug und Tageskurs heben sich nur gemeinsam auf.
        for zufluss_on, tageskurs_on in ((True, True), (True, False),
                                         (False, True), (False, False)):
            body = notice(report, 'prior_openings_from_lots', zufluss_on=zufluss_on,
                          tageskurs_on=tageskurs_on)['body']
            self.assertEqual('Das wirkt auf Zeile 19' in body,
                             zufluss_on != tageskurs_on, body)
            other = final(compute(statement(
                buyback() + buyback_lot(opened=opened), rates={
                    **{d: r for d, r in RATES.items() if d != '2026-01-02'},
                    '2026-01-02': 0.70})), zufluss=zufluss_on, tageskurs=tageskurs_on)
            same = abs(other['zeile_19'] - final(
                report, zufluss=zufluss_on, tageskurs=tageskurs_on)['zeile_19']) < 1e-6
            self.assertEqual(same, zufluss_on == tageskurs_on)

    def test_export_without_any_rate_uses_rate_of_the_close(self):
        contract = dict(PUT, currency='CHF')
        report = compute(statement(
            buyback(contract) + buyback_lot(contract=contract), rates={}))
        opening, = report['audit']['prior_openings_from_lots']
        self.assertEqual((opening['fx_source'], opening['fx_to_eur']),
                         ('substitute', 0.80))
        self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)

    def test_series_sold_again_in_the_tax_year(self):
        # Der neue Verkauf verdeckte die fehlende Eröffnung: kein Prüffall,
        # und der Rückkauf verbrauchte den Verkauf des Steuerjahrs.
        main = statement(buyback() + buyback_lot()
                         + sale(tx='S2', day='2026-03-20', fx=0.84))
        alone, complete = compute(main), compute(main, PRIOR_YEAR)
        self.assertAlmostEqual(final(alone)['zeile_19'],
                               -BUYBACK * 0.80 + PREMIUM * 0.84, places=6)
        self.assert_same(alone, complete)
        self.assertEqual([(o['date'], o['quantity'])
                          for o in alone['audit']['open_short_lots']],
                         [('2026-03-20', 1.0)])

    def test_only_the_missing_opening_is_added(self):
        other = '2025-11-04'
        main = statement(
            buyback(qty=2, pnl=2 * PREMIUM - 601, cost=2 * PREMIUM)
            + buyback_lot() + buyback_lot(opener='S9', opened=other))
        report = compute(main, PRIOR_YEAR)
        opening, = report['audit']['prior_openings_from_lots']
        self.assertEqual(opening['open_date'], other)
        self.assertAlmostEqual(
            report['audit']['prior_zufluss_correction_eur'],
            PREMIUM * TRUE_OPEN_RATE
            + PREMIUM * ct.fetch_ecb_rates(2025)[date.fromisoformat(other)], places=6)

    def test_earlier_close_does_not_use_the_opening(self):
        # Das Vorjahres-XML enthält die Schließung eines noch älteren Shorts,
        # dessen Verkauf fehlt. Sie darf die rekonstruierte Eröffnung nicht
        # verbrauchen, die erst im Steuerjahr geschlossen wurde.
        prior = statement(buyback(tx='B0', day='2025-12-01', fx=0.86), year=2025,
                          rates={'2025-12-01': 0.86})
        report = compute(statement(buyback() + buyback_lot()), prior)
        self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)
        self.assertEqual(report['audit']['zufluss_unmatched'], [])

    def test_earlier_assignment_does_not_use_the_opening(self):
        # Zwei Puts einer Serie von 2024: einer 2025 angedient, einer 2026.
        # Geladen sind 2025 und 2026, der Verkauf fehlt für beide.
        first, day, sold, opened = '2025-06-20', '2026-03-20', '2026-04-15', '2024-10-14'
        basis = 5000 - PREMIUM
        def assigned(tx, when, fx):
            return trade(PUT, tx, when, 'BUY', 1, 0, 0, fx, 'C', cost=PREMIUM,
                         commission=0, kind='BookTrade', time='16:20:00', notes='A')
        def delivered(tx, when, fx):
            return trade(STOCK, tx, when, 'BUY', 100, 50, 0, fx, 'O', cost=5000,
                         commission=0, kind='BookTrade', time='16:20:00', notes='A')
        def stock_sale(opener, when):
            return (trade(STOCK, 'K9', sold, 'SELL', -100, 55, 5500 - basis, 0.88, 'C',
                          cost=-basis, commission=0)
                    + lot(STOCK, opener, 'K9', when, sold, 'SELL', 100, basis,
                          5500 - basis, 0.88, openDateTime=f'{when} 16:20:00'))
        prior = statement(assigned('A0', first, 0.86) + delivered('K0', first, 0.86),
                          year=2025, rates={first: 0.86})
        now = (assigned('A1', day, 0.84) + delivered('K1', day, 0.84)
               + lot(PUT, 'S1', 'A1', opened, day, 'BUY', -1, -PREMIUM, 0, 0.84,
                     time='16:20:00'))
        # Verkauf der 2026 angedienten Aktien: Prämie herausgerechnet.
        report = compute(statement(now + stock_sale('K1', day)), prior)
        self.assertAlmostEqual(final(report)['zeile_20'], 5500 * 0.88 - 5000 * 0.84,
                               places=6)
        # Verkauf der 2025 angedienten: Deren Verkauf fehlt weiter, Prüffall.
        report = compute(statement(now + stock_sale('K0', first)), prior)
        self.assertIsNotNone(notice(report, 'stillhalter_prior_lot_unmatched'))
        self.assertEqual(report['audit']['cross_year_put_corrections'], [])

    def test_buyback_and_assignment_after_an_earlier_assignment(self):
        # Drei Puts von 2024: einer 2025 angedient, 2026 einer zurückgekauft
        # (199) und einer angedient (499). Gleich, welche Vorjahre geladen
        # sind: Die Andienung trägt die 499.
        first, day, sold = '2025-06-20', '2026-03-20', '2026-04-15'
        put = dict(PUT, currency='EUR')
        stock = dict(STOCK, currency='EUR')
        opened = {'S0': ('2024-10-01', 299), 'S1': ('2024-10-02', 199),
                  'S2': ('2024-10-03', 499)}
        def assigned(tx, when):
            return (trade(put, 'A' + tx, when, 'BUY', 1, 0, 0, 1, 'C', cost=499,
                          commission=0, kind='BookTrade', time='16:20:00', notes='A')
                    + trade(stock, 'K' + tx, when, 'BUY', 100, 50, 0, 1, 'O', cost=5000,
                            commission=0, kind='BookTrade', time='16:20:00', notes='A'))
        year_2024 = statement(''.join(
            trade(put, tx, when, 'SELL', -1, (premium + 1) / 100, 0, 1, 'O', cost=-premium)
            for tx, (when, premium) in opened.items()), year=2024)
        year_2025 = statement(assigned('0', first), year=2025)
        main = statement(
            buyback(put, pnl=199 - BUYBACK, cost=199, fx=1)
            + lot(put, 'S1', 'B1', opened['S1'][0], CLOSED, 'BUY', -1, -199,
                  199 - BUYBACK, 1)
            + assigned('1', day)
            + lot(put, 'S2', 'A1', opened['S2'][0], day, 'BUY', -1, -499, 0, 1,
                  time='16:20:00')
            + trade(stock, 'K9', sold, 'SELL', -100, 55, 999, 1, 'C', cost=-4501,
                    commission=0)
            + lot(stock, 'K1', 'K9', day, sold, 'SELL', 100, 4501, 999, 1,
                  openDateTime=f'{day} 16:20:00'))
        for history in ((), (year_2025,), (year_2024, year_2025)):
            values = final(compute(main, *history))
            self.assertAlmostEqual(values['zeile_20'], 500, places=6)
            self.assertAlmostEqual(values['zeile_19'], 500 - BUYBACK, places=6)

    def test_other_fill_of_the_same_second_is_still_missing(self):
        # Zwei Teilausführungen einer Sekunde, nur eine davon ist geladen.
        main = statement(
            buyback(qty=2, pnl=PREMIUM + 399 - 601, cost=PREMIUM + 399) + buyback_lot()
            + lot(PUT, 'S9', 'B1', SOLD, CLOSED, 'BUY', -1, -399, 399 - BUYBACK, 0.80))
        report = compute(main, PRIOR_YEAR)
        self.assertEqual([o['premium_raw'] for o in
                          report['audit']['prior_openings_from_lots']], [399.0])
        self.assertAlmostEqual(final(report)['zeile_19'], -601 * 0.80, places=6)

    def test_openings_of_the_same_second_keep_their_order(self):
        # Zwei Teilausführungen einer Sekunde, 489 und 499. Die erste wird
        # zurückgekauft, die zweite angedient; das XML nennt die Andienung
        # zuerst. Maßgeblich ist die Reihenfolge der Verkäufe.
        day = '2026-03-20'
        def row(tx, premium):
            return trade(PUT, tx, SOLD, 'SELL', -1, 5, 0, TRUE_OPEN_RATE, 'O',
                         cost=-premium, commission=premium - 500)
        assigned = (
            trade(PUT, '90', day, 'BUY', 1, 0, 0, 0.84, 'C', cost=499, commission=0,
                  kind='BookTrade', time='16:20:00', notes='A')
            + lot(PUT, '12', '90', SOLD, day, 'BUY', -1, -499, 0, 0.84, time='16:20:00')
            + trade(STOCK, '91', day, 'BUY', 100, 50, 0, 0.84, 'O', cost=5000,
                    commission=0, kind='BookTrade', time='16:20:00', notes='A'))
        closed = (buyback(tx='80', pnl=489 - BUYBACK, cost=489)
                  + lot(PUT, '9', '80', SOLD, CLOSED, 'BUY', -1, -489, 489 - BUYBACK, 0.80))
        prior = statement(row('9', 489) + row('12', 499), year=2025,
                          rates={SOLD: TRUE_OPEN_RATE})
        for body in (assigned + closed, closed + assigned):
            report = compute(statement(body))
            self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)
            self.assert_same(report, compute(statement(body), prior))

    def test_own_short_next_to_a_transferred_one(self):
        # Dieselbe Serie: ein eigener Short und ein aus einem anderen Konto
        # übertragener mit anderem Eröffnungstag. Beide Prämien raus.
        moved, opened = '2025-12-03', '2025-11-04'
        common = dict(PUT, accountId='U1', account='U9', direction='IN',
                      type='INTERNAL', dateTime=f'{moved} 10:00:00', date=moved,
                      reportDate=moved, fxRateToBase='0.86', cost=-PREMIUM, quantity=-1)
        transfers = (
            f'<Transfers><Transfer {attrs(**common, levelOfDetail="TRANSFER")} />'
            f'<TransferLot {attrs(**common, levelOfDetail="LOT", openDateTime=opened + " 10:00:00")} />'
            '</Transfers>')
        report = compute(
            statement(buyback(qty=2, pnl=2 * PREMIUM - 601, cost=2 * PREMIUM)
                      + buyback_lot() + buyback_lot(opener='S9', opened=opened)),
            statement('', year=2025, rates={opened: 0.86}, extra=transfers))
        self.assertEqual([o['open_date'] for o in
                          report['audit']['prior_openings_from_lots']], [SOLD])
        self.assertEqual(report['audit']['zufluss_unmatched'], [])
        self.assertAlmostEqual(final(report)['zeile_19'], -601 * 0.80, places=6)

    def test_outgoing_transfer_does_not_use_the_opening(self):
        # Zwei Vorjahreskontrakte: einer geht im Februar an ein anderes
        # Konto, der belegte Rückkauf betrifft den verbliebenen.
        moved = '2026-02-02'
        transfer = attrs(**dict(
            PUT, accountId='U1', account='U9', direction='OUT', type='INTERNAL',
            dateTime=f'{moved} 10:00:00', date=moved, reportDate=moved,
            fxRateToBase='0.80', quantity=1, levelOfDetail='TRANSFER'))
        report = compute(statement(
            buyback() + buyback_lot(),
            extra=f'<Transfers><Transfer {transfer} /></Transfers>'))
        self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)
        self.assertEqual(report['audit']['zufluss_unmatched'], [])

    def test_fractional_multiplier(self):
        # Nach Sonderdividende angepasster Kontrakt, Mini-Future-Option.
        for multiplier in ('100.3551', '0.1'):
            contract = dict(PUT, multiplier=multiplier)
            report = compute(statement(
                buyback(contract) + buyback_lot(contract=contract)))
            self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80,
                                   places=6, msg=multiplier)

    def test_loaded_sale_keeps_its_multiplier_rule(self):
        # Geladener Verkauf eines angepassten Kontrakts: derselbe Betrag wie
        # im Bericht des Verkaufsjahrs, der ganzzahlig rechnet.
        contract = dict(PUT, multiplier='100.5')
        report = compute(
            statement(buyback(contract) + buyback_lot(contract=contract)),
            statement(sale(contract), year=2025, rates={SOLD: TRUE_OPEN_RATE}))
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * TRUE_OPEN_RATE, places=6)

    def test_guessed_rate_of_an_assignment(self):
        # Beim angedienten Short gibt es keine Tageskurs-Korrektur: Der
        # geschätzte Kurs wirkt nur, wenn die Prämie im Steuerjahr bleibt.
        day = '2026-03-20'
        report = compute(statement(
            trade(PUT, 'A1', day, 'BUY', 1, 0, 0, 0.84, 'C', cost=PREMIUM,
                  commission=0, kind='BookTrade', time='16:20:00', notes='A')
            + lot(PUT, 'S1', 'A1', '2023-06-01', day, 'BUY', -1, -PREMIUM, 0, 0.84,
                  time='16:20:00')
            + trade(STOCK, 'K1', day, 'BUY', 100, 50, 0, 0.84, 'O', cost=5000,
                    commission=0, kind='BookTrade', time='16:20:00', notes='A')))
        self.assertAlmostEqual(final(report)['zeile_19'], 0, places=6)
        self.assertAlmostEqual(final(report, zufluss=False)['zeile_19'],
                               PREMIUM * 0.90, places=6)
        for zufluss_on in (True, False):
            for tageskurs_on in (True, False):
                body = notice(report, 'prior_openings_from_lots', zufluss_on=zufluss_on,
                              tageskurs_on=tageskurs_on)['body']
                self.assertEqual('Das wirkt auf Zeile 19' in body, not zufluss_on)

    def test_fx_ledger_ignores_the_opening(self):
        # Ohne FxTransactions nimmt die FIFO-Näherung Kurse aus den Trades.
        # Der Eröffnungstag der Option darf dort nicht auftauchen.
        def funds(tx, code, day, amount, balance):
            return f"""<StatementOfFunds {attrs(
                accountId='U1', levelOfDetail='Currency', currency='USD',
                fxRateToBase='1', activityCode=code, activityDescription='FX',
                transactionID=tx, date=day, reportDate=day, amount=amount,
                balance=balance)} />"""
        ledger = '<StmtFunds>' + funds('F1', 'FOREX', '2026-01-05', 10000, 10000) + \
            funds('F2', 'FOREX', '2026-04-15', -5000, 5000) + '</StmtFunds>'
        stock = trade(STOCK, 'K1', '2026-04-15', 'BUY', 1, 40, 0, 0.88, 'O', cost=40,
                      commission=0)
        with_short = compute(statement(buyback() + buyback_lot() + stock, extra=ledger))
        # Gleiche Bewegungen, aber der Verkauf liegt als Vorjahres-Lot ohne
        # Kosten vor: nichts rekonstruiert, FX-Teil muss gleich bleiben.
        without = compute(statement(buyback() + buyback_lot().replace(
            f'cost="{-PREMIUM}"', 'cost=""') + stock, extra=ledger))
        self.assertAlmostEqual(without['fx_results']['USD']['net'], 5000 * (0.88 - 0.80),
                               places=6)
        self.assertEqual(with_short['fx_results'], without['fx_results'])

    def test_export_row_shows_the_rate_it_uses(self):
        report = compute(statement(buyback() + buyback_lot()))
        row, = [r for r in report['trade_details'] if r.get('source') == 'zufluss_korrektur']
        self.assertAlmostEqual(row['fifoPnlRealized'] * row['fxRateToBase'],
                               row['pnl_eur'], places=4)
        self.assertIn('Closed Lot', row['description'])
        self.assertNotIn('versteuert', row['description'])

    def test_lot_without_its_execution_stays_critical(self):
        # Die schließende Ausführung fehlt: nichts abgezogen, nichts behauptet.
        report = compute(statement(buyback_lot()))
        self.assertEqual(report['audit']['prior_openings_from_lots'], [])
        self.assertIsNotNone(notice(report, 'zufluss_unmatched'))

    def test_worthless_expiry_is_neutral(self):
        day = '2026-03-20'
        main = statement(
            trade(PUT, 'E1', day, 'BUY', 1, 0, PREMIUM, 0.84, 'C', cost=PREMIUM,
                  commission=0, kind='BookTrade', time='16:20:00')
            + lot(PUT, 'S1', 'E1', SOLD, day, 'BUY', -1, -PREMIUM, PREMIUM, 0.84,
                  time='16:20:00'))
        alone = compute(main)
        self.assertAlmostEqual(final(alone)['zeile_19'], 0, places=6)
        self.assert_same(alone, compute(main, PRIOR_YEAR))

    def test_assigned_put_leaves_the_stock_result(self):
        # Angedient zu 50 (Basis 45,01 nach Prämie), verkauft zu 55.
        day, sold = '2026-03-20', '2026-04-15'
        basis, proceeds = 5000 - PREMIUM, 5500.0
        main = statement(
            trade(PUT, 'A1', day, 'BUY', 1, 0, 0, 0.84, 'C', cost=PREMIUM,
                  commission=0, kind='BookTrade', time='16:20:00', notes='A')
            + lot(PUT, 'S1', 'A1', SOLD, day, 'BUY', -1, -PREMIUM, 0, 0.84,
                  time='16:20:00')
            + trade(STOCK, 'K1', day, 'BUY', 100, 50, 0, 0.84, 'O', cost=5000,
                    commission=0, kind='BookTrade', time='16:20:00', notes='A')
            + trade(STOCK, 'K2', sold, 'SELL', -100, 55, proceeds - basis, 0.88,
                    'C', cost=-basis, commission=0)
            + lot(STOCK, 'K1', 'K2', day, sold, 'SELL', 100, basis,
                  proceeds - basis, 0.88, openDateTime=f'{day} 16:20:00'))
        alone, complete = compute(main), compute(main, PRIOR_YEAR)
        self.assertEqual(alone['audit']['stillhalter_unmatched'], [])
        self.assertAlmostEqual(final(alone)['zeile_20'],
                               proceeds * 0.88 - 5000 * 0.84, places=6)
        self.assertAlmostEqual(final(alone)['topf_2'], 0, places=6)
        self.assert_same(alone, complete)
        self.assertIsNotNone(notice(alone, 'prior_openings_from_lots'))

    def test_assigned_call_leaves_the_stock_result(self):
        day = '2026-03-20'
        proceeds = 5000 + PREMIUM
        main = statement(
            trade(STOCK, 'K1', '2026-01-02', 'BUY', 100, 40, 0, 0.90, 'O',
                  cost=4000, commission=0)
            + trade(CALL, 'A1', day, 'BUY', 1, 0, 0, 0.84, 'C', cost=PREMIUM,
                    commission=0, kind='BookTrade', time='16:20:00', notes='A')
            + lot(CALL, 'S1', 'A1', SOLD, day, 'BUY', -1, -PREMIUM, 0, 0.84,
                  time='16:20:00')
            + trade(STOCK, 'K2', day, 'SELL', -100, 50, proceeds - 4000, 0.84, 'C',
                    cost=-4000, commission=0, kind='BookTrade', time='16:20:00',
                    notes='A')
            + lot(STOCK, 'K1', 'K2', '2026-01-02', day, 'SELL', 100, 4000,
                  proceeds - 4000, 0.84, time='16:20:00'))
        prior = statement(sale(CALL), year=2025, rates={SOLD: TRUE_OPEN_RATE})
        alone, complete = compute(main), compute(main, prior)
        self.assertAlmostEqual(final(alone)['zeile_20'], 5000 * 0.84 - 4000 * 0.90,
                               places=6)
        self.assertAlmostEqual(final(alone)['topf_2'], 0, places=6)
        self.assert_same(alone, complete)

    def test_usd_base_account(self):
        # USD-Basis: Kurs nach EUR über die USD/EUR-Reihe.
        def main(body):
            return statement(body, base='USD', quote=('EUR', 'USD'),
                             rates={day: 1 / rate for day, rate in RATES.items()})
        report = compute(main(
            buyback(fx=1) + lot(PUT, 'S1', 'B1', SOLD, CLOSED, 'BUY', -1, -PREMIUM,
                                PREMIUM - BUYBACK, 1)))
        ecb = ct.fetch_ecb_rates(2025)[date.fromisoformat(SOLD)]
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * ecb, places=6)
        self.assertAlmostEqual(final(report)['zeile_19'], -BUYBACK * 0.80, places=6)

    def test_commission_above_proceeds(self):
        # Penny-Option neben einem normalen Short: Ihre Nettoprämie ist
        # negativ und mindert den Abzug.
        main = statement(
            buyback() + buyback_lot()
            + buyback(CALL, tx='B2', pnl=-0.5 - BUYBACK, cost=-0.5)
            + lot(CALL, 'S2', 'B2', SOLD, CLOSED, 'BUY', -1, 0.5, -0.5 - BUYBACK, 0.80))
        report = compute(main)
        premiums = [o['premium_raw'] for o in report['audit']['prior_openings_from_lots']]
        self.assertAlmostEqual(min(premiums), -0.5, places=9)
        self.assertAlmostEqual(final(report)['zeile_19'], -2 * BUYBACK * 0.80, places=6)

    def test_without_evidence_the_critical_case_stays(self):
        for body in (buyback(), buyback() + buyback_lot().replace(
                f'cost="{-PREMIUM}"', 'cost=""')):
            report = compute(statement(body))
            self.assertEqual(report['audit']['prior_openings_from_lots'], [])
            self.assertEqual(notice(report, 'zufluss_unmatched')['severity'], 'kritisch')
            self.assertIsNone(notice(report, 'prior_openings_from_lots'))

    def test_short_of_the_tax_year_stays_a_review_case(self):
        # Verkauf im Steuerjahr, der im Export fehlt: Die Prämie gehört ins
        # Steuerjahr, es gibt nichts zuzuordnen.
        report = compute(statement(buyback() + buyback_lot(opened='2026-01-05')))
        self.assertEqual(report['audit']['prior_openings_from_lots'], [])
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'], 0)
        self.assertIsNotNone(notice(report, 'zufluss_unmatched'))

    def test_loaded_opening_is_found_by_transaction_id(self):
        # IBKR schreibt Lots teils mit anderer Uhrzeit als die Ausführung.
        shifted = buyback_lot().replace(f'{SOLD} 10:00:00', f'{SOLD} 20:26:00')
        report = compute(statement(buyback() + shifted), PRIOR_YEAR)
        self.assertEqual(report['audit']['prior_openings_from_lots'], [])
        self.assertEqual(report['audit']['zufluss_unmatched'], [])
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * TRUE_OPEN_RATE, places=6)

    def test_history_without_transaction_ids_counts_as_loaded(self):
        # Älteres Feldset im Vorjahr: gleiche Sekunde, gleiche Kontraktdaten.
        reduced = PRIOR_YEAR.replace('transactionID="S1"', 'transactionID=""')
        report = compute(statement(buyback() + buyback_lot()), reduced)
        self.assertEqual(report['audit']['prior_openings_from_lots'], [])
        self.assertEqual(report['audit']['zufluss_unmatched'], [])
        self.assertAlmostEqual(report['audit']['prior_zufluss_correction_eur'],
                               PREMIUM * TRUE_OPEN_RATE, places=6)

    def test_reconstruction_adds_no_daily_rate(self):
        # Eine 2023 gekaufte Aktie (Jahr ohne EZB-Kurse) behält ihren
        # Ersatzkurs samt Prüffall; der EZB-Kurs der Option geht nicht in die
        # Kursreihe ein.
        sold = '2026-04-15'
        stock = (trade(STOCK, 'K2', sold, 'SELL', -100, 55, 500, 0.88, 'C',
                       cost=-5000, commission=0)
                 + lot(STOCK, 'K1', 'K2', '2023-10-20', sold, 'SELL', 100, 5000,
                       500, 0.88))
        report = compute(statement(buyback() + buyback_lot() + stock))
        self.assertAlmostEqual(final(report)['zeile_20'], 5500 * 0.88 - 5000 * 0.90,
                               places=6)
        self.assertEqual(notice(report, 'tageskurs_kaufkurs_ersatz')['count'], 1)

    def test_notice_names_sum_and_assumption(self):
        report = compute(statement(buyback() + buyback_lot()))
        item = notice(report, 'prior_openings_from_lots')
        self.assertEqual((item['class'], item['severity'], item['count']),
                         ('prueffall', 'normal', 1))
        amount = ct.fmt_de(report['audit']['prior_openings_from_lots'][0]['premium_eur'])
        for text in (amount, '(2025)', 'Steuererklärung des Verkaufsjahres',
                     'EZB-Referenzkurs', 'Vorjahres-XML'):
            self.assertIn(text, item['body'])
        self.assertIn('bleiben ihre Prämien', notice(
            report, 'prior_openings_from_lots', zufluss_on=False)['body'])


class OpeningDayRate(unittest.TestCase):
    RATES = {('USD', '2026-01-02'): 0.90, ('CHF', '2026-01-02'): 1.07,
             ('CHF', '2026-01-05'): 1.05}

    def test_order_of_sources(self):
        rate = ct.opening_day_rate
        self.assertEqual(rate('EUR', date(2020, 1, 1), {}), (1.0, 'daily', '2020-01-01'))
        # Wochenende: letzter Kurs davor, höchstens sieben Tage.
        self.assertEqual(rate('USD', date(2026, 1, 4), self.RATES),
                         (0.90, 'daily', '2026-01-02'))
        self.assertEqual(rate('CHF', date(2025, 12, 30), self.RATES),
                         (1.07, 'substitute', '2026-01-02'))
        self.assertEqual(rate('CHF', date(2026, 2, 1), self.RATES),
                         (1.05, 'substitute', '2026-01-05'))
        # EZB über den Jahreswechsel: 1. Januar ohne Kurs.
        self.assertEqual(rate('USD', date(2025, 1, 1), self.RATES)[1:],
                         ('ecb', '2024-12-31'))
        self.assertIsNone(rate('JPY', date(2025, 1, 1), self.RATES))
        self.assertIsNone(rate('', date(2025, 1, 1), self.RATES))


if __name__ == '__main__':
    unittest.main()
