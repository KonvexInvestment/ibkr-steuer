"""Optionsüberträge zwischen zwei IBKR-Konten (Sektion Transfers).

Ein Short wird in Konto A verkauft und per internem Übertrag nach Konto B
verschoben. Die Prämie ist in A zugeflossen (Verkaufsjahr). IBKR führt in B
die Kostenbasis fort; der Rückkauf in B enthält die Prämie deshalb erneut im
Ergebnis. Ohne Korrektur zählte sie doppelt, zusammen A + B also Prämie plus
IBKR-Ergebnis statt Prämie minus Rückkauf. Der Abzug sitzt an der schließenden
Ausführung (wie bei der FOP-Andienung): in B zählt nur der Rückkauf, in beiden
Kursmodi, in Zeile 22 und in der Topf-2-Aufschlüsselung. Fiktiver Kontrakt,
USD, EUR-Basis.
"""
import contextlib
import copy
import io
import os
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import tax_preview
import ui_model
from calculate_tax_report import (
    IncompleteReportError,
    _transferred_assignment_sales,
    calculate_tax,
)
from extract_ibkr_data import (
    extract_fx_multi_xml,
    extract_option_transfers_from_root,
    extract_put_assignment_purchases,
    merge_option_transfers,
    parse_ibkr_xml,
)
from tests.test_merge_completeness import load_merge_report_data

CONTRACT = dict(
    assetCategory='OPT', conid='777', symbol='XYZ   270319P00050000',
    underlyingSymbol='XYZ', underlyingConid='77', strike='50', putCall='P',
    expiry='2027-03-19', multiplier='100', currency='USD',
)
# USD -> EUR: Verkauf 0,90, Übertrag 0,92, Rückkauf 0,95.
RATES = {'2026-09-01': 0.88, '2026-10-12': 0.90, '2026-12-04': 0.92,
         '2026-12-18': 0.94, '2026-12-22': 0.95, '2027-01-15': 0.95}
PREMIUM_USD = 499.0   # 5,00 x 100 abzüglich 1,00 Provision
BUYBACK_USD = 301.0   # 3,00 x 100 zuzüglich 1,00 Provision
SALE_EUR = PREMIUM_USD * 0.90
BUYBACK_EUR = BUYBACK_USD * 0.95
# Abzug im Bericht zum Kurs der Glattstellung (IBKRs gebuchter Kurs).
BOOKED_CORRECTION_EUR = PREMIUM_USD * 0.95
TRANSFER_TIME = '2026-12-04 10:00:00'


def attrs(**values):
    return ' '.join(f'{key}="{value}"' for key, value in values.items())


def statement(account, start, end, body, year=None):
    days = [day for day in RATES if day[:4] == (year or start[:4])]
    rates = ''.join(
        f'<ConversionRate reportDate="{day}" fromCurrency="USD" toCurrency="EUR" '
        f'rate="{RATES[day]}" />' for day in days)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse><FlexStatements count="1">
<FlexStatement accountId="{account}" fromDate="{start}" toDate="{end}">
<AccountInformation accountId="{account}" currency="EUR" />
{body}
<ConversionRates>{rates}</ConversionRates>
</FlexStatement></FlexStatements></FlexQueryResponse>"""


def sale(account='UA'):
    return f"""<Trade {attrs(**CONTRACT, accountId=account, levelOfDetail='EXECUTION',
        tradeID='T1', transactionID='X1', transactionType='ExchTrade',
        buySell='SELL', openCloseIndicator='O', quantity='-1', tradePrice='5',
        closePrice='5', ibCommission='-1', proceeds='500', cost='-499',
        fifoPnlRealized='0', fxRateToBase='0.9', dateTime='2026-10-12 10:00:00',
        tradeDate='2026-10-12', reportDate='2026-10-12')} />"""


def buyback(day='2026-12-22', account='UB', fx='0.95', pnl='198', lot_row=True,
            open_time='2026-10-12 10:00:00'):
    common = dict(CONTRACT, accountId=account, buySell='BUY', openCloseIndicator='C',
                  fifoPnlRealized=pnl, fxRateToBase=fx, dateTime=f'{day} 15:00:00',
                  tradeDate=day, reportDate=day)
    execution = attrs(**common, levelOfDetail='EXECUTION', tradeID='T2',
                      transactionID='X2', transactionType='ExchTrade', quantity='1',
                      tradePrice='3', closePrice='3', ibCommission='-1',
                      proceeds='-300', cost='499')
    lot = attrs(**common, levelOfDetail='CLOSED_LOT', quantity='-1', cost='-499',
                tradePrice='4.99', openDateTime=open_time)
    return f'<Trade {execution} />' + (f'<Trade {lot} />' if lot_row else '')


def assignment(account='UB'):
    return f"""<Trade {attrs(**CONTRACT, accountId=account, levelOfDetail='EXECUTION',
        tradeID='T3', transactionID='X3', transactionType='BookTrade',
        buySell='BUY', openCloseIndicator='C', quantity='1', tradePrice='0',
        closePrice='0', ibCommission='0', proceeds='0', cost='499',
        fifoPnlRealized='0', fxRateToBase='0.95', dateTime='2026-12-22 16:20:00',
        tradeDate='2026-12-22', reportDate='2026-12-22')} />"""


def transfer(account, other, direction, lots=1, cost='-499', contract=None,
             position=-1, open_day='2026-10-12', old_format=False, level=True):
    """Transfer-Zeile (Änderung im eigenen Konto) plus TransferLot-Zeilen
    (Menge des Lots, Short negativ), Aufbau wie im IBKR-Export. old_format:
    älteres Feldset ohne cost und openDateTime; level=False: ohne
    levelOfDetail."""
    total = position * lots if lots else position
    change = total if direction == 'IN' else -total
    common = dict(contract or CONTRACT, accountId=account, account=other,
                  direction=direction, type='INTERNAL', dateTime=TRANSFER_TIME,
                  date='2026-12-04', reportDate='2026-12-04', fxRateToBase='0.92')
    lot_cost = cost
    total_cost = str(float(cost) * (lots or 1)) if cost else ''
    head = dict(levelOfDetail='TRANSFER') if level else {}
    lot_head = dict(levelOfDetail='LOT') if level else {}
    extra = {} if old_format else dict(cost=total_cost)
    lot_extra = {} if old_format else dict(cost=lot_cost, openDateTime=open_day)
    rows = [f'<Transfer {attrs(**common, **head, transactionID="TR1", quantity=change, **extra)} />']
    rows += [f'<TransferLot {attrs(**common, **lot_head, quantity=position, **lot_extra)} />'
             for _ in range(lots)]
    return '<Transfers>' + ''.join(rows) + '</Transfers>'


def open_position(account='UB'):
    row = dict(CONTRACT, accountId=account, levelOfDetail='SUMMARY',
               reportDate='2026-12-18', fxRateToBase='0.94', position='-1',
               markPrice='3', positionValue='-300', costBasisMoney='-499',
               fifoPnlUnrealized='199', side='Short')
    lot = dict(row, levelOfDetail='LOT', openDateTime='2026-10-12 10:00:00')
    return (f'<OpenPositions><OpenPosition {attrs(**row)} />'
            f'<OpenPosition {attrs(**lot)} /></OpenPositions>')


def compute(*xmls):
    """Letzte XML ist das Steuerjahr, die übrigen sind Vorjahre (History)."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for index, xml in enumerate(xmls):
            path = os.path.join(tmp, f'{index}.xml')
            with open(path, 'w', encoding='utf-8') as f:
                f.write(xml)
            paths.append(path)
        out = os.path.join(tmp, 'out')
        os.mkdir(out)
        with contextlib.redirect_stdout(io.StringIO()):
            if len(paths) > 1:
                extract_fx_multi_xml(paths, out)
            else:
                parse_ibkr_xml(paths[0], out)
            return calculate_tax(out)


def final(report, **overrides):
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), **overrides),
        ui_model.toggle_availability(report))
    return ui_model.build_final_values(report, toggles)


def zeile_19(report):
    return final(report)['zeile_19']


def account_a(end='2026-12-31'):
    return statement('UA', '2026-01-01', end,
                     f'<Trades>{sale()}</Trades>' + transfer('UA', 'UB', 'OUT'))


def account_b(body='', end='2026-12-31', lots=1, cost='-499', **transfer_args):
    return statement('UB', '2026-01-01', end,
                     f'<Trades>{body}</Trades>'
                     + transfer('UB', 'UA', 'IN', lots, cost, **transfer_args))


class Extraction(unittest.TestCase):
    def test_lot_rows_of_one_export_stay_separate(self):
        root = ET.fromstring(statement('UB', '2026-01-01', '2026-12-31',
                                       transfer('UB', 'UA', 'IN', lots=2)))
        rows = extract_option_transfers_from_root(root)
        self.assertEqual(len([r for r in rows if r['levelOfDetail'] == 'LOT']), 2)
        # Zwei gleiche Lots eines Exports bleiben, derselbe Export doppelt nicht.
        self.assertEqual(len(merge_option_transfers([rows])), 3)
        self.assertEqual(len(merge_option_transfers([rows, rows])), 3)
        b = compute(statement('UB', '2026-01-01', '2026-12-31',
                              '<Trades></Trades>' + transfer('UB', 'UA', 'IN', lots=2)))
        self.assertEqual(sum(lot['quantity'] for lot in b['audit']['open_short_lots']), 2)

    def test_missing_level_of_detail_follows_tag(self):
        # Ohne levelOfDetail zählt ein Eingang sonst doppelt (Transfer + Lot).
        b = compute(account_b(level=False))
        self.assertEqual(sum(lot['quantity'] for lot in b['audit']['open_short_lots']), 1)
        a = compute(statement('UA', '2026-01-01', '2026-12-31',
                              f'<Trades>{sale()}</Trades>'
                              + transfer('UA', 'UB', 'OUT', level=False)))
        self.assertEqual(a['audit']['open_short_lots'], [])


class TransferredShort(unittest.TestCase):
    def test_buyback_counts_only_once_across_accounts(self):
        a = compute(account_a())
        b = compute(account_b(buyback()))
        self.assertAlmostEqual(a['audit']['zufluss_premium_eur'], SALE_EUR, places=2)
        self.assertEqual(a['audit']['open_short_lots'], [])
        self.assertAlmostEqual(zeile_19(a), SALE_EUR, places=2)
        self.assertAlmostEqual(b['audit']['transfer_premium_correction_eur'],
                               BOOKED_CORRECTION_EUR, places=2)
        self.assertEqual(b['audit']['zufluss_unmatched'], [])
        # Tageskurs: Prämie zum Verkaufskurs, Rückkauf zum Rückkaufkurs.
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)
        merged = load_merge_report_data()([a, b])
        self.assertAlmostEqual(zeile_19(merged), SALE_EUR - BUYBACK_EUR, places=2)
        self.assertAlmostEqual(merged['audit']['transfer_premium_correction_eur'],
                               BOOKED_CORRECTION_EUR, places=2)
        detail = b['audit']['transfer_zufluss_details'][0]
        self.assertEqual((detail['from_account'], detail['sell_date'],
                          detail['transfer_date'], detail['evidence']),
                         ('UA', '2026-10-12', '2026-12-04', 'closed_lot'))
        # Der Abzug sitzt an der Rückkaufzeile selbst, keine Extrazeile.
        trade_rows = [r for r in b['trade_details'] if r.get('transfer_adjusted')]
        self.assertEqual(len(trade_rows), 1)
        self.assertAlmostEqual(trade_rows[0]['pnl_eur'], -BUYBACK_EUR, places=2)
        # Kostenbasis der Rückkaufzeile ohne die Prämie: 499 - 499.
        self.assertAlmostEqual(trade_rows[0]['cost'], 0.0, places=6)
        self.assertFalse(any(r.get('source') == 'transfer_korrektur'
                             for r in b['trade_details']))

    def test_buyback_is_loss_in_line_22_and_breakdown(self):
        b = compute(account_b(buyback()))
        values = final(b)
        self.assertAlmostEqual(values['zeile_22'], BUYBACK_EUR, places=2)
        self.assertAlmostEqual(values['options_gain'], 0.0, places=2)
        self.assertAlmostEqual(values['options_loss'], -BUYBACK_EUR, places=2)
        breakdown = b['topf2_by_category']
        self.assertAlmostEqual(sum(c['gain'] for c in breakdown.values()), 0.0, places=2)
        self.assertAlmostEqual(sum(c['loss'] for c in breakdown.values()),
                               -BUYBACK_EUR, places=2)

    def test_without_tageskurs_receiving_account_counts_only_buyback(self):
        b = compute(account_b(buyback()))
        self.assertAlmostEqual(final(b, tageskurs=False)['zeile_19'],
                               -BUYBACK_EUR, places=2)

    def test_old_format_uses_closed_lot_of_the_buyback(self):
        # Älteres Feldset: Übertrag ohne cost und openDateTime. Die CLOSED_LOT-
        # Zeile der Glattstellung belegt Eröffnung und fortgeführte Basis.
        b = compute(account_b(buyback(), old_format=True))
        detail = b['audit']['transfer_zufluss_details'][0]
        self.assertEqual((detail['evidence'], detail['sell_date']),
                         ('closed_lot', '2026-10-12'))
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)
        entry = b['audit']['option_transfers_in'][0]
        self.assertEqual((entry['open_date'], entry['open_estimated']),
                         ('2026-10-12', False))

    def test_trades_without_account_field_match_the_transfer(self):
        # Reduziertes Feldset ohne accountId an den Trades.
        b = compute(account_b(buyback().replace('accountId="UB"', 'accountId=""')))
        self.assertEqual(b['audit']['zufluss_unmatched'], [])
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)

    def test_lot_split_differently_counts_each_closed_lot_once(self):
        # Drei Kontrakte, Übertrag in Lots 2 + 1, IBKR schließt in Lots 1 + 2.
        def lots_of(*sizes):
            common = dict(CONTRACT, accountId='UB', account='UA', direction='IN',
                          type='INTERNAL', dateTime=TRANSFER_TIME, date='2026-12-04',
                          reportDate='2026-12-04', fxRateToBase='0.92')
            rows = [f'<Transfer {attrs(**common, levelOfDetail="TRANSFER", quantity="-3", cost="-1497")} />']
            rows += [f'<TransferLot {attrs(**common, levelOfDetail="LOT", quantity=-n, cost=-499 * n, openDateTime="2026-10-12")} />'
                     for n in sizes]
            return '<Transfers>' + ''.join(rows) + '</Transfers>'
        common = dict(CONTRACT, accountId='UB', buySell='BUY', openCloseIndicator='C',
                      fxRateToBase='0.95', dateTime='2026-12-22 15:00:00',
                      tradeDate='2026-12-22', reportDate='2026-12-22')
        close = (f"<Trade {attrs(**common, levelOfDetail='EXECUTION', tradeID='T2', transactionID='X2', transactionType='ExchTrade', quantity='3', tradePrice='3', closePrice='3', ibCommission='-1', proceeds='-900', cost='1497', fifoPnlRealized='596')} />"
                 + ''.join(f"<Trade {attrs(**common, levelOfDetail='CLOSED_LOT', quantity=-n, cost=-499 * n, fifoPnlRealized=round(596 * n / 3, 6), openDateTime='2026-10-12 10:00:00')} />"
                           for n in (1, 2)))
        expected = -901 * 0.95
        for sizes in ((2, 1), (1, 2)):
            b = compute(statement('UB', '2026-01-01', '2026-12-31',
                                  f'<Trades>{close}</Trades>' + lots_of(*sizes)))
            self.assertAlmostEqual(zeile_19(b), expected, places=2)

    def test_close_before_transfer_still_warns(self):
        # Ein Rückkauf im November ohne eigenen Verkauf bleibt unbelegt, auch
        # wenn im Dezember ein Short derselben Serie hereinkommt.
        early = buyback('2026-11-20', lot_row=False)
        b = compute(account_b(early))
        self.assertEqual(len(b['audit']['zufluss_unmatched']), 1)
        self.assertEqual(b['audit']['transfer_zufluss_details'], [])

    def test_open_at_year_end_is_evidence_without_premium(self):
        b = compute(account_b())
        lots = b['audit']['open_short_lots']
        self.assertEqual(len(lots), 1)
        self.assertEqual((lots[0]['premium_eur'], lots[0]['transferred'],
                          lots[0]['from_account'], lots[0]['date']),
                         (0.0, True, 'UA', '2026-10-12'))
        self.assertAlmostEqual(zeile_19(b), 0.0, places=2)

    def test_buyback_in_following_year(self):
        b = compute(account_b(), statement(
            'UB', '2027-01-01', '2027-03-31',
            f'<Trades>{buyback("2027-01-15")}</Trades>', year='2027'))
        self.assertEqual(b['tax_year'], 2027)
        self.assertAlmostEqual(b['audit']['transfer_premium_correction_eur'],
                               BOOKED_CORRECTION_EUR, places=2)
        self.assertAlmostEqual(final(b)['zeile_22'], BUYBACK_EUR, places=2)
        self.assertEqual(b['audit']['zufluss_unmatched'], [])
        self.assertEqual(len(b['audit']['option_transfers_in']), 1)
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)

    def test_opening_without_rate_needs_no_rate_notice(self):
        # Verkauf beim abgebenden Konto 2025, kein Kurs dieses Tages im
        # Export: Ohne die Prämie bleibt keine Basis, der Kurs wirkt nicht.
        b = compute(account_b(buyback(open_time='2025-10-13 10:00:00'),
                              open_day='2025-10-13'))
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)
        self.assertEqual(len(b['fx_correction_details']), 1)
        ids = {n['id'] for n in ui_model.collect_notices(b)}
        self.assertFalse(ids & {'tageskurs_kaufkurs_ersatz',
                                'tageskurs_kaufkurs_ezb'})

    def test_close_before_transfer_uses_own_lot(self):
        # Ein Rückkauf vor dem Übertrag kann den übertragenen Lot nicht
        # verbrauchen, obwohl dieser früher eröffnet wurde.
        own_sale = sale('UB').replace('T1', 'T0').replace('X1', 'X0').replace(
            '2026-10-12', '2026-11-02')
        own_close = buyback('2026-11-20').replace('T2', 'T5').replace('X2', 'X5').replace(
            '2026-10-12 10:00:00', '2026-11-02 10:00:00')
        b = compute(account_b(own_sale + own_close))
        self.assertEqual(b['audit']['transfer_zufluss_details'], [])
        self.assertEqual(len(b['audit']['open_short_lots']), 1)
        self.assertTrue(b['audit']['open_short_lots'][0]['transferred'])

    def test_without_lot_rows_closed_lot_gives_opening(self):
        b = compute(account_b(buyback(), lots=0))
        entry = b['audit']['option_transfers_in'][0]
        self.assertEqual((entry['open_date'], entry['open_estimated']),
                         ('2026-10-12', False))
        still_open = compute(account_b(lots=0))['audit']['option_transfers_in'][0]
        self.assertEqual((still_open['open_date'], still_open['open_estimated']),
                         ('2026-12-04', True))
        detail = b['audit']['transfer_zufluss_details'][0]
        self.assertEqual((detail['evidence'], detail['sell_date'],
                          detail['open_estimated']), ('closed_lot', '2026-10-12', False))
        self.assertAlmostEqual(zeile_19(b), -BUYBACK_EUR, places=2)
        ids = {n['id'] for n in ui_model.collect_notices(b)}
        self.assertNotIn('option_transfer_estimated', ids)
        self.assertNotIn('option_transfer_lot_unmatched', ids)

    def test_unmatched_closed_lot_is_review_case(self):
        # Closed Lot mit anderem Eröffnungstag als der Übertrag: Abzug aus dem
        # Übertrag, Prüffall wegen der Tageskurs-Wirkung.
        b = compute(account_b(buyback(open_time='2026-10-13 10:00:00')))
        detail = b['audit']['transfer_zufluss_details'][0]
        self.assertEqual((detail['evidence'], detail['lot_unmatched']),
                         ('transfer_lot', True))
        self.assertAlmostEqual(final(b, tageskurs=False)['zeile_19'],
                               -BUYBACK_EUR, places=2)
        ids = {n['id'] for n in ui_model.collect_notices(b)}
        self.assertIn('option_transfer_lot_unmatched', ids)

    def test_missing_cost_stops_when_closed(self):
        # Weder Übertrag noch Closed Lot belegen die Kostenbasis.
        with self.assertRaises(IncompleteReportError):
            compute(account_b(buyback(lot_row=False), lots=0, cost=''))
        # Eigener Verkauf derselben Serie vor dem Übertrag: Closed Lot nicht
        # eindeutig, ohne Kosten des Übertrags ebenfalls Abbruch.
        own = sale('UB').replace('T1', 'T0').replace('X1', 'X0')
        both = buyback(pnl='396').replace('quantity="1"', 'quantity="2"').replace(
            'proceeds="-300"', 'proceeds="-600"').replace('cost="499"', 'cost="998"')
        both += both.split('/>', 1)[1]  # zweite CLOSED_LOT-Zeile
        with self.assertRaises(IncompleteReportError):
            compute(account_b(own + both, old_format=True))
        # Noch offen: nichts gebucht, kein Abbruch.
        compute(account_b(lots=0, cost=''))

    def test_assignment_is_review_case(self):
        b = compute(account_b(assignment()))
        self.assertEqual(len(b['audit']['option_transfer_assignments']), 1)
        self.assertEqual(b['audit']['transfer_zufluss_details'], [])
        ids = {n['id'] for n in ui_model.collect_notices(b)}
        self.assertIn('option_transfer_assigned', ids)
        # Kein zweiter Prüffall, der ein Vorjahres-XML verlangt.
        self.assertNotIn('stillhalter_unmatched', ids)
        merged = load_merge_report_data()([compute(account_a()), b])
        self.assertEqual(len(merged['audit']['option_transfer_assignments']), 1)
        self.assertIn('option_transfer_assigned',
                      {n['id'] for n in ui_model.collect_notices(merged)})

    def test_source_account_marks_transferred_premium(self):
        detail = compute(account_a())['audit']['zufluss_details'][0]
        self.assertEqual((detail['transferred_quantity'], detail['transferred_to']),
                         (1, 'UB'))

    def test_missing_source_account_is_review_case(self):
        a, b = compute(account_a()), compute(account_b())
        alone = {n['id'] for n in ui_model.collect_notices(b)}
        self.assertIn('option_transfers', alone)
        self.assertIn('option_transfer_source_missing', alone)
        merged = load_merge_report_data()([a, b])
        self.assertEqual(len(merged['audit']['option_transfers_in']), 1)
        both = {n['id'] for n in ui_model.collect_notices(merged)}
        self.assertIn('option_transfers', both)
        self.assertNotIn('option_transfer_source_missing', both)
        self.assertEqual(merged['audit']['account_ids'], ['UA', 'UB'])

    def test_rows_of_other_accounts_are_ignored(self):
        foreign = transfer('UX', 'UA', 'IN').replace('<Transfers>', '').replace(
            '</Transfers>', '')
        xml = account_b().replace('</Transfers>', foreign + '</Transfers>')
        b = compute(xml)
        self.assertEqual(len(b['audit']['open_short_lots']), 1)


class TransferredLong(unittest.TestCase):
    def test_long_basis_from_transfer_lot(self):
        call = dict(CONTRACT, conid='778', symbol='XYZ   270319C00060000',
                    strike='60', putCall='C')
        xml = statement('UB', '2026-01-01', '2026-12-31', '<Trades></Trades>' + transfer(
            'UB', 'UA', 'IN', cost='250', contract=call, position=1,
            open_day='2026-09-01'))
        bases = compute(xml)['audit']['long_option_bases']
        self.assertEqual(len(bases), 1)
        self.assertEqual((bases[0]['conid'], bases[0]['quantity'], bases[0]['date']),
                         ('778', 1.0, '2026-09-01'))
        self.assertAlmostEqual(bases[0]['cost'], 250.0)
        self.assertAlmostEqual(bases[0]['cost_eur'], 250 * 0.88)

    def test_long_arrives_only_with_the_transfer(self):
        # Eigener Kauf im Oktober, Verkauf vor dem Übertrag: er verbraucht den
        # eigenen Lot, nicht den im September eröffneten übertragenen.
        call = dict(CONTRACT, conid='778', symbol='XYZ   270319C00060000',
                    strike='60', putCall='C')
        def trade(tid, side, day, fx, price):
            qty = '1' if side == 'BUY' else '-1'
            money = 100 * float(price)
            return f"""<Trade {attrs(**call, accountId='UB', levelOfDetail='EXECUTION',
                tradeID=tid, transactionID='X' + tid, transactionType='ExchTrade',
                buySell=side, openCloseIndicator='O' if side == 'BUY' else 'C',
                quantity=qty, tradePrice=price, closePrice=price, ibCommission='0',
                proceeds=-money if side == 'BUY' else money,
                cost=money if side == 'BUY' else -money,
                fifoPnlRealized='0', fxRateToBase=fx,
                dateTime=f'{day} 10:00:00', tradeDate=day, reportDate=day)} />"""
        own = (trade('L1', 'BUY', '2026-10-12', '0.9', '2.5')
               + trade('L2', 'SELL', '2026-11-02', '0.9', '2.5'))
        xml = statement('UB', '2026-01-01', '2026-12-31', f'<Trades>{own}</Trades>'
                        + transfer('UB', 'UA', 'IN', cost='250', contract=call,
                                   position=1, open_day='2026-09-01'))
        bases = compute(xml)['audit']['long_option_bases']
        self.assertEqual(len(bases), 1)
        self.assertAlmostEqual(bases[0]['cost_eur'], 250 * 0.88)

    def test_outgoing_long_leaves_the_basis(self):
        call = dict(CONTRACT, conid='778', symbol='XYZ   270319C00060000',
                    strike='60', putCall='C')
        buy = f"""<Trade {attrs(**call, accountId='UA', levelOfDetail='EXECUTION',
            tradeID='L1', transactionID='XL1', transactionType='ExchTrade',
            buySell='BUY', openCloseIndicator='O', quantity='1', tradePrice='2.5',
            closePrice='2.5', ibCommission='0', proceeds='-250', cost='250',
            fifoPnlRealized='0', fxRateToBase='0.88', dateTime='2026-09-01 10:00:00',
            tradeDate='2026-09-01', reportDate='2026-09-01')} />"""
        xml = statement('UA', '2026-01-01', '2026-12-31', f'<Trades>{buy}</Trades>'
                        + transfer('UA', 'UB', 'OUT', cost='250', contract=call,
                                   position=1, open_day='2026-09-01'))
        self.assertEqual(compute(xml)['audit']['long_option_bases'], [])


STOCK = dict(assetCategory='STK', conid='77', symbol='XYZ', currency='USD')


def stock_lot(quantity='100', cost='4800', transactionID='A1', **values):
    return dict(STOCK, levelOfDetail='CLOSED_LOT', quantity=quantity, cost=cost,
                openDateTime='2026-06-19 16:20:00', dateTime='2026-09-01 10:00:00',
                reportDate='2026-09-01', transactionID=transactionID, **values)


def put_assignment(strike='50', transactionID='A1'):
    return dict(accountId='UA', symbol='XYZ', currency='USD', tradePrice=strike,
                transactionID=transactionID)


class TransferredAssignedStock(unittest.TestCase):
    """Aktien aus einer Put-Andienung in Konto UA, nach Übertrag in UB verkauft:
    Das Ergebnis enthält die Prämie noch einmal, gemeldet als Prüffall."""

    def sales(self, lots, assignments, year=2026, account='UB'):
        return _transferred_assignment_sales(lots, assignments, year, account)

    def premium(self, lot, assignment=None):
        sale, = self.sales([lot], [assignment or put_assignment()])
        return sale['premium_raw']

    def test_premium_is_strike_minus_carried_basis(self):
        sale, = self.sales([stock_lot()], [put_assignment()])
        self.assertEqual((sale['account_id'], sale['from_account'],
                          sale['assignment_date'], sale['quantity']),
                         ('UB', 'UA', '2026-06-19', 100))
        self.assertAlmostEqual(sale['premium_raw'], 200.0)

    def test_two_strikes_of_the_same_day_stay_apart(self):
        low, high = self.sales(
            [stock_lot(), stock_lot(cost='5150', transactionID='A2')],
            [put_assignment(), put_assignment('55', 'A2')])
        self.assertAlmostEqual(low['premium_raw'], 200.0)
        self.assertAlmostEqual(high['premium_raw'], 350.0)

    def test_only_the_assigned_purchase_counts(self):
        # Börsenkauf oder eigene Andienung zur selben Zeit, Lot von einem
        # anderen Broker (ohne ID), Short-Lot, Verkauf in einem anderen Jahr.
        for lot in (stock_lot(transactionID='B7'), stock_lot(transactionID=''),
                    stock_lot(quantity='-100', cost='-4800')):
            self.assertEqual(self.sales([lot], [put_assignment()]), [])
        self.assertEqual(self.sales([stock_lot()], [put_assignment()], year=2025), [])
        self.assertEqual(self.sales([stock_lot()], [put_assignment(transactionID='')]),
                         [])

    def test_split_after_the_transfer(self):
        # 4:1 mit neuer conid: die ID des Kaufs bleibt.
        self.assertAlmostEqual(self.premium(
            stock_lot(quantity='400', _split_factor=4.0)), 200.0)

    def test_unclear_amount_is_left_open(self):
        # Split nur beim abgebenden Konto gebucht (vorwärts, auch bei
        # Teilverkauf, und rückwärts), Verhältnis unbelegt, Strike oder
        # Kostenbasis fehlt.
        for lot in (stock_lot(quantity='400'), stock_lot(cost='1200'),
                    stock_lot(quantity='25'), stock_lot(_split_factor=None),
                    stock_lot(cost='')):
            self.assertIsNone(self.premium(lot), lot)
        self.assertIsNone(self.premium(stock_lot(), put_assignment('')))

    def test_extraction_takes_only_put_assignments(self):
        row = dict(STOCK, levelOfDetail='EXECUTION', transactionType='BookTrade',
                   buySell='BUY', openCloseIndicator='O', notes='A', quantity='100',
                   tradePrice='50', dateTime='20260619;162000', transactionID='A1')
        others = [dict(row, notes='Ex'), dict(row, buySell='SELL'),
                  dict(row, transactionType='ExchTrade', notes=''),
                  dict(row, levelOfDetail='CLOSED_LOT'), dict(row, assetCategory='OPT')]
        stmt = ET.fromstring('<FlexStatement accountId="UA"><Trades>' + ''.join(
            f'<Trade {attrs(**r)} />' for r in [row, dict(row, notes='A;P')] + others)
            + '</Trades></FlexStatement>')
        self.assertEqual(extract_put_assignment_purchases(stmt), [put_assignment()] * 2)

    def test_notice_names_account_and_premium(self):
        self.assertIsNone(ui_model._transferred_assignment_notice({}))
        notice = ui_model._transferred_assignment_notice({
            'transferred_assignment_sales': self.sales(
                [stock_lot(cost='3765.5')], [put_assignment()])})
        self.assertEqual((notice['class'], notice['severity']), ('prueffall', 'kritisch'))
        self.assertIn('Put-Andienung im Konto UA', notice['body'])
        self.assertIn('zusammen rund 1.234,50 USD', notice['body'])
        self.assertNotIn('nicht bestimmen', notice['body'])

    def test_merge_keeps_all_accounts_and_unknown_amounts_are_named(self):
        report = compute(account_b())
        other = copy.deepcopy(report)
        report['audit']['transferred_assignment_sales'] = \
            self.sales([stock_lot()], [put_assignment()], account='UB')
        other['audit']['transferred_assignment_sales'] = \
            self.sales([stock_lot()], [put_assignment('')], account='UC')
        merged = load_merge_report_data()([report, other])
        body = ui_model._transferred_assignment_notice(merged['audit'])['body']
        self.assertIn('2 Verkaufsposition(en) (XYZ) im Konto UB, UC', body)
        self.assertIn('rund 200,00 USD (bei 1 Position(en) lässt sich der Betrag '
                      'nicht bestimmen)', body)


class Preview(unittest.TestCase):
    def test_open_transferred_short_is_valued_like_buyback(self):
        b = compute(statement('UB', '2026-01-01', '2026-12-18',
                              '<Trades></Trades>' + transfer('UB', 'UA', 'IN')
                              + open_position()))
        latest = {'open_options': [
            dict(CONTRACT, levelOfDetail='SUMMARY', reportDate='2026-12-18',
                 fxRateToBase='0.94', position='-1', markPrice='3',
                 positionValue='-300', costBasisMoney='-499',
                 fifoPnlUnrealized='199', side='Short'),
            dict(CONTRACT, levelOfDetail='LOT', reportDate='2026-12-18',
                 position='-1', openDateTime='2026-10-12 10:00:00'),
        ], 'from_date': '2026-01-01', 'to_date': '2026-12-18', 'currency': 'EUR',
            'rates': []}
        ctx = tax_preview.build_context({'UB': [latest]}, [b])
        self.assertEqual(ctx['blockers'], [])
        leg = ctx['groups'][0]['legs'][0]
        self.assertEqual(leg['premium'], 0.0)
        self.assertAlmostEqual(leg['delta'], -300 * 0.94, places=2)
        self.assertTrue(any('von UA übertragen' in w for w in ctx['warnings']))
        a = compute(account_a(end='2026-12-18'))
        latest_a = dict(latest, open_options=[])
        ctx = tax_preview.build_context({'UA': [latest_a], 'UB': [latest]}, [a, b])
        self.assertFalse(any('von UA übertragen' in w for w in ctx['warnings']))


if __name__ == '__main__':
    unittest.main(verbosity=2)
