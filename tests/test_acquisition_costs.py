"""Missing cost warnings, purchase-lot matching and recomputation."""

import contextlib
import io
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from acquisition_costs import (
    PurchaseGroup, _transfer_cases, matching_case, purchase_lot, read_csv, write_csv,
)
from calculate_tax_report import calculate_tax
from extract_ibkr_data import extract_fx_multi_xml, extract_quarterly_xmls, parse_ibkr_xml
from ui_model import build_final_values, collect_notices, default_toggles


def statement(body, start='2025-01-01', end='2025-12-31', account='U_TEST'):
    return f'''<FlexQueryResponse><FlexStatements><FlexStatement
        fromDate="{start}" toDate="{end}" accountId="{account}">
        <AccountInformation accountId="{account}" currency="EUR"/>
        {body}</FlexStatement></FlexStatements></FlexQueryResponse>'''


def sale(currency='EUR', lot_cost=None, net_cash='150000'):
    cost_attr = '' if lot_cost is None else f'cost="{lot_cost}"'
    rate = '1' if currency == 'EUR' else '.9'
    common = f'''assetCategory="STK" subCategory="COMMON" symbol="TEST"
        conid="12345" isin="TEST12345678" buySell="SELL" currency="{currency}"
        reportDate="2025-06-02" tradeDate="2025-06-02" dateTime="2025-06-02 12:00:00"
        transactionType="ExchTrade" fxRateToBase="{rate}" fifoPnlRealized="150000"'''
    return f'''<Trades><Trade {common} tradeID="trade1" transactionID="close1"
        levelOfDetail="EXECUTION" openCloseIndicator="C" netCash="{net_cash}"
        quantity="-2500" proceeds="150000" tradePrice="60"/>
        <Lot {common} {cost_attr} levelOfDetail="CLOSED_LOT" quantity="2500"
        openDateTime="2025-01-02 12:00:00"/></Trades>'''


def inbound(currency='EUR', confirmed=False):
    cost = '110000' if confirmed else ''
    return f'''<Transfers><Transfer assetCategory="STK" symbol="TEST" conid="12345"
        date="2025-01-02" direction="IN" currency="{currency}" quantity="2500"
        levelOfDetail="TRANSFER" transactionID="incoming1"/>
        <TransferLot assetCategory="STK" symbol="TEST" conid="12345"
        date="2025-01-02" direction="IN" currency="{currency}" quantity="2500"
        levelOfDetail="LOT" transactionID="lot1" openDateTime="2024-12-20" cost="{cost}"/>
        </Transfers>'''


PURCHASES = (
    purchase_lot('2024-12-20', '1000', '50000'),
    purchase_lot('2024-12-23', '1500', '60000'),
)


def from_xml(body, entries=None):
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
        path = Path(tmp) / 'statement.xml'
        path.write_text(statement(body), encoding='utf-8')
        parse_ibkr_xml(path, tmp)
        return calculate_tax(tmp, acquisition_entries=entries)


class AcquisitionCosts(unittest.TestCase):
    def test_missing_transfer_section_is_distinct_from_an_empty_section(self):
        body = sale(lot_cost='125000')
        missing = from_xml(body)
        notice = next(n for n in collect_notices(missing)
                      if n['id'] == 'transfers_section_missing')
        self.assertEqual(notice['severity'], 'normal')
        self.assertEqual(notice['data'], [{'account_id': 'U_TEST'}])
        self.assertFalse(missing['audit']['acquisition_costs']['missing'])

        empty = from_xml(body + '<Transfers/>')
        self.assertNotIn('transfers_section_missing',
                         {n['id'] for n in collect_notices(empty)})

    def test_missing_transfer_section_in_quarter_or_history_is_reported(self):
        for extract, year, end in (
            (extract_quarterly_xmls, 2025, '2025-03-31'),
            (extract_fx_multi_xml, 2024, '2024-12-31'),
        ):
            with self.subTest(extract=extract.__name__), tempfile.TemporaryDirectory() as tmp, \
                    contextlib.redirect_stdout(io.StringIO()):
                path = Path(tmp)
                earlier = path / 'earlier.xml'
                current = path / 'current.xml'
                earlier.write_text(statement('', start=f'{year}-01-01', end=end),
                                   encoding='utf-8')
                current.write_text(statement(sale(lot_cost='125000') + '<Transfers/>',
                                             start='2025-04-01'), encoding='utf-8')
                extract([earlier, current], path)
                report = calculate_tax(path)
                self.assertIn('transfers_section_missing',
                              {n['id'] for n in collect_notices(report)})

    def test_missing_cost_is_critical_in_every_currency_but_zero_is_distinct(self):
        for currency in ('EUR', 'USD'):
            with self.subTest(currency=currency):
                report = from_xml(sale(currency))
                notice = next(n for n in collect_notices(report)
                              if n['id'] == 'acquisition_costs_missing')
                self.assertEqual(notice['severity'], 'kritisch')
                self.assertEqual(notice['data'][0]['currency'], currency)
                self.assertTrue(build_final_values(report, default_toggles())['acquisition_incomplete'])
                self.assertEqual(report['fx_correction_details'], [])
                zero = from_xml(sale(currency, lot_cost='0'))
                self.assertFalse(zero['audit']['acquisition_costs']['missing'])

    def test_rebuild_eur_sale_from_two_confirmed_lots(self):
        report = from_xml(sale())
        case = report['audit']['acquisition_costs']['cases'][0]
        updated = from_xml(sale(), {case['id']: PURCHASES})
        self.assertAlmostEqual(updated['stocks_gain_eur'], 40000)
        audit = updated['audit']['acquisition_costs']
        self.assertEqual(audit['missing'], [])
        self.assertEqual(audit['adjustments'][0]['adjusted_cost'], 110000)
        self.assertEqual(audit['cases'][0]['id'], case['id'])

    def test_transfer_csv_corrects_usd_sale_with_both_acquisition_rates(self):
        rates = '''<ConversionRates>
          <ConversionRate fromCurrency="USD" toCurrency="EUR" reportDate="2024-12-20" rate=".8"/>
          <ConversionRate fromCurrency="USD" toCurrency="EUR" reportDate="2024-12-23" rate=".85"/>
          <ConversionRate fromCurrency="USD" toCurrency="EUR" reportDate="2025-06-02" rate=".9"/>
        </ConversionRates>'''
        body = sale('USD') + inbound('USD') + rates
        report = from_xml(body)
        basis = report['audit']['acquisition_costs']
        self.assertEqual(len(basis['transfer_missing']), 1)
        entry = PurchaseGroup('native-transfer-id', 'TEST', 'USD', Decimal(2500), PURCHASES)
        self.assertEqual(read_csv(write_csv([entry]).encode()), [entry])
        target = matching_case(entry, basis['cases'])
        self.assertEqual(target, basis['transfer_missing'][0]['id'])
        exported = PurchaseGroup(target, 'TEST', 'USD', Decimal(2500), PURCHASES)
        self.assertEqual(matching_case(exported, basis['cases']), target)
        updated = from_xml(body, {target: entry.lots})
        audit = updated['audit']['acquisition_costs']
        self.assertFalse(audit['transfer_missing'])
        self.assertFalse(audit['missing'])
        self.assertAlmostEqual(updated['stocks_gain_eur'], 36000)
        self.assertAlmostEqual(updated['fx_correction_total'], 8000)
        self.assertEqual({lot['fx_open_date'] for lot in updated['fx_correction_details']},
                         {part.day for part in PURCHASES})

    def test_incomplete_or_unproven_correction_keeps_warning(self):
        body = sale(currency='CHF', net_cash='')
        case = from_xml(body)['audit']['acquisition_costs']['cases'][0]
        for parts in (PURCHASES[:1], PURCHASES):
            with self.subTest(parts=len(parts)):
                updated = from_xml(body, {case['id']: parts})
                audit = updated['audit']['acquisition_costs']
                self.assertTrue(audit['missing'])
                self.assertFalse(audit['adjustments'])
                self.assertTrue(build_final_values(updated, default_toggles())['acquisition_incomplete'])

    def test_explicit_transfer_basis_can_replace_brokers_reported_basis(self):
        body = sale(lot_cost='125000') + inbound(confirmed=True)
        original = from_xml(body)
        basis = original['audit']['acquisition_costs']
        self.assertFalse(basis['missing'])
        self.assertFalse(basis['transfer_missing'])
        target = basis['cases'][0]['id']
        updated = from_xml(body, {target: PURCHASES})
        self.assertEqual(len(updated['audit']['acquisition_costs']['adjustments']), 1)
        self.assertAlmostEqual(updated['stocks_gain_eur'], 40000)

    def test_partial_sale_with_ambiguous_acquisition_lots_needs_review(self):
        # Two different prices on the original opening date. With only
        # a partial sale, neither amount is safe to use automatically.
        partial = (sale(lot_cost='0').replace('quantity="-2500"', 'quantity="-1000"')
                   .replace('quantity="2500"', 'quantity="1000"')
                   .replace('2025-01-02 12:00:00', '2024-12-20 12:00:00'))
        body = partial + inbound()
        target = from_xml(body)['audit']['acquisition_costs']['cases'][0]['id']
        lots = (PURCHASES[0], purchase_lot('2024-12-20', '1500', '60000'))
        updated = from_xml(body, {target: lots})
        audit = updated['audit']['acquisition_costs']
        self.assertEqual(len(audit['missing']), 1)
        self.assertFalse(audit['adjustments'])

    def test_csv_refuses_ambiguous_match_and_incomplete_groups(self):
        case = from_xml(inbound())['audit']['acquisition_costs']['cases'][0]
        group = PurchaseGroup('external', 'TEST', 'EUR', Decimal(2500), PURCHASES)
        self.assertIsNone(matching_case(group, [case, dict(case, id='other')]))
        invalid = PurchaseGroup('external', 'TEST', 'EUR', Decimal(2500), PURCHASES[:1])
        with self.assertRaisesRegex(ValueError, 'Summary-Stückzahl'):
            read_csv(write_csv([invalid]).encode())

    def test_listing_suffix_requires_matching_broker_lot_quantities_and_dates(self):
        case = from_xml(inbound(confirmed=True))['audit']['acquisition_costs']['cases'][0]
        group = PurchaseGroup('external', 'TEST.F', 'EUR', Decimal(2500), case['broker_lots'])
        self.assertEqual(matching_case(group, [case]), case['id'])
        self.assertIsNone(matching_case(group, [dict(case, broker_lots=())]))
        self.assertIsNone(matching_case(group, [case, dict(case, id='other')]))
        wrong_dates = PurchaseGroup('external', 'TEST.F', 'EUR', Decimal(2500), PURCHASES)
        self.assertIsNone(matching_case(wrong_dates, [case]))

    def test_internal_conversion_collapses_offsets_and_preserves_original_lots(self):
        def transfer(symbol, date, qty, *, internal=True, cost='1000', lot=False):
            return dict(
                type='INTERDEPOT' if internal else 'FOP', direction='IN',
                assetCategory='STK', isin='TEST12345678', symbol=symbol,
                conid='1' if symbol == 'TEST' else '2',
                currency='EUR' if symbol == 'TEST' else 'USD',
                date=date, dateTime=date, quantity=qty, cost=cost,
                levelOfDetail='LOT' if lot else 'TRANSFER',
                openDateTime='2024-12-20' if lot else '',
            )

        source = [transfer('TEST', '2025-01-02', '10', internal=False),
                  transfer('TEST', '2025-01-02', '10', internal=False, lot=True)]
        offsets = [transfer(symbol, '2025-04-04', qty, cost='0')
                   for symbol in ('TEST', 'TESTUSD') for qty in ('10', '-10')]
        conversion = [transfer('TEST', '2025-04-05', '-10'),
                      transfer('TEST', '2025-04-05', '10', lot=True),
                      transfer('TESTUSD', '2025-04-05', '10', cost='1200'),
                      transfer('TESTUSD', '2025-04-05', '10', cost='1200', lot=True)]
        original, converted = _transfer_cases(source + offsets + conversion, 'U_TEST', 2025)
        self.assertEqual(original['symbol'], 'TEST')
        self.assertEqual(converted['converted_from'], {'symbol': 'TEST', 'currency': 'EUR'})
        self.assertEqual(converted['broker_lots'][0].day, original['broker_lots'][0].day)
        self.assertEqual(converted['broker_lots'][0].total_cost, Decimal(1200))
        # Without propagated lot evidence, the transfer remains editable.
        conversion[-1]['openDateTime'] = '2025-01-02'
        unmatched = _transfer_cases(source + offsets + conversion, 'U_TEST', 2025)[-1]
        self.assertNotIn('converted_from', unmatched)

    def test_converted_listing_keeps_the_original_eur_cost(self):
        # Bought for EUR 1,000, moved in as EUR listing, converted to the USD
        # listing (IBKR restates USD 1,200) and sold for USD 1,500.
        def move(conid, symbol, currency, date, qty, cost, kind, opened=''):
            tag, level = ('TransferLot', 'LOT') if opened else ('Transfer', 'TRANSFER')
            return (f'<{tag} levelOfDetail="{level}" type="{kind}" direction="IN" '
                    f'assetCategory="STK" symbol="{symbol}" conid="{conid}" '
                    f'isin="TEST12345678" currency="{currency}" date="{date}" '
                    f'dateTime="{date}" quantity="{qty}" cost="{cost}" '
                    f'openDateTime="{opened}" transactionID="{conid}{date}{level}"/>')

        eur, usd, bought = ('1', 'TEST', 'EUR'), ('2', 'TESTUSD', 'USD'), '2024-12-20'
        moves = ''.join((
            move(*eur, '2025-01-02', '10', '1000', 'FOP'),
            move(*eur, '2025-01-02', '10', '1000', 'FOP', bought),
            move(*eur, '2025-04-05', '-10', '1000', 'INTERDEPOT'),
            move(*eur, '2025-04-05', '10', '1000', 'INTERDEPOT', bought),
            move(*usd, '2025-04-05', '10', '1200', 'INTERDEPOT'),
            move(*usd, '2025-04-05', '10', '1200', 'INTERDEPOT', bought)))
        common = ('assetCategory="STK" symbol="TESTUSD" conid="2" isin="TEST12345678" '
                  'currency="USD" fxRateToBase=".9" dateTime="2025-06-02 10:00:00" '
                  'tradeDate="2025-06-02" reportDate="2025-06-02" buySell="SELL" '
                  'openCloseIndicator="C" fifoPnlRealized="300" ')
        body = (f'<Trades><Trade levelOfDetail="EXECUTION" transactionType="ExchTrade" '
                f'transactionID="9" quantity="-10" netCash="1500" cost="-1200" {common}/>'
                f'<Lot levelOfDetail="CLOSED_LOT" quantity="10" cost="1200" '
                f'openDateTime="{bought}" {common}/></Trades>'
                f'<Transfers>{moves}</Transfers><ConversionRates>'
                f'<ConversionRate fromCurrency="USD" toCurrency="EUR" reportDate="{bought}" rate=".8"/>'
                '<ConversionRate fromCurrency="USD" toCurrency="EUR" reportDate="2025-06-02" rate=".9"/>'
                '</ConversionRates>')

        def gain(report):
            return build_final_values(report, default_toggles())['topf_1']

        report = from_xml(body)
        self.assertAlmostEqual(gain(report), 1500 * .9 - 1000, places=4)
        # The CSV belongs to the EUR transfer and must reach the USD sale.
        original = next(case for case in report['audit']['acquisition_costs']['cases']
                        if case['symbol'] == 'TEST')
        updated = from_xml(body, {original['id']: (purchase_lot(bought, '10', '1100'),)})
        self.assertAlmostEqual(gain(updated), 1500 * .9 - 1100, places=4)
        self.assertFalse(updated['audit']['acquisition_costs']['missing'])

    def test_transfers_survive_history_and_quarterly_extraction(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            path = Path(tmp)
            transfer = path / 'transfer.xml'
            close = path / 'close.xml'
            transfer.write_text(statement(inbound(), end='2025-03-31'), encoding='utf-8')
            close.write_text(statement(sale(), start='2025-04-01'), encoding='utf-8')
            extract_quarterly_xmls([transfer, close], path)
            self.assertTrue((path / 'position_transfers.csv').is_file())
            transfer.write_text(statement(inbound().replace('2025-01-02', '2024-12-31'),
                                          start='2024-01-01', end='2024-12-31'), encoding='utf-8')
            extract_fx_multi_xml([transfer, close], path)
            self.assertEqual(len(calculate_tax(path)['audit']['acquisition_costs']['transfer_missing']), 1)


if __name__ == '__main__':
    unittest.main()
