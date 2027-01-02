"""Flex Queries without the trade fields the tax logic needs fail loudly.

Real exports from a reduced Flex Query lacked symbol, underlyingSymbol and
conid on every trade. Assignments could then not be linked to the delivered
stock, and put premiums were taxed twice (as Stillhalterprämie and inside
the stock or fund result) without any error. The same holds for a query
without Transaction ID, Trade Price, Open/Close Indicator or Underlying
Conid. Such exports are rejected before any file is written.
"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from extract_ibkr_data import REQUIRED_OPTION_FIELDS, REQUIRED_TRADE_FIELDS
from tests.helpers import extract

ACCOUNT = '<AccountInformation accountId="U123" currency="EUR" />'
STOCK = ('<Trade levelOfDetail="EXECUTION" assetCategory="STK" '
         'currency="USD" fxRateToBase="0.9" symbol="SYN" conid="1" '
         'transactionID="11" tradePrice="10" '
         'dateTime="2024-03-01 10:00:00" tradeDate="2024-03-01" '
         'buySell="BUY" quantity="10" />')
OPTION = ('<Trade levelOfDetail="EXECUTION" assetCategory="OPT" '
          'currency="USD" fxRateToBase="0.9" symbol="SYN 240315P00010000" '
          'conid="2" underlyingSymbol="SYN" underlyingConid="1" '
          'putCall="P" strike="10" transactionID="12" tradePrice="0.5" '
          'openCloseIndicator="O" cost="-50" '
          'dateTime="2024-03-01 10:00:00" tradeDate="2024-03-01" '
          'buySell="SELL" quantity="-1" />')


def reduced(row, *fields):
    for field in fields:
        row = row.replace(f' {field}="', f' dropped_{field}="')
    return row


def write_xml(tmp, name, trades, from_date='2024-01-01',
              to_date='2024-12-31'):
    path = os.path.join(tmp, name)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse><FlexStatements count="1">
  <FlexStatement accountId="U123" fromDate="{from_date}" toDate="{to_date}">
    {ACCOUNT}<Trades>{trades}</Trades>
  </FlexStatement>
</FlexStatements></FlexQueryResponse>
""")
    return path


class RequiredTradeFields(unittest.TestCase):
    def extract(self, path):
        out = os.path.join(os.path.dirname(path), 'out')
        extract([path], out)
        return out

    def test_reduced_template_is_rejected_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows = (reduced(STOCK, 'symbol', 'conid')
                    + reduced(OPTION, 'symbol', 'conid', 'underlyingSymbol'))
            path = write_xml(tmp, 'x.xml', rows)
            out = os.path.join(tmp, 'out')
            with self.assertRaises(ValueError) as caught:
                extract([path], out)
            message = str(caught.exception)
            for label in ('Symbol', 'Conid', 'Underlying Symbol', 'x.xml'):
                self.assertIn(label, message)
            self.assertEqual(os.listdir(out), [])

    def test_option_rows_need_the_option_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            for field, label in REQUIRED_OPTION_FIELDS.items():
                path = write_xml(tmp, 'x.xml', STOCK + reduced(OPTION, field))
                with self.subTest(field), \
                        self.assertRaisesRegex(ValueError, label):
                    self.extract(path)

    def test_every_row_needs_identity_and_price(self):
        with tempfile.TemporaryDirectory() as tmp:
            for field, label in REQUIRED_TRADE_FIELDS.items():
                path = write_xml(tmp, 'x.xml', reduced(STOCK, field))
                with self.subTest(field), \
                        self.assertRaisesRegex(ValueError, label):
                    self.extract(path)

    def test_stock_only_export_needs_no_underlying_symbol(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = self.extract(write_xml(tmp, 'x.xml', STOCK))
            self.assertTrue(os.path.exists(os.path.join(out, 'trades.csv')))

    def test_a_single_row_without_the_field_is_not_a_reduced_query(self):
        # e.g. a TradeCancel row: the field was selected in the query.
        with tempfile.TemporaryDirectory() as tmp:
            out = self.extract(write_xml(
                tmp, 'x.xml', STOCK + reduced(STOCK, 'conid') + OPTION))
            self.assertTrue(os.path.exists(os.path.join(out, 'trades.csv')))

    def test_one_option_row_without_price_or_indicator_stops(self):
        # Its premium would drop out of the result without any notice.
        with tempfile.TemporaryDirectory() as tmp:
            for field in ('tradePrice', 'openCloseIndicator'):
                path = write_xml(tmp, 'x.xml', OPTION + reduced(OPTION, field))
                with self.subTest(field), self.assertRaisesRegex(
                        ValueError, 'bei 1 von 2 Optionszeilen'):
                    self.extract(path)

    def test_message_mentions_premiums_only_with_options(self):
        with tempfile.TemporaryDirectory() as tmp:
            for rows, expected in ((STOCK, False), (STOCK + OPTION, True)):
                path = write_xml(tmp, 'x.xml', rows.replace(' symbol=', ' x='))
                with self.assertRaises(ValueError) as caught:
                    self.extract(path)
                self.assertEqual('Optionsprämien' in str(caught.exception), expected)

    def test_quarterly_merge_rejects_a_reduced_quarter(self):
        with tempfile.TemporaryDirectory() as tmp:
            q1 = write_xml(tmp, 'q1.xml', STOCK, to_date='2024-03-31')
            q2 = write_xml(tmp, 'q2.xml', reduced(STOCK, 'symbol', 'conid'),
                           from_date='2024-04-01', to_date='2024-06-30')
            with self.assertRaisesRegex(ValueError, 'q2.xml'):
                extract([q1, q2], os.path.join(tmp, 'out'))

    def test_reduced_history_file_is_rejected_not_logged(self):
        # The history loop only logged its errors; a reduced prior-year
        # export used to corrupt cross-year Stillhalter matching silently.
        with tempfile.TemporaryDirectory() as tmp:
            main = write_xml(tmp, 'main.xml', STOCK.replace('2024', '2025'),
                             '2025-01-01', '2025-12-31')
            history = write_xml(tmp, 'history.xml', reduced(
                OPTION, 'symbol', 'conid', 'underlyingSymbol'))
            with self.assertRaisesRegex(ValueError, 'history.xml'):
                extract([main, history], os.path.join(tmp, 'out'))
