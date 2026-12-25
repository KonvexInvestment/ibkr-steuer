"""Synthetic partial-year reports and replay of the exact simulated closes."""

import os
import sys
import re
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as core
import ui_model
from tests.test_app_ui import all_markdown, assert_no_exception, make_dataset, run_app
from tests.test_tax_preview import END, box, butterfly, option, sample_xml


def sample(rows=(), start='2026-01-02', **kw):
    return ET.fromstring(sample_xml(rows, start=start, **kw))


def income(x, amt, wht=0, sym='AAPL'):
    s = x.find('.//FlexStatement')
    funds = s.find('StmtFunds')
    for code, desc, amount in [('DIV', 'Cash Dividend', amt),
                               ('FRTAX', 'Withholding Tax', wht)]:
        if amount:
            ET.SubElement(
                funds, 'StatementOfFundsLine', accountId='DEMO', currency='EUR',
                fxRateToBase='1', assetCategory='STK', symbol=sym,
                isin='US0378331005' if sym == 'AAPL' else 'CH0012005267',
                reportDate='2026-05-15', date='2026-05-15', activityCode=code,
                activityDescription=sym + ' ' + desc, amount=str(amount),
                transactionID='f' + str(len(funds)), levelOfDetail='BaseCurrency',
            )
    return x


def app(x, *history, csv=None, nav='preview'):
    data = make_dataset([(f'test{i}.xml', ET.tostring(item, encoding='unicode'))
                         for i, item in enumerate([*history, x])], csv=csv)
    at = run_app(data, nav=nav)
    assert_no_exception(at, 'synthetic')
    return at


def balance(at):
    """Ersten Reststeuerbetrag aus dem gerenderten HTML lesen."""
    plain = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', all_markdown(at)))
    m = re.search(r'Reststeuer am Stichtag · geschätzt ([\d.,-]+) €', plain)
    return float(m[1].replace('.', '').replace(',', '.')) if m else None


def usd_account(quote_at_open):
    x = sample(box())
    for item in x.iter():
        if item.get('currency') == 'EUR':
            item.set('currency', 'USD')
    rates = ET.SubElement(x.find('.//FlexStatement'), 'ConversionRates')
    if quote_at_open:
        ET.SubElement(rates, 'ConversionRate', reportDate='2026-01-02',
                      fromCurrency='USD', toCurrency='EUR', rate='0.8')
    ET.SubElement(rates, 'ConversionRate', reportDate=END, fromCurrency='USD',
                  toCurrency='EUR', rate='0.95')
    return x


def prior_gain(end):
    x = sample(start='2025-12-01', end=end)
    attrs = dict(accountId='DEMO', assetCategory='STK', subCategory='COMMON',
                 symbol='AAPL', description='APPLE', conid='123',
                 isin='US0378331005', currency='EUR')
    for tid, day, qty, px, pnl, side in [
        ('001', '2025-12-03', 100, '100', '0', 'BUY'),
        ('002', '2025-12-04', -100, '200', '10000', 'SELL'),
    ]:
        ET.SubElement(
            x.find('.//Trades'), 'Trade', attrs, tradeID=tid,
            transactionID=tid, tradeDate=day,
            reportDate=day, dateTime=day + ' 10:00:00', buySell=side,
            openCloseIndicator='O' if side == 'BUY' else 'C', quantity=str(qty),
            tradePrice=px, proceeds=str(-qty * int(px)), cost=str(qty * 100),
            fifoPnlRealized=pnl, fxRateToBase='1', ibCommission='0',
            levelOfDetail='EXECUTION', transactionType='ExchTrade', multiplier='1',
        )
    sec = ET.SubElement(x.find('.//FlexStatement'), 'FIFOPerformanceSummaryInBase')
    ET.SubElement(sec, 'FIFOPerformanceSummaryUnderlying', attrs,
                  realizedSTProfit='10000', realizedSTLoss='0',
                  realizedLTProfit='0', realizedLTLoss='0')
    return x


def long_box(currency="USD", buy_fx=0.8, close_fx=0.95):
    rows = [
        option(1, 100, 'C', 1, 51, 5050),
        option(2, 100, 'P', -1, 2, -200),
        option(3, 200, 'C', -1, 1, -100),
        option(4, 200, 'P', 1, 51, 5050),
    ]
    for row in rows:
        row.update(currency=currency, fxRateToBase=str(close_fx))
    x = income(sample(rows), 2000)
    for t, r in zip(x.iter("Trade"), rows):
        cost = int(r['costBasisMoney'])
        t.attrib.update(fxRateToBase=str(buy_fx), transactionID=t.get('tradeID'),
                        cost=str(cost), proceeds=str(-cost))
    if currency != "EUR":
        rates = ET.SubElement(x.find('.//FlexStatement'), 'ConversionRates')
        for day, rate in [('2026-01-02', buy_fx), (END, close_fx)]:
            ET.SubElement(rates, 'ConversionRate', reportDate=day,
                          fromCurrency=currency, toCurrency='EUR', rate=str(rate))
    return x


def close_all(x):
    trades = x.find('.//Trades')
    positions = x.find('.//OpenPositions')
    for t, pos in zip(list(trades), positions):
        qty = int(pos.get('position'))
        tid = str(100 + int(t.get('tradeID')))
        attrs = dict(t.attrib, tradeID=tid, transactionID=tid, tradeDate=END,
                     reportDate=END, dateTime=END+' 15:00:00',
                     buySell='BUY' if qty < 0 else 'SELL', quantity=str(-qty),
                     openCloseIndicator='C', tradePrice=pos.get('markPrice'),
                     fxRateToBase=pos.get('fxRateToBase'),
                     cost=str(-int(pos.get('costBasisMoney'))),
                     proceeds=pos.get('positionValue'),
                     fifoPnlRealized=pos.get('fifoPnlUnrealized'))
        ET.SubElement(trades, 'Trade', attrs)
        lot = dict(attrs, transactionID=t.get('transactionID'),
                   cost=pos.get('costBasisMoney'), quantity=str(qty),
                   openDateTime=t.get('dateTime'), levelOfDetail='CLOSED_LOT')
        for k in ['tradeID', 'tradePrice', 'transactionType', 'proceeds',
                  'openCloseIndicator', 'tradeDate']:
            del lot[k]
        ET.SubElement(trades, 'Trade', lot)
    positions.clear()
    return x


def select_group(at, index):
    """Year-end checkbox for a candidate, otherwise the group multiselect."""
    box = [c for c in at.checkbox
           if (c.key or '').startswith(f'_ui_preview_close_{index}_')]
    if box:
        box[0].check().run()
    else:
        at.multiselect[0].select(index).run()


class PreviewRegressions(unittest.TestCase):
    def assert_replay(self, x, expected_open, expected_closed):
        at = app(x)
        self.assertEqual(balance(at), expected_open)
        actual = balance(app(close_all(x)))
        self.assertEqual(actual, expected_closed)
        select_group(at, 0)
        assert_no_exception(at, 'Glattstellung')
        m = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', all_markdown(at)))
        value = re.search(r'Reststeuer danach ([\d.,-]+) €', m)
        self.assertIsNotNone(value)
        self.assertEqual(float(value[1].replace('.', '').replace(',', '.')), actual)

    def test_control_eur_box(self):
        self.assert_replay(long_box('EUR', 1, 1), 606.62, 553.87)

    def test_usd_box(self):
        self.assert_replay(long_box(), 590.80, 940.26)

    def test_december_box_uses_historical_long_basis(self):
        x = long_box()
        for row in [*x.iter('Trade'), *x.iter('OpenPosition')]:
            row.set('expiry', '2026-12-18')
        at = app(x)
        pending, = at.session_state['snapshot']['payload']['preview']['pending']
        self.assertAlmostEqual(pending['settlement'], 10000 * .95 - 10100 * .8)

    def test_usd_rate_coverage(self):
        self.assertEqual(balance(app(usd_account(True))), 2152.20)
        # 02.01. without an IBKR quote: the seven-day rule reaches the
        # embedded ECB rate of 31.12. of the previous year.
        self.assertIn('snapshot', app(usd_account(False)).session_state)
        x = usd_account(True)
        for t in x.iter('Trade'):
            t.attrib.update(tradeDate='2026-03-16', reportDate='2026-03-16',
                            dateTime='2026-03-16 12:00:00')
        missing = app(x)
        self.assertNotIn('snapshot', missing.session_state)
        self.assertIn('Kein USD/EUR-Kurs', all_markdown(missing))

    def test_usd_account_fx_gap_in_preview_and_exports(self):
        # USD base: the FX section stays open (Issue #123). The preview keeps
        # its estimate with a caution; exports are marked provisional.
        at = app(usd_account(True), nav='overview')
        markdown = all_markdown(at)
        self.assertEqual(balance(at), 2152.20)
        self.assertIn('FX ungeklärt (Konto DEMO): Das Fremdwährungsergebnis', markdown)
        at.session_state['nav'] = 'export'
        at.run()
        assert_no_exception(at, 'USD-Export')
        exports = at.session_state['export_cache']
        self.assertIn('Kontobasiswährung USD, Steuerjahr 2026', exports['txt'])
        self.assertNotIn('functionalCurrency=', exports['txt'])
        import io
        from openpyxl import load_workbook
        wb = load_workbook(io.BytesIO(exports['xlsx']))
        self.assertEqual(wb.active.title, 'FX-Prüfhinweis')
        topf_2 = [row for ws in wb.worksheets for row in ws.values
                  if row and row[0] == 'Topf 2' and len(row) > 1
                  and str(row[1]).endswith('Wert')]
        self.assertEqual([row[1] for row in topf_2], ['Vorläufiger Wert'])
        self.assertIn('FX-Sektion betroffener Konten fehlt', topf_2[0][3])

    def test_missing_opening_price(self):
        x = sample(box())
        del x.find('.//Trade').attrib['tradePrice']
        at = app(x, nav='overview')
        self.assertIn('fehlt bei 1 von', all_markdown(at))
        self.assertIn('Trade Price', all_markdown(at))
        self.assertNotIn('snapshot', at.session_state)

    def test_missing_opening_fx(self):
        x = long_box()
        for t in x.iter('Trade'):
            del t.attrib['fxRateToBase']
        # Umrechnung ist aus den vorhandenen Conversion Rates möglich.
        self.assertEqual(balance(app(x)), 590.80)
        x.find('.//ConversionRates').clear()
        self.assertIn('ohne Wechselkurs', all_markdown(app(x)))

    def test_fragment(self):
        for field in ('expiry', 'underlyingSymbol', 'symbol', 'assetCategory'):
            with self.subTest(field=field):
                x = sample(box())
                del x.find('.//OpenPosition').attrib[field]
                at = app(x)
                self.assertIn('Bestand unvollständig', all_markdown(at))
                self.assertFalse(at.multiselect)
                self.assertNotIn('Vor dem Jahreswechsel schließen', all_markdown(at))

    def test_fragment_december(self):
        x = sample(box('2026-12-18') + butterfly())
        del x.find('.//OpenPosition').attrib['expiry']
        at = app(x)
        self.assertIn('Mögliche Index-Box', all_markdown(at))
        self.assertNotIn('Vor dem Jahreswechsel schließen', all_markdown(at))
        self.assertEqual(len(at.multiselect[0].options), 1)
        self.assertIn('Butterfly', at.multiselect[0].options[0])

    def test_prior_year_opening_balances_only(self):
        # Zeitraum ab 31.12. des Vorjahres mit dort nur Anfangssalden.
        x = sample(box())
        statement = x.find('.//FlexStatement')
        statement.set('fromDate', '2025-12-31')
        ET.SubElement(statement.find('StmtFunds'), 'StatementOfFundsLine',
                      accountId='DEMO', currency='EUR', levelOfDetail='BaseCurrency',
                      activityCode='', activityDescription='Starting Balance',
                      amount='0', balance='5000', reportDate='2025-12-31',
                      date='2025-12-31')
        at = app(x)
        self.assertNotIn('mehrere Kalenderjahre', all_markdown(at))
        self.assertEqual(balance(at), balance(app(sample(box()))))

    def test_prior_year(self):
        split = balance(app(sample(), prior_gain('2025-12-31')))
        self.assertEqual(split, 0)
        self.assertIn('mehrere Kalenderjahre', all_markdown(app(prior_gain(END))))

    def test_foreign_withholding(self):
        x = income(income(sample(), 900), 100, -35, 'NOVN')
        at = app(x)
        self.assertEqual(balance(at), 237.37)  # höchstens 25 EUR auf 100 EUR
        self.assertIn('25,00 € der geschätzten Anrechnung',
                      ' '.join(c.value for c in at.caption))
        snapshot = at.session_state['snapshot']['payload']
        self.assertEqual(snapshot['merged']['zeile_41_withholding_tax_eur'], 35)
        self.assertEqual(balance(app(income(sample(), 100, -15))), 10.55)

    def test_unrelated_csv(self):
        def csv_entry(period, account):
            raw = (f'Kontoinformationen,Data,Konto,{account}\n'
                   f'Kontoauszug,Data,Zeitraum,"{period}"\n'
                   'Übersicht  zur realisierten und unrealisierten Performance,Data,'
                   'Devisen,USD,0,10000,0,0,0,10000\n').encode()
            return dict(name='report.csv', kind='csv', data=raw,
                        digest=ui_model.file_digest(raw))

        period = '2. Januar 2026 - 30. November 2026'
        self.assertEqual(balance(app(sample(box()))), 2690.25)
        for dates, account in [('1. Januar 2025 - 31. Dezember 2025', 'DEMO'),
                               (period, 'OTHER'), ('', 'DEMO'), (period, '')]:
            at = app(sample(box()), csv=csv_entry(dates, account))
            self.assertIn('passende CSV', all_markdown(at))
            self.assertNotIn('snapshot', at.session_state)
        for dates in [period, 'January 2, 2026 - November 30, 2026']:
            self.assertEqual(balance(app(sample(box()), csv=csv_entry(dates, 'DEMO'))),
                             5327.75)

    def test_long_fifo_multiple_lots_partial_close(self):
        def trade(day, qty, price, rate, side='BUY', indicator='O'):
            return dict(assetCategory='OPT', currency='USD', conid='1',
                        transactionType='ExchTrade', tradeDate=day,
                        quantity=str(qty), multiplier='100', tradePrice=str(price),
                        fxRateToBase=str(rate), openCloseIndicator=indicator, buySell=side)

        fills = [trade('2025-12-01', 2, 5, .8), trade('2026-02-02', 2, 6, .9),
                 trade('2026-02-04', -1, 5, .9, 'SELL', 'C')]
        basis, = core._open_long_option_bases(list(reversed(fills)), 'EUR', {}, {})
        self.assertEqual(basis['quantity'], 3)
        self.assertEqual(basis['cost'], 1700)
        self.assertEqual(basis['cost_eur'], 1480)

    def test_incomplete_long_history_excludes_group(self):
        x = long_box()
        trades = x.find('.//Trades')
        trades.remove(trades[0])
        at = app(x)
        self.assertIn('Kaufkosten oder Kaufkurs', all_markdown(at))
        self.assertFalse(at.multiselect)
        self.assertEqual(balance(at), 590.80)

    def test_unknown_short_warns_and_flags_export(self):
        # No opening in an export from the start of the year: prior year.
        at = app(sample(box(), trades=False))
        self.assertIsNotNone(balance(at))
        self.assertNotIn('Schätzung mit', all_markdown(at))
        self.assertIn('2 Short-Position(en) vor 2026 eröffnet', all_markdown(at))
        # A LOT opened this year without its sale stays a caution.
        dated = dict(box()[0], levelOfDetail='LOT', openDateTime='2026-03-02 10:00:00')
        at = app(sample(box() + [dated], trades=False))
        self.assertIsNotNone(balance(at))
        self.assertIn('Schätzung mit', all_markdown(at))
        self.assertIn('Eröffnungsverkauf nicht belegt', all_markdown(at))
        at.session_state['nav'] = 'export'
        at.run()
        txt = at.session_state['export_cache']['txt']
        self.assertIn('Eröffnungsverkauf nicht belegt', txt)
        self.assertIn('vor 2026 eröffnet', txt)

    def test_missing_funds_section_reaches_estimate_and_txt(self):
        title = 'Dividenden, Zinsen und Quellensteuer fehlen im Export'
        x = sample(box())
        self.assertNotIn(title, all_markdown(app(x)))
        statement = x.find('.//FlexStatement')
        statement.remove(statement.find('StmtFunds'))
        at = app(x)
        self.assertIn('Schätzung mit', all_markdown(at))
        self.assertIn(title, all_markdown(at))
        at.session_state['nav'] = 'export'
        at.run()
        self.assertIn(title, at.session_state['export_cache']['txt'])

    def test_confirmed_fund_reaches_estimate(self):
        # 10.000 Dividende, 6.000 Fondsverlust: ohne Fondsart 25 % + Soli auf
        # 10.000, bestätigt auf 10.000 - 6.000 * (1 - Teilfreistellung).
        isin = 'XX0000000001'
        x = income(sample(), 10000)
        for tid, day, qty, px, pnl, side in [
            ('901', '2026-02-03', 1000, 20, 0, 'BUY'),
            ('902', '2026-06-10', -1000, 14, -6000, 'SELL'),
        ]:
            ET.SubElement(
                x.find('.//Trades'), 'Trade', accountId='DEMO',
                assetCategory='STK', subCategory='ETF', symbol='FAKE',
                description='FAKE ETF', conid='900', isin=isin, currency='EUR',
                tradeID=tid, transactionID=tid, tradeDate=day, reportDate=day,
                dateTime=day + ' 10:00:00', buySell=side,
                openCloseIndicator='O' if side == 'BUY' else 'C',
                quantity=str(qty), tradePrice=str(px), proceeds=str(-qty * px),
                cost=str(20 * qty), fifoPnlRealized=str(pnl), fxRateToBase='1',
                ibCommission='0', levelOfDetail='EXECUTION',
                transactionType='ExchTrade', multiplier='1',
            )
        at = app(x)
        self.assertEqual(balance(at), 2637.5)
        dataset_id = at.session_state['dataset']['dataset_id']
        overrides = at.session_state['domain'][dataset_id]['etf_overrides']
        for tfs, expected in ((0.0, 1055.0), (0.30, 1529.75)):
            overrides[isin] = tfs
            at.run()
            assert_no_exception(at, 'synthetic')
            self.assertEqual(balance(at), expected, tfs)

    def test_distinct_distributions_same_isin(self):
        x = income(income(sample(), 900), 100, -35)
        for i, f in enumerate(x.iter('StatementOfFundsLine')):
            f.set('actionID', 'A' if i == 0 else 'B')
        self.assertEqual(balance(app(x)), 237.37)
        for f in x.iter('StatementOfFundsLine'):
            del f.attrib['actionID']
        self.assertEqual(balance(app(x)), 263.75)  # mehrdeutig, kein Kredit

    def test_distributions_not_pooled_across_accounts(self):
        first = income(sample(), 900)
        second = income(sample(account='SECOND'), 100, -35)
        for row in second.iter('StatementOfFundsLine'):
            row.set('accountId', 'SECOND')
        self.assertEqual(balance(app(first, second)), 237.37)
