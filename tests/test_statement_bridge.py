"""Überleitung vom Ergebnis des Kontoauszugs zur Zeile 19 der App."""
import contextlib
import importlib
import io
import itertools
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report  # noqa: E402
import statement_bridge  # noqa: E402
import ui_model  # noqa: E402
from test_app_ui import (  # noqa: E402
    DESIGN_TOGGLE_KEY, _app_constant, assert_no_exception, make_dataset, make_xml,
    native_theme_snapshot, restore_native_theme, run_app)
from test_prior_openings_from_lots import CALL, compute, lot, trade  # noqa: E402
from test_short_closings import year_of  # noqa: E402

CURRENCY_ITEM = 'Fremdwährung: gesamter Unterschied zum Kontoauszug'

# Laut Kontoauszug: Aktie 200 USD zu 0,9 = 180 EUR, Währung 5 - 2 + 4 = 7 EUR.
STATEMENT = (
    '<FIFOPerformanceSummaryInBase>'
    '<FIFOPerformanceSummaryUnderlying assetCategory="STK" symbol="ABC" conid="5" '
    'isin="US0000000005" realizedSTProfit="180" realizedSTLoss="0" '
    'totalRealizedPnl="180"/>'
    '<FIFOPerformanceSummaryUnderlying assetCategory="CASH" symbol="USD" conid="9" '
    'realizedSTProfit="9" realizedSTLoss="-2" totalRealizedPnl="7"/>'
    '<FIFOPerformanceSummaryUnderlying assetCategory="" symbol="" '
    'description="Total (All Assets)" totalRealizedPnl="{total}"/>'
    '</FIFOPerformanceSummaryInBase>')
DIVIDEND = (
    '<StmtFunds><StatementOfFundsLine accountId="U123" transactionID="71" '
    'activityCode="DIV" activityDescription="ABC Dividend" symbol="ABC" '
    'isin="US0000000005" date="2025-04-02" reportDate="2025-04-03" '
    'levelOfDetail="BaseCurrency" currency="EUR" amount="9" fxRateToBase="1"/>'
    '</StmtFunds>')


def _stock_sale():
    """USD-Aktie: 1000 USD zu 0,8 gekauft, 1200 USD zu 0,9 verkauft."""
    row = ('<{tag} accountId="U123" assetCategory="STK" subCategory="COMMON" '
           'symbol="ABC" description="ABC" conid="5" isin="US0000000005" '
           'tradeID="{tid}" transactionID="{tid}" dateTime="{day} 10:00:00" '
           'tradeDate="{day}" reportDate="{day}" buySell="{side}" currency="USD" '
           'openCloseIndicator="{code}" quantity="{quantity}" multiplier="1" '
           'tradePrice="{price}" closePrice="{price}" proceeds="{proceeds}" '
           'cost="{cost}" fifoPnlRealized="{pnl}" fxRateToBase="{rate}" '
           'ibCommission="0" levelOfDetail="{level}" {extra}/>')
    buy = dict(tag='Trade', level='EXECUTION', extra='', tid=1, day='2025-02-03',
               side='BUY', code='O', quantity=10, price=100, proceeds=-1000,
               cost=1000, pnl=0, rate=0.8)
    sell = dict(buy, tid=2, day='2025-06-03', side='SELL', code='C', quantity=-10,
                price=120, proceeds=1200, cost=-1000, pnl=200, rate=0.9)
    lot = dict(sell, tag='Lot', level='CLOSED_LOT', tid=1, code='', quantity=10,
               price=0, proceeds=0, cost=1000,
               extra='openDateTime="2025-02-03 10:00:00"')
    return '<Trades>' + ''.join(row.format(**r) for r in (buy, sell, lot)) + '</Trades>'


def _fx(quantity, pnl):
    return ('<FxTransaction accountId="U123" functionalCurrency="EUR" fxCurrency="USD" '
            'activityDescription="x" dateTime="2025-06-03 10:00:00" '
            f'reportDate="2025-06-03" quantity="{quantity}" proceeds="50" cost="-45" '
            f'realizedPL="{pnl}" code="C" levelOfDetail="TRANSACTION"/>')


def _body(total=187, repayment=4):
    """Zwei Abflüsse von Guthaben und die Tilgung einer Fremdwährungsschuld."""
    currency = _fx(-50, 5) + _fx(-50, -2) + _fx(40, repayment)
    return (_stock_sale() + STATEMENT.format(total=total) + DIVIDEND
            + f'<FxTransactions>{currency}</FxTransactions><CorporateActions/>')


def _export(*xmls):
    at = run_app(make_dataset([(f'{i}.xml', xml) for i, xml in enumerate(xmls)]),
                 nav='export')
    assert_no_exception(at, 'Export')
    return at


def _page(at):
    return at.session_state['export_cache']['statement_bridge']


def _rows(page):
    """Zeilen (Bezeichnung, Betrag) der Überleitung in Lesereihenfolge."""
    return re.findall(r'<td>([^<]+)(?:<p>[^<]*</p>)?</td><td class="num">([^<]+)</td>',
                      re.sub(r'<h3>(?!Vom Kontoauszug).*?(?=<h2>|</body>)', '', page))


def _table(page, title):
    """Zellen der Tabelle unter ``title``, ohne Kopf."""
    table = page.split(f'<h3>{title}</h3>')[1].split('</table>')[0]
    return [tuple(re.findall(r'<td[^>]*>([^<]*)', row))
            for row in table.split('</thead>')[1].split('</tr>')[:-1]]


# Punkt 1: Ende bei der Zeile 19 der App

def test_bridge_leads_from_the_statement_to_line_19_of_the_app():
    at = _export(make_xml(body=_body()))
    page = _page(at)
    assert _rows(page) == [
        ('Realisiertes Ergebnis laut Kontoauszug, alle Vermögenswerte', '187,00'),
        ('Dividenden', '9,00'),
        # 1000 USD zu 0,8 gekauft, von IBKR aber mit 0,9 umgerechnet: +100 EUR.
        ('Umrechnung von Kauf und Verkauf mit dem Wechselkurs des jeweiligen '
         'Tages', '100,00'),
        (CURRENCY_ITEM, '-4,00'),
        ('Anlage KAP, Zeile 19', '292,00')]
    text = at.session_state['export_cache']['txt']
    assert re.search(r'Zeile 19 \(Netto\): +292,00 EUR', text)
    assert set(re.findall(r'Zeile \d+', page)) == {
        'Zeile 19', 'Zeile 20', 'Zeile 22', 'Zeile 23'}
    assert not at.warning


def test_unexplained_difference_is_shown_on_the_page_and_in_the_app():
    at = _export(make_xml(body=_body(total=150)))
    assert ('Übrige Unterschiede', '37,00') in _rows(_page(at))
    assert any('37,00 EUR' in item.value for item in at.warning)


def test_page_opens_without_download():
    at = _export(make_xml(body=_body()))
    frame, = [f.proto.srcdoc for f in at.main if f.type == 'iframe']
    assert 'Überleitung im Browser öffnen' in frame
    content = re.search(r'new Blob\(\[(".*")\]', frame).group(1)
    assert json.loads(content) == _page(at)
    assert frame.count('</script>') == 1  # die Seite beendet es nicht


def test_open_button_uses_the_colors_of_the_design():
    """Der Rahmen erbt das CSS der App nicht. Den Kontrast der Palette prüft
    test_palettes_meet_wcag_aa_contrast."""
    palettes = _app_constant('DESIGN_PALETTES')
    saved = native_theme_snapshot()
    try:
        at = _export(make_xml(body=_body()))
        for design in ('dunkel', 'hell'):
            frame, = [f.proto.srcdoc for f in at.main if f.type == 'iframe']
            style = frame.split('</style>')[0]
            assert f"color:{palettes[design]['accent']};" in style, design
            assert set(re.findall(r'#[0-9a-f]{6}', style)) == {
                palettes[design]['accent']}, design
            at.button(key=DESIGN_TOGGLE_KEY).click()
            at.run()
            assert_no_exception(at, 'Farbschema gewechselt')
    finally:
        restore_native_theme(saved)


def test_every_account_has_its_own_bridge_and_they_add_up():
    second = make_xml(body=_body().replace('U123', 'U456'), account='U456')
    page = _page(_export(make_xml(body=_body()), second))
    assert '<h2>Konto U123</h2>' in page and '<h2>Konto U456</h2>' in page
    assert _rows(page)[-3:] == [('Konto U123', '292,00'), ('Konto U456', '292,00'),
                                ('Anlage KAP, Zeile 19', '584,00')]


def test_account_without_total_is_named_next_to_the_others():
    second = make_xml(body=DIVIDEND.replace('U123', 'U456'), account='U456')
    page = _page(_export(make_xml(body=_body()), second))
    assert 'keine Gesamtsumme' in page.split('<h2>Konto U456</h2>')[1]
    assert _rows(page)[-3:] == [('Konto U123', '292,00'), ('Konto U456', '9,00'),
                                ('Anlage KAP, Zeile 19', '301,00')]


def test_total_of_only_a_part_of_the_year_is_no_total():
    first, second = (dict(to_date='2025-06-30'), dict(from_date='2025-07-01'))
    without = _body().replace('totalRealizedPnl', 'other')
    halves = [make_xml(body=_body(), **first), make_xml(body='', **second)]
    for xmls in ([make_xml(body=without)], halves,
                 [halves[0], make_xml(body=without, **second)]):
        at = _export(*xmls)
        assert _page(at) is None
        assert any('Gesamtsumme' in item.value for item in at.caption)


def test_totals_of_two_exports_of_a_year_are_added():
    page = _page(_export(
        make_xml(body=_body(), to_date='2025-06-30'),
        make_xml(body=STATEMENT.format(total=187), from_date='2025-07-01')))
    assert _rows(page)[0][1] == '374,00'


def test_partial_year_is_named_on_the_page():
    page = _page(_export(make_xml(body=_body(), to_date='2025-06-30')))
    assert 'Vorläufig, nicht zur Abgabe' in page.split('<table')[0]


def test_other_base_currency_has_no_bridge():
    report = {'statement_summary': [
        {'category': '', 'isin': '', 'realized': 5.0}], 'base_currency': 'USD'}
    assert statement_bridge.build_bridge(report, {}, {}) is None


# Punkt 2: offene Prüffälle auf der Seite

def test_open_review_cases_are_listed_on_the_page():
    booking = DIVIDEND.split('<StmtFunds>')[1]
    unknown = _body().replace('</StmtFunds>', booking.replace(
        '"DIV"', '"XYZ"').replace('"71"', '"72"'))
    at = _export(make_xml(body=unknown))
    titles = [n['title'] for n in _notices(at) if n['class'] == 'prueffall']
    head = _page(at).split('<table')[0]
    assert titles == ['Cash-Buchungen ohne automatische Zuordnung'], titles
    assert re.findall(r'<li>([^<]+)</li>', head) == titles
    assert 'Ein offener Prüffall</strong>: Die Beträge können sich noch ändern.' in head
    at.session_state['nav'] = 'overview'
    at.run()
    assert any('1 offener Prüffall' in item.value for item in at.markdown)
    assert 'offene' not in _page(_export(make_xml(body=_body())))


def _notices(at):
    """Prüffälle, wie sie die App aus demselben Ergebnis zählt."""
    snapshot = at.session_state['snapshot']['payload']
    return ui_model.build_view_model(
        snapshot['merged'], {'toggles': ui_model.default_toggles()})['notices']


def test_texts_from_outside_are_escaped():
    page = statement_bridge.build_page(
        [('<i>U1', None, 1.0, {
            'items': [('<i>Posten', 1.0, None)], 'total': (1.0, 0.0), 'end': 1.0,
            'stocks': 'Aktien', 'lines': {20: 0.0, 22: 0.0, 23: 0.0}, 'bookings': [
            ('Zinsen', [{'kind': 'interest', 'date': '2025-01-02',
                         'booked': '2025-01-02',
                         'description': '<b>Text', 'currency': '<u>',
                         'amount': 1.0, 'amount_eur': 1.0}], 1.0)]})],
        1.0, 2025, '01.01.2026',
        review_titles=['<b>Titel'], remarks=['<u>Hinweis'])
    for tag in ('<i>', '<b>', '<u>'):
        assert tag not in page
    assert '&lt;b&gt;Titel' in page and 'src=' not in page and 'href=' not in page


# Punkt 3: Herkunft des Währungspostens

def test_currency_item_names_the_repaid_debt():
    page = _page(_export(make_xml(body=_body())))
    note = page.split(CURRENCY_ITEM)[1].split('</td>')[0]
    assert 'Tilgung von Fremdwährungsschulden' in note and '4,00 EUR' in note
    assert 'nicht erklärt' not in note


def test_currency_item_disappears_with_the_values_of_ibkr():
    at = _export(make_xml(body=_body()))
    at.checkbox(key='_ui_tg_fx_margin_'
                + at.session_state['dataset']['dataset_id'][:12]).uncheck()
    at.run()
    assert_no_exception(at, 'ohne FX-Saldo-Korrektur')
    assert CURRENCY_ITEM not in _page(at)
    assert _rows(_page(at))[-1][1] == '296,00'


def _booking(day, amount, balance, number):
    return (f'<StatementOfFundsLine accountId="U123" transactionID="{number}" '
            f'activityCode="FOREX" activityDescription="x" date="{day}" '
            f'reportDate="{day}" levelOfDetail="Currency" currency="USD" '
            f'amount="{amount}" balance="{balance}" '
            f'fxRateToBase="{0.8 if day < "2025-05" else 0.9}"/>')


def test_currency_item_names_repaid_debt_without_the_bookings_of_ibkr():
    """Ohne FxTransactions rechnet die App aus den Kontobewegungen."""
    def note(bookings):
        body = re.sub('<FxTransactions>.*</FxTransactions>', '', _body()).replace(
            '</StmtFunds>', ''.join(bookings) + '</StmtFunds>')
        return _page(_export(make_xml(body=body))).split(
            CURRENCY_ITEM)[1].split('</td>')[0]

    credit = [_booking('2025-01-10', 500, 500, 88), _booking('2025-07-03', -400, 100, 92)]
    debt = [credit[0], _booking('2025-02-01', -1500, -1000, 90),
            _booking('2025-06-03', 1500, 500, 91), credit[1]]
    assert 'Kontobewegungen' in note(credit) and 'Tilgung' not in note(credit)
    assert 'Kontobewegungen' in note(debt) and 'Tilgung' in note(debt)


def test_currency_note_only_names_the_proven_cause():
    def note(source, amount, repayments=0, result=0.0, enabled=True, days=0):
        return statement_bridge.currency_note({
            'fx_source': source, 'fx_results': {'USD': {'days_negative': days}},
            'fx_option_a_meta': {
                'debt_repayments': repayments, 'debt_repayment_pnl': result,
                'correction_enabled': enabled}}, amount)

    debt = 'Tilgung'
    assert 'Kontobewegungen' in note('ledger', 3) and debt not in note('ledger', 3)
    assert 'US-Dollar' in note('ledger', 3) and debt in note('ledger', 3, 1, 2.0)
    assert 'Kontobewegungen' in note('fifo', 3) and debt not in note('fifo', 3)
    assert debt in note('fifo', 3, days=5)
    assert debt not in note('fifo', 3, enabled=False, days=5)
    assert 'CSV' in note('csv', 3)
    assert 'nicht ermittelt' in note('unresolved', 3)
    assert 'kein Währungsergebnis' in note('none', 3)
    # Ein Teil, den die Tilgung nicht erklärt, bleibt sichtbar offen.
    assert 'Weitere 1,00 EUR' in note('xml', -3, 2, 4.0)
    assert debt not in note('xml', -3, 2, 4.0, enabled=False)
    assert '-3,00 EUR' in note('xml', -3, 2, 4.0, enabled=False)


# Rechenbeispiele anderer Tests: Modul, Test und der erwartete Posten.
SCENARIOS = (
    ('test_prior_year_transaction_tax',
     'test_tax_of_the_purchase_year_reduces_the_gain_of_the_sale',
     'Transaktionssteuern', -9.0),
    ('test_cross_year_call_short', 'test_fund_is_corrected_in_kap_inv',
     'Investmentfonds', -559.2),
    ('test_kap_inv_put_roc_basis',
     'test_cross_year_qdte_uses_the_same_full_basis', 'Investmentfonds', 395.87),
    ('test_stock_split_assignments',
     'test_anlage_so_cross_year_partial_sale_uses_full_assignment',
     'Physische Edelmetalle', -600.0),
    ('test_option_transfers', 'test_buyback_in_following_year',
     'Prämien übertragener Optionen', -474.05),
    ('test_assignment_opening_sale',
     'test_sale_named_by_the_lot_wins_over_the_order',
     'Prämien angedienter Optionen', 500.0),
    ('test_put_assignment_covers_short', 'test_premium_counts_once',
     # 499 USD, zum Kurs des Verkaufs angesetzt, zum Kurs der Andienung enthalten.
     'Prämien angedienter Optionen', 29.94),
    ('test_cross_year_series',
     'test_cross_year_future_assignment_corrects_only_current_close',
     'Prämien angedienter Optionen', -200.0),
)


def _statement_rows(folder, report):
    """Übersicht des Kontoauszugs aus IBKRs Ergebnis je Geschäft nachgebildet."""
    rows = []
    for trade in calculate_tax_report.load_csv(os.path.join(folder, 'trades.csv')):
        day = calculate_tax_report.parse_date(
            trade.get('reportDate') or trade.get('dateTime'))
        if day and day.year == report['tax_year'] and trade['assetCategory'] != 'CASH':
            rows.append({
                'category': trade['assetCategory'],
                'isin': (trade.get('isin') or '').strip(),
                'realized': float(trade.get('fifoPnlRealized') or 0)
                * float(trade.get('fxRateToBase') or 1)})
    return rows + [{'category': '', 'isin': '',
                    'realized': sum(row['realized'] for row in rows)}]


def _bridges_of_scenario(module, name):
    """Alle Überleitungen, die ein vorhandenes Rechenbeispiel ergibt."""
    found = []
    original = calculate_tax_report.calculate_tax

    def calculate(folder, *args, **options):
        report = original(folder, *args, **options)
        shown = {**report, 'statement_summary': _statement_rows(folder, report)}
        for zufluss, invstg, tageskurs in itertools.product((True, False), repeat=3):
            toggles = {'zufluss': zufluss, 'invstg': invstg, 'tageskurs': tageskurs}
            final = ui_model.build_final_values(shown, toggles)
            found.append((
                toggles, final, statement_bridge.build_bridge(shown, final, toggles),
                statement_bridge.build_details(shown, final, toggles)))
        return report

    loaded = importlib.import_module(module)
    patches = [mock.patch.object(target, 'calculate_tax', calculate)
               for target in (calculate_tax_report, loaded)
               if hasattr(target, 'calculate_tax')]
    with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()):
        for patch in patches:
            stack.enter_context(patch)
        cases = [case for case in vars(loaded).values() if isinstance(case, type)
                 and issubclass(case, unittest.TestCase) and hasattr(case, name)]
        if cases:
            result = unittest.TestResult()
            cases[0](name).run(result)
            assert result.wasSuccessful(), result.errors + result.failures
        else:
            getattr(loaded, name)()
    assert found, (module, name)
    return found


def _assert_composition(details, final, context):
    """Gewinne und Verluste der Posten ergeben die Zeilen 19, 20, 22 und 23."""
    items = details['items']
    gains, losses = (sum(item[column] or 0 for item in items) for column in (1, 2))
    stocks = [item for item in items if item[0].startswith('Aktien')]
    for shown, expected in (
            (gains + losses, final['zeile_19']),
            (sum(item[1] for item in stocks), final['zeile_20']),
            (-losses, final['zeile_22'] + final['zeile_23']),
            (-sum(item[2] for item in stocks), final['zeile_23'])):
        assert statement_bridge.is_explained(shown - expected), (
            context, shown, expected, details)


def test_every_correction_of_the_calculation_has_an_item():
    for module, name, label, amount in SCENARIOS:
        bridges = _bridges_of_scenario(module, name)
        for toggles, final, bridge, details in bridges:
            assert statement_bridge.is_explained(bridge['rest']), (name, toggles, bridge)
            _assert_composition(details, final, (name, toggles))
        shown = [step[1] for _toggles, _final, bridge, _details in bridges
                 for step in bridge['steps'] if step[0].startswith(label)]
        assert amount in shown, (name, shown)


# Zusammensetzung der Zeile 19 und einzelne Buchungen

def _cash(tid, code, text, amount, currency='EUR', eur=None, isin='US0000000005',
          symbol='ABC', extra=''):
    """Buchung wie im Export: in Basiswährung und, falls fremd, im Original."""
    row = ('<StatementOfFundsLine accountId="U123" transactionID="{tid}" '
           'activityCode="{code}" activityDescription="{text}" symbol="{symbol}" '
           'isin="{isin}" date="2025-05-0{day}" reportDate="2025-05-0{day}" '
           'levelOfDetail="{level}" currency="{currency}" amount="{amount}" '
           'fxRateToBase="1" {extra}/>')
    values = dict(tid=tid, code=code, text=text, symbol=symbol, isin=isin,
                  day=tid % 10, extra=extra)
    base = row.format(level='BaseCurrency', currency='EUR',
                      amount=amount if eur is None else eur, **values)
    return base + ('' if eur is None else row.format(
        level='Currency', currency=currency, amount=amount, **values))


FUND = dict(isin='US9229083632', symbol='VOO', extra='subCategory="ETF"')
GERMAN = dict(isin='DE0007164600', symbol='SAP')


def _income_xml():
    bookings = (
        _cash(81, 'DIV', 'ABC Dividend', 100, 'USD', 90)
        + _cash(82, 'DIV', 'XYZ Dividend', 50, 'CHF', 52)
        + _cash(83, 'FRTAX', 'ABC Dividend - US Tax', -15, 'USD', -13.5)
        + _cash(84, 'CINT', 'EUR Credit Interest', 7)
        + _cash(85, 'DINT', 'EUR Debit Interest', -3)
        + _cash(86, 'DIV', 'VOO Distribution', 20, **FUND)
        + _cash(86, 'FRTAX', 'VOO Distribution - Tax', -4, **FUND)
        + _cash(87, 'DIV', 'SAP Dividend', 40, **GERMAN)
        + _cash(87, 'FRTAX', 'SAP Dividend - DE Tax', -10.55, **GERMAN))
    return make_xml(body=_body().replace(DIVIDEND, f'<StmtFunds>{bookings}</StmtFunds>'))


def test_page_shows_what_line_19_consists_of():
    page = _page(_export(_income_xml()))
    assert _table(page, 'Woraus Zeile 19 besteht') == [
        ('Aktien', '280,00', '0,00', '280,00'),
        ('Fremdwährung', '5,00', '-2,00', '3,00'),
        ('Dividenden und Ausschüttungen', '142,00', '', '142,00'),
        ('Zinsen', '7,00', '', '7,00'),
        ('Summe', '434,00', '-2,00', '432,00'),
        ('Anlage KAP, Zeile 19', '', '', '432,00')]
    for heading in ('Gewinn EUR', 'Verlust EUR', 'Ergebnis EUR'):
        assert f'<th class="num">{heading}</th>' in page
    assert ('Gewinne aus Aktien (Zeile 20): 280,00 EUR. Verluste ohne Aktien '
            '(Zeile 22): 2,00 EUR. Verluste aus Aktien (Zeile 23): 0,00 EUR.') in page


# Rechenbeispiele, in denen Gewinn und Verlust eines Postens auseinanderfallen:
# Zahlung getrennt von der Prämie, Tageskurs kehrt das Vorzeichen um.
GROSS_SCENARIOS = (
    ('test_short_closings', 'test_same_year_buyback_is_separate_since_2024'),
    ('test_short_closings', 'test_prior_year_premium_counts_in_full_in_every_year'),
    ('test_short_closings', 'test_cash_settlement_is_separate_since_2025'),
    ('test_short_closings', 'test_usd_base'),
    ('test_short_closings', 'test_breakdown_and_accounts_add_up'),
    ('test_tageskurs_gross_bucket',
     'test_stock_gain_flips_to_loss_before_tageskurs_split'),
    ('test_tageskurs_gross_bucket',
     'test_no_invstg_gain_flips_to_loss_in_topf2'),
    ('test_asset_category_routing', 'test_warrants_route_to_topf2'),
    ('test_asset_category_routing', 'test_cfd_trades_route_to_topf2'),
)


def test_gains_and_losses_of_the_items_add_up_to_the_lines():
    for module, name in GROSS_SCENARIOS:
        for toggles, final, _bridge, details in _bridges_of_scenario(module, name):
            _assert_composition(details, final, (name, toggles))


def test_daily_rates_move_a_gain_to_the_losses_of_its_own_item():
    """Mit IBKRs Kurs ein Gewinn, mit den Tageskursen ein Verlust.

    Handrechnung: Call für 501 USD gekauft (Kurs 0,90) und für 519 USD verkauft
    (Kurs 0,80). IBKR: 18 x 0,80 = 14,40 EUR, Tageskurse: 415,20 - 450,90.
    """
    body = trade(CALL, 'B1', '2025-01-02', 'BUY', 1, 5, 0, 0.9, 'O', cost=501) + trade(
        CALL, 'S1', '2025-02-10', 'SELL', -1, 5.2, 18, 0.8, 'C', cost=-501) + lot(
        CALL, 'B1', 'S1', '2025-01-02', '2025-02-10', 'SELL', 1, 501, 18, 0.8)
    report = compute(year_of(body, 2025))
    for tageskurs, expected in ((False, (14.4, 0)), (True, (0, -35.7))):
        toggles = {'zufluss': True, 'invstg': True, 'tageskurs': tageskurs}
        final = ui_model.build_final_values(report, toggles)
        details = statement_bridge.build_details(report, final, toggles)
        assert details['items'] == [(statement_bridge.OPTION_ITEM, *expected)]
        _assert_composition(details, final, toggles)


def test_stocks_are_named_with_the_funds_they_contain():
    for xml, expected in ((make_xml(body=_body()), 'Aktien'),
                          (_income_xml(), 'Aktien und Fonds')):
        report = _export(xml).session_state['snapshot']['payload']['merged']
        toggles = {'zufluss': True, 'invstg': False, 'tageskurs': True}
        details = statement_bridge.build_details(
            report, ui_model.build_final_values(report, toggles), toggles)
        assert details['items'][0][0] == expected
        page = statement_bridge.build_page(
            [('U1', None, details['end'], details)], details['end'], 2025, '')
        assert f'Gewinne aus {expected} (Zeile 20)' in page
        assert f'Verluste aus {expected} (Zeile 23)' in page
        assert f'Verluste ohne {expected} (Zeile 22)' in page


def _composition_page(items, total, end):
    details = {'items': items, 'total': total, 'end': end, 'stocks': 'Aktien',
               'lines': {20: 0.0, 22: 0.0, 23: 0.0}, 'bookings': []}
    return statement_bridge.build_page([('U1', None, end, details)], end, 2025, '')


def test_rest_of_the_composition_is_shown_in_every_column():
    """Ein Rest in Gewinn und Verlust fällt auch bei gleichem Saldo auf."""
    for total, end, expected in (
            ((100.0, -40.0), 60.0, None),
            ((100.01, -40.0), 60.01, ('Rundung', '0,01', '0,00', '0,01')),
            ((105.0, -45.0), 60.0, ('Übrige Unterschiede', '5,00', '-5,00', '0,00'))):
        rows = _table(_composition_page([('Anleihen', 100.0, -40.0)], total, end),
                      'Woraus Zeile 19 besteht')
        assert rows[1:-2] == ([expected] if expected else []), rows


def test_negative_gains_are_explained():
    for interest, explained in ((-120.0, True), (120.0, False)):
        page = _composition_page([('Zinsen', interest, None)], (interest, 0.0), interest)
        assert ('Ein Minus in der Spalte Gewinn ist ein Abzug' in page) is explained


def test_every_booking_is_listed_by_currency():
    page = _page(_export(_income_xml()))
    assert _table(page, 'Dividenden') == [
        ('02.05.2025', 'XYZ Dividend', '50,00 CHF', '52,00'),
        ('', 'Summe CHF', '50,00 CHF', '52,00'),
        ('01.05.2025', 'ABC Dividend', '100,00 USD', '90,00'),
        ('', 'Summe USD', '100,00 USD', '90,00'),
        ('', 'Summe Dividenden', '', '142,00')]
    assert _table(page, 'Zinsen') == [
        ('04.05.2025', 'EUR Credit Interest', '7,00 EUR', '7,00'),
        ('', 'Summe EUR', '7,00 EUR', '7,00'), ('', 'Summe Zinsen', '', '7,00')]
    assert 'Debit Interest' not in page and 'SAP' not in page


def test_payment_of_the_prior_year_names_the_day_of_the_booking():
    """Sonst sähe eine Dividende vom Jahresende aus wie ein falsches Jahr."""
    page = _page(_export(_income_xml().replace(
        'date="2025-05-01" reportDate="2025-05-01"',
        'date="2024-12-31" reportDate="2025-01-02"')))
    assert ('31.12.2024', 'ABC Dividend (gebucht am 02.01.2025)', '100,00 USD',
            '90,00') in _table(page, 'Dividenden')


def test_withholding_tax_ends_at_the_value_of_line_41():
    at = _export(_income_xml())
    rows = _table(_page(at), 'Ausländische Quellensteuer')
    line_41, = re.findall(r'Zeile 41[^\n]*?([\d.,]+) EUR',
                          at.session_state['export_cache']['txt'])[:1]
    assert ('03.05.2025', 'ABC Dividend - US Tax', '-15,00 USD', '-13,50') in rows
    assert ('06.05.2025', 'VOO Distribution - Tax', '-4,00 EUR', '-4,00') in rows
    # 30 % des Fonds sind freigestellt, so viel seiner Steuer entfällt.
    assert ('', 'Quellensteuer der Fonds, die nicht angerechnet wird', '',
            '1,20') in rows
    assert rows[-1] == ('', 'Summe Ausländische Quellensteuer', '', f'-{line_41}')
    assert line_41 == '16,30'


def _notes(page):
    return dict(re.findall(r'<h3>([^<]*)</h3><p class="muted">([^<]*)</p>', page))


def test_lists_name_the_dividends_they_leave_out():
    """Der Kontoauszug zeigt sie, und die Steuer der Fonds steht in der Liste."""
    at = _export(_income_xml())
    assert _notes(_page(at))['Dividenden'] == (
        'Nicht enthalten: Ausschüttungen der Fonds (Anlage KAP-INV) und deutsche '
        'Dividenden mit Steuerabzug (Anlage KAP, Zeile 7).')
    report = at.session_state['snapshot']['payload']['merged']
    toggles = {'zufluss': True, 'invstg': False, 'tageskurs': True, 'variante_b': True}
    final = ui_model.build_final_values(report, toggles)
    details = statement_bridge.build_details(report, final, toggles)
    assert details['bookings'][0][3] == ''


def test_only_fund_distributions_still_get_the_note():
    xml = make_xml(body=_body().replace(DIVIDEND, '<StmtFunds>' + _cash(
        86, 'DIV', 'VOO Distribution', 20, **FUND) + '</StmtFunds>'))
    page = _page(_export(xml))
    assert _notes(page) == {
        'Dividenden': 'Nicht enthalten: Ausschüttungen der Fonds (Anlage KAP-INV).'}
    assert 'Summe Dividenden' not in page


def test_withholding_tax_names_line_41():
    assert _notes(_page(_export(_income_xml())))['Ausländische Quellensteuer'] == (
        'Einbehaltene Steuer steht mit Minus. Anlage KAP, Zeile 41: 16,30 EUR.')


def test_lists_follow_the_switches():
    """Jede Liste enthält genau die Buchungen, die build_final_values zählt."""
    report = _export(_income_xml()).session_state['snapshot']['payload']['merged']
    for zufluss, invstg, tageskurs, variante_b in itertools.product(
            (True, False), repeat=4):
        toggles = {'zufluss': zufluss, 'invstg': invstg, 'tageskurs': tageskurs,
                   'variante_b': variante_b}
        final = ui_model.build_final_values(report, toggles)
        details = statement_bridge.build_details(report, final, toggles)
        _assert_composition(details, final, toggles)
        for title, rows, amount, _note in details['bookings']:
            rest = amount - sum(row['amount_eur'] for row in rows)
            expected = 1.2 if 'steuer' in title and invstg else 0.0
            assert abs(rest - expected) < 0.006, (toggles, title, rest)
