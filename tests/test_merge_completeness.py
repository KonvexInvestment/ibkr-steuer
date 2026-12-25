"""Mehrkonten-Merge: Zahlen addieren, Listen anhängen, Widersprüche brechen ab.

Ein neues Feld in report_data läuft über die Grundregel mit. Diese Datei prüft
die Regel über alle Felder eines echten calculate_tax-Ergebnisses, jede
Ausnahme in calculate_tax_report._MERGE_RULES und Kontopaare, die sehr
unterschiedliche Exporte tragen.
"""
import copy
import csv
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ui_model
from calculate_tax_report import _MERGE_RULES, calculate_tax, merge_report_data

US_FUND, UNKNOWN_FUND = 'US78462F1030', 'XX0000000001'


def cash(code, amount, transaction_id, isin='US0378331005', **fields):
    return {'activityCode': code, 'amount': str(amount), 'assetCategory': 'STK',
            'activityDescription': 'Cash Dividend', 'currency': 'EUR',
            'date': '2025-02-14', 'reportDate': '2025-02-14', 'fxRateToBase': '1',
            'isin': isin, 'symbol': 'SYM', 'transactionID': transaction_id, **fields}


def sale(trade_id, pnl, isin='US0378331005', **fields):
    return {'tradeID': trade_id, 'levelOfDetail': 'EXECUTION',
            'assetCategory': 'STK', 'transactionType': 'ExchTrade',
            'buySell': 'SELL', 'quantity': '-10', 'symbol': 'SYM', 'isin': isin,
            'dateTime': '2025-03-10 10:00:00', 'tradeDate': '2025-03-10',
            'reportDate': '2025-03-10', 'closePrice': '150', 'tradePrice': '150',
            'fifoPnlRealized': str(pnl), 'fxRateToBase': '1', 'currency': 'EUR',
            'multiplier': '1', 'strike': '', 'expiry': '', 'putCall': '',
            'underlyingSymbol': '', 'ibCommission': '-1', 'subCategory': '',
            **fields}


STOCKS = ([cash('DIV', 500, 'T1'), cash('FRTAX', -75, 'T2')], [sale('TR1', 120)])
FUNDS = ([cash('DIV', 100, 'F1', US_FUND, subCategory='ETF'),
          cash('FRTAX', -15, 'F2', US_FUND, subCategory='ETF')],
         [sale('TR2', 80, US_FUND, subCategory='ETF', dateTime='2025-01-05 10:00:00')])
UNKNOWN = ([cash('XYZ', 7, 'X1'), cash('ABC', 1, 'X2', activityDescription='Eins')],
           [sale('TR3', -40, UNKNOWN_FUND, subCategory='ETF'),
            sale('TR4', 9, assetCategory='NEU')])
UNKNOWN_B = ([cash('XYZ', 5, 'Y1', activityDescription='Zwei')],
             [sale('TR5', 3, assetCategory='NEU', symbol='SYM2')])


def report(account):
    funds, trades = account
    with tempfile.TemporaryDirectory() as tmp:
        for name, rows in (('statement_of_funds.csv', funds), ('trades.csv', trades)):
            with open(os.path.join(tmp, name), 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=sorted({k for r in rows for k in r}))
                writer.writeheader()
                writer.writerows(rows)
        return calculate_tax(tmp, tax_year=2025)


def test_base_rule_covers_every_field():
    def check(a, merged, path, by_rule):
        name = path.rsplit('.', 1)[-1]
        if name in _MERGE_RULES or by_rule:
            return
        if isinstance(a, dict):
            assert a.keys() == merged.keys(), path
            for key in a:
                check(a[key], merged[key], f'{path}.{key}', by_rule)
        elif isinstance(a, list):
            assert len(merged) == 2 * len(a), path
        elif isinstance(a, (int, float)) and not isinstance(a, bool):
            assert abs(merged - 2 * a) < 1e-9, path
        else:
            assert merged == a, path

    for account in (STOCKS, FUNDS, UNKNOWN):
        single = report(account)
        before = copy.deepcopy(single)
        check(single, merge_report_data([single, single]), 'report', False)
        assert single == before, 'Einzelreport verändert'
        assert merge_report_data([single]) is single


def test_different_accounts_merge_into_a_usable_report():
    """Konto ohne Trades, ohne Fonds, mit unbekannten Fonds und Codes."""
    accounts = [report(a) for a in (
        STOCKS, FUNDS, UNKNOWN, UNKNOWN_B, (STOCKS[0], []), ([], FUNDS[1]))]
    for first in accounts:
        for second in accounts:
            for reports in ([first, second], [second, first, accounts[0]]):
                merged = merge_report_data(reports)
                vm = ui_model.build_view_model(merged, {})
                expected = sum(
                    ui_model.build_final_values(r, ui_model.default_toggles())['zeile_19']
                    for r in reports)
                assert abs(vm['final']['zeile_19'] - expected) < 1e-9
    dates = [row['dateTime'] for row in
             merge_report_data([accounts[0], accounts[1]])['trade_details']]
    assert dates == sorted(dates) and len(dates) == 2


def test_exceptions():
    a, b = report(UNKNOWN), report(UNKNOWN_B)
    a['audit']['underlying_symbol_aliases'] = {'CONd': ['CON', 'XCON']}
    b['audit']['underlying_symbol_aliases'] = {'CONd': ['CON', 'CON1'], 'BRK B': ['BRKB']}
    a.update(fx_source='xml', xml_has_fx_data=True, fx_has_negative_balance=False)
    b.update(fx_source='csv', xml_has_fx_data=False, fx_has_negative_balance=True)
    a['fx_results'] = {'USD': {'net': 1.0, 'days_negative': 5}}
    b['fx_results'] = {'USD': {'net': 2.0, 'days_negative': 3}, 'CHF': {'net': 4.0}}
    a['audit']['account_ids'], b['audit']['account_ids'] = ['U1'], ['U1', 'U2']
    merged = merge_report_data([a, b])
    assert merged['tax_year'] == 2025
    assert merged['fx_source'] == 'mixed'
    assert merged['xml_has_fx_data'] is False
    assert merged['fx_has_negative_balance'] is True
    assert merged['fx_results'] == {
        'USD': {'net': 3.0, 'days_negative': 5}, 'CHF': {'net': 4.0}}
    audit = merged['audit']
    assert audit['account_ids'] == ['U1', 'U2']
    assert audit['underlying_symbol_aliases'] == {
        'CONd': ['CON', 'XCON', 'CON1'], 'BRK B': ['BRKB']}
    codes = {e['code']: e for e in audit['unhandled_activity_codes']}
    assert codes['XYZ']['count'] == 2 and codes['XYZ']['amount_eur'] == 12.0
    assert codes['XYZ']['descriptions'] == ['Cash Dividend', 'Zwei']
    assert codes['ABC']['count'] == 1
    category, = audit['unrouted_asset_categories']
    assert (category['count'], category['pnl_eur'], category['symbols']) == (
        2, 12.0, ['SYM', 'SYM2'])


def test_product_names_survive_accounts_without_them():
    """Nur ein Konto liefert Symbol und Produktbezeichnung des Fonds."""
    funds, (fund_sale, _) = UNKNOWN
    named = report((funds, [{**fund_sale, 'symbol': 'FAKE', 'description': 'FAKE ETF'}]))
    unnamed = report((funds, [{**fund_sale, 'symbol': ''}]))
    for account, ticker, name in ((named, 'FAKE', 'FAKE ETF'), (unnamed, UNKNOWN_FUND, '')):
        fund = account['kap_inv']['etf_by_isin'][UNKNOWN_FUND]
        assert (fund['ticker'], fund['name']) == (ticker, name)
        account['classification_review_items'] = [
            {'isin': UNKNOWN_FUND, 'ticker': ticker, 'name': name}]
    for reports in ([named, unnamed], [unnamed, named]):
        merged = merge_report_data(reports)
        review_item, = merged['classification_review_items']
        for item in (merged['kap_inv']['etf_by_isin'][UNKNOWN_FUND], review_item):
            assert (item['ticker'], item['name']) == ('FAKE', 'FAKE ETF')


def test_contradictions_are_loud():
    a, b = report(FUNDS), report(FUNDS)
    for change, error in (
            (lambda r: r.update(base_currency='USD'), ValueError),
            (lambda r: r.update(tax_year=2024), ValueError),
            (lambda r: r['kap_inv']['etf_by_isin'][US_FUND].update(
                classification='mischfonds'), ValueError),
            (lambda r: r['kap_inv']['etf_by_isin'][US_FUND].update(tfs_rate=0.15), ValueError),
            (lambda r: r.update(stocks_gain_eur=None), TypeError)):
        other = copy.deepcopy(b)
        change(other)
        try:
            merge_report_data([a, other])
        except error as exc:
            assert 'Mehrkonten-Merge report' in str(exc)
        else:
            raise AssertionError('Widerspruch blieb unbemerkt')
