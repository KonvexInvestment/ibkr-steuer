"""Nachträglich korrigierte Handelsgebühren (ADJ) im Ergebnis.

IBKR berechnet Gebühren manchmal Tage nach dem Handel neu und bucht das nur im
Statement of Funds: alte Gebühr zurück, neue Gebühr ab. Im Trade bleibt die
alte ``ibCommission``. Alle Beträge sind erfunden.
"""
import contextlib
import io
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report  # noqa: E402
import ui_model  # noqa: E402
from test_asset_category_routing import (  # noqa: E402
    _assert_close, _fund, _trade, _write_csv,
)

TEXT = 'Commission Computed After Trade Reported (XYZ)'


def _correction(tid, trade_id, amount, **extra):
    return {**_fund(tid, 'ADJ', amount, TEXT), 'tradeID': trade_id,
            'date': '2025-03-03', 'reportDate': '2025-03-18', **extra}


def _opening(tid, side, **extra):
    return _trade(tid, 'OPT', 0, symbol='XYZ', conid='7', transactionID=f'x{tid}',
                  buySell=side, openCloseIndicator='O',
                  quantity='-1' if side == 'SELL' else '1',
                  dateTime='2025-03-03 10:00:00', **extra)


def _closing(tid, side, pnl, **extra):
    return _trade(tid, 'OPT', pnl, transactionID=f'x{tid}', buySell=side,
                  quantity='-1' if side == 'SELL' else '1',
                  **{'symbol': 'XYZ', 'conid': '7', 'dateTime': '2025-03-04 10:00:00', 'tradeDate': '2025-03-04',
                     'reportDate': '2025-03-04', **extra})


def _lot(quantity, pnl, **extra):
    """CLOSED_LOT der Eröffnung x1 durch die Schließung x2."""
    return {'assetCategory': 'OPT', 'symbol': 'XYZ', 'conid': '7', 'currency': 'EUR',
            'quantity': quantity, 'fifoPnlRealized': str(pnl), 'cost': '100',
            'openDateTime': '2025-03-03 10:00:00', 'dateTime': '2025-03-04 10:00:00',
            'tradeDate': '2025-03-04', 'reportDate': '2025-03-04',
            'transactionID': 'x1', 'closingTransactionID': 'x2',
            'fxRateToBase': '1', 'levelOfDetail': 'CLOSED_LOT', **extra}


def _run(trades, funds, lots=()):
    with tempfile.TemporaryDirectory() as tmp:
        _write_csv(os.path.join(tmp, 'trades.csv'), trades)
        _write_csv(os.path.join(tmp, 'statement_of_funds.csv'), funds)
        _write_csv(os.path.join(tmp, 'closed_lots.csv'), list(lots))
        _write_csv(os.path.join(tmp, 'account_info.csv'), [{
            'currency': 'EUR', 'tax_year': '2025', 'fx_transactions_count': '0'}])
        with contextlib.redirect_stdout(io.StringIO()):
            return calculate_tax_report.calculate_tax(tmp)


def _codes(report):
    return [item['code'] for item in report['audit']['unhandled_activity_codes']]


def test_correction_of_closing_trade_changes_its_result():
    report = _run([_closing('2', 'BUY', 100)],
                  [_correction('f1', '2', 2.00), _correction('f2', '2', -1.50)])
    _assert_close(report['zeile_19_netto_eur'], 100.5, 'Zeile 19')
    assert _codes(report) == []
    assert report['audit']['commission_corrections'] == {
        'applied_count': 2, 'applied_eur': 0.5, 'unresolved_count': 0}


def test_correction_of_opening_follows_the_closed_lot():
    """Käufe und Verkäufe zur Eröffnung, beide im Steuerjahr geschlossen."""
    for side, closing, quantity in (('BUY', 'SELL', '1'), ('SELL', 'BUY', '-1')):
        report = _run([_opening('1', side), _closing('2', closing, -50)],
                      [_correction('f1', '1', -1.50)], [_lot(quantity, -50)])
        _assert_close(report['zeile_19_netto_eur'], -51.5, f'Zeile 19 {side}')
        _assert_close(report['zeile_22_other_losses_eur'], 51.5, f'Zeile 22 {side}')
        assert _codes(report) == [], side


def test_details_and_form_lines_stay_equal():
    report = _run([_closing('2', 'BUY', 100)], [_correction('f1', '2', -1.50)])
    _assert_close(sum(row['pnl_eur'] for row in report['trade_details']),
                  report['zeile_19_netto_eur'], 'Detailsumme')


def test_unclear_corrections_become_a_review_item():
    """Offene Position, unbekannter Trade, Trade aus dem Vorjahr."""
    old = {'dateTime': '2024-12-30 10:00:00', 'tradeDate': '2024-12-30',
           'reportDate': '2024-12-30'}
    cases = {
        'offen': ([_opening('1', 'SELL')], '1'),
        'unbekannt': ([_closing('2', 'BUY', 100)], '99'),
        'Vorjahr': ([_closing('2', 'BUY', 100, **old)], '2'),
    }
    for name, (trades, trade_id) in cases.items():
        report = _run(trades + [_closing('5', 'BUY', 10, symbol='ABC', conid='8')],
                      [_correction('f1', trade_id, -1.50)])
        assert _codes(report) == ['ADJ'], name
        assert report['audit']['commission_corrections']['applied_count'] == 0, name


def test_other_adjustments_and_other_years_stay_untouched():
    """Position MTM bei Futures steckt schon in den Trades."""
    mtm = {**_correction('f1', '2', 7), 'activityDescription': 'Position MTM'}
    later = _correction('f2', '2', 7, reportDate='2026-01-05')
    report = _run([_closing('2', 'BUY', 100)], [mtm, later])
    _assert_close(report['zeile_19_netto_eur'], 100, 'Zeile 19')
    assert _codes(report) == []


def test_user_is_told_about_applied_corrections():
    report = _run([_closing('2', 'BUY', 100)], [_correction('f1', '2', -1.50)])
    notices = ui_model.build_view_model(report, {'toggles': {}})['notices']
    notice, = [n for n in notices if n['id'] == 'commission_corrections']
    assert notice['class'] == 'transparenz'
    assert '-1,50 EUR' in notice['body']


def test_exercised_option_becomes_a_review_item():
    """Die Gebühr gehört dann zu den Anschaffungskosten der Aktie (Topf 1)."""
    exercise = _closing('2', 'SELL', 0, transactionType='BookTrade', notes='Ex')
    report = _run([_opening('1', 'BUY'), exercise],
                  [_correction('f1', '1', -1.50)], [_lot('1', 0)])
    assert _codes(report) == ['ADJ']
    _assert_close(report['zeile_22_other_losses_eur'], 0, 'Zeile 22')


def test_review_item_names_the_year_of_the_closing():
    report = _run([_opening('1', 'BUY')], [_correction('f1', '1', -1.50)])
    notices = ui_model.build_view_model(report, {'toggles': {}})['notices']
    notice, = [n for n in notices if n['id'] == 'unhandled_activity_codes']
    assert 'Jahr der Schließung' in notice['body']
    assert 'Prämie im Jahr des Verkaufs' in notice['body']


def test_many_corrections_stay_fast():
    """Je Buchung darf nicht der ganze Export durchsucht werden."""
    trades, lots, funds = [], [], []
    for i in range(1500):
        clock = f'10:{i // 60:02d}:{i % 60:02d}'
        key = {'conid': str(i % 300), 'symbol': f'S{i % 300}'}
        trades += [
            {**_opening(f'o{i}', 'BUY'), 'dateTime': f'2025-03-03 {clock}', **key},
            _closing(f'c{i}', 'SELL', 5, dateTime=f'2025-03-04 {clock}', **key)]
        lots.append(_lot('1', 5, openDateTime=f'2025-03-03 {clock}',
                         dateTime=f'2025-03-04 {clock}', transactionID=f'xo{i}',
                         closingTransactionID=f'xc{i}', **key))
    for i in range(300):
        funds += [_correction(f'a{i}', f'o{i}', 1), _correction(f'b{i}', f'o{i}', -2)]
    calls = []
    original = calculate_tax_report._transaction_tax_open_lots

    def counted(trade, closed_lots, *args):
        calls.append(len(closed_lots))
        return original(trade, closed_lots, *args)

    calculate_tax_report._transaction_tax_open_lots = counted
    try:
        report = _run(trades, funds, lots)
    finally:
        calculate_tax_report._transaction_tax_open_lots = original
    assert report['audit']['commission_corrections']['applied_count'] == 600
    assert (len(calls), max(calls)) == (300, 5)
