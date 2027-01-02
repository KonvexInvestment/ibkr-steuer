"""Export ohne Trades: Optionen, Futures und Stillhalterprämien fehlten bisher
ohne Hinweis im Ergebnis. Dass gehandelt wurde, belegen die Kontobewegungen
oder die Performance-Übersicht. Alle Werte sind erfunden."""
import copy
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ui_model
from calculate_tax_report import merge_report_data
from extract_ibkr_data import REALIZED_FIELDS, TRADES_GAPS_CSV
from tests.helpers import extract, read_csv
from tests.test_missing_funds_section import FUNDS, report_for, write_xml

NOTICE = 'trades_section_missing'


def booking(code, level='BaseCurrency', key='1'):
    return (f'<StatementOfFundsLine transactionID="{key}" levelOfDetail="{level}" '
            f'activityCode="{code}" activityDescription="{code}" '
            'date="2025-03-03" reportDate="2025-03-03" currency="EUR" '
            'amount="10" fxRateToBase="1" />')


def funds(*rows):
    return f"<StmtFunds>{''.join(rows)}</StmtFunds>"


def performance(category, conid='1', profit='0', loss='0', total='0'):
    return (f'<FIFOPerformanceSummaryUnderlying assetCategory="{category}" '
            f'conid="{conid}" symbol="S{conid}" realizedSTProfit="{profit}" '
            f'realizedSTLoss="{loss}" totalRealizedPnl="{total}" />')


def summary(*rows):
    return ("<FIFOPerformanceSummaryInBase>" + ''.join(rows)
            + "</FIFOPerformanceSummaryInBase>")


def trade(level='EXECUTION'):
    return (f'<Trades><Trade levelOfDetail="{level}" symbol="AAA" conid="1" '
            'tradeID="1" transactionID="1" tradePrice="10" quantity="1" '
            'assetCategory="STK" currency="EUR" fxRateToBase="1" buySell="BUY" '
            'tradeDate="2025-03-03" reportDate="2025-03-03" /></Trades>')


def gaps(body):
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, 'out')
        extract([write_xml(tmp, 'a.xml', body)], out)
        return read_csv(out, TRADES_GAPS_CSV)


def notice_of(report):
    return {n['id']: n for n in ui_model.collect_notices(report)}.get(NOTICE)


def test_bookings_without_trades_are_a_gap():
    """Jede Buchung steht einmal je Währungsebene da und zählt einmal."""
    for code in ('BUY', 'SELL', 'ASSIGN', 'EXE'):
        body = funds(booking(code), booking(code, 'Currency'))
        for trades in ('', '<Trades />'):
            (row,) = gaps(trades + body)
            assert row['bookings'] == '1', (code, trades, row)
            assert row['instruments'] == '0'
            assert row['accountId'] == 'U123'
            assert (row['fromDate'], row['toDate']) == ('2025-01-01', '2025-12-31')


def test_realized_results_without_trades_are_a_gap():
    """Gewinn und Verlust können sich aufheben; gehandelt wurde trotzdem."""
    (row,) = gaps(summary(
        performance('OPT', '1', profit='50', total='50'),
        performance('FUT', '2', profit='20', loss='-20'),
        performance('STK', '3')))
    assert row['instruments'] == '2' and row['bookings'] == '0'


def test_trades_without_executions_are_a_gap():
    """In der Flex Query nur Orders gewählt: Das Tool liest Executions."""
    (row,) = gaps(trade('ORDER') + funds(booking('BUY')))
    assert row['bookings'] == '1'


def test_present_trades_are_no_gap():
    rows = gaps(trade() + funds(booking('BUY'))
                + summary(performance('OPT', '2', profit='5', total='5')))
    assert rows == []


def test_account_without_trading_is_no_gap():
    """Dividenden, Einzahlungen, Währungstausch, offene Positionen und
    Kapitalmaßnahmen sind kein fehlender Handel. Fälligkeiten und Übernahmen
    stehen in der Performance-Übersicht, aber nie in den Trades."""
    maturity = ('<CorporateActions><CorporateAction type="TM" conid="7" '
                'assetCategory="BILL" reportDate="2025-03-03" /></CorporateActions>')
    for body in (
            '', FUNDS,
            funds(*(booking(c, key=c)
                    for c in ('DEP', 'FOREX', 'CORP', 'ADJ', 'DINT'))),
            summary(performance('CASH', '5', profit='9', total='9'),
                    performance('', '', profit='9', total='9'),
                    performance('STK', '6')),
            maturity + summary(performance('BILL', '7', profit='9', total='9'))):
        rows = gaps(body)
        assert rows == [], (body, rows)


def test_maturity_without_corporate_actions_is_no_gap():
    """Ohne die Sektion CorporateActions belegen die Kontobewegungen, dass
    nichts verkauft wurde: Ein Verkauf stünde dort als SELL."""
    for category in ('BILL', 'BOND', 'STK', 'FUND'):
        rows = gaps(funds(booking('CORP'))
                    + summary(performance(category, '7', profit='9', total='9')))
        assert rows == [], (category, rows)


def test_worthless_expiry_without_cash_booking_is_a_gap():
    """Ein Verfall bucht kein Geld; die Option steht nur in der Übersicht."""
    (row,) = gaps(funds(booking('DEP'))
                  + summary(performance('OPT', '7', loss='-9', total='-9')))
    assert row['instruments'] == '1' and row['bookings'] == '0'


def action(kind, category, pnl):
    field = '' if pnl is None else f'fifoPnlRealized="{pnl}" '
    return (f'<CorporateActions><CorporateAction type="{kind}" conid="7" '
            f'assetCategory="{category}" {field}reportDate="2025-03-03" />'
            '</CorporateActions>')


def test_securities_count_when_cash_bookings_prove_nothing():
    """Ohne Kontobewegungen, oder ohne deren Feld Activity Code, ist nicht
    belegt, dass nichts verkauft wurde."""
    no_code = funds(booking('SELL').replace('activityCode="SELL" ', ''))
    for category in ('STK', 'FUND', 'BOND', 'BILL', 'OPT'):
        result = summary(performance(category, '7', profit='9', total='9'))
        for cash in ('', '<StmtFunds />', no_code):
            rows = gaps(cash + result)
            assert [r['instruments'] for r in rows] == ['1'], (category, cash)


def test_a_split_does_not_hide_trading():
    """Nur eine Kapitalmaßnahme mit eigenem Ergebnis erklärt das Ergebnis der
    Übersicht. Ein Split oder Dividendenrecht hat keins."""
    stock = summary(performance('STK', '7', profit='9', total='9'))
    for kind, pnl, expected in (('FS', '0', 1), ('FS', None, 1), ('RS', None, 1),
                                ('FI', None, 1), ('TC', '9', 0), ('TC', None, 0)):
        rows = gaps(action(kind, 'STK', pnl) + stock)
        assert len(rows) == expected, (kind, pnl, rows)
    option = summary(performance('OPT', '7', loss='-9', total='-9'))
    for cash in ('', funds(booking('DEP'))):
        for pnl in ('0', '-9', None):
            rows = gaps(cash + action('FS', 'OPT', pnl) + option)
            assert len(rows) == 1, (cash, pnl)


def test_a_matured_warrant_is_no_gap_but_an_expired_one_is():
    warrant = summary(performance('WAR', '7', profit='9', total='9'))
    for cash in ('', funds(booking('CORP'))):
        assert gaps(cash + action('TM', 'WAR', '9') + warrant) == []
        assert len(gaps(cash + warrant)) == 1


def test_each_result_field_is_proof_and_dust_is_not():
    for field in REALIZED_FIELDS:
        for value, expected in (('5', 1), ('-5', 1), ('0', 0), ('', 0),
                                ('0.001', 0), ('nan', 0), ('--', 0)):
            row = (f'<FIFOPerformanceSummaryUnderlying assetCategory="OPT" '
                   f'conid="1" symbol="S" {field}="{value}" />')
            rows = gaps(summary(row))
            assert len(rows) == expected, (field, value)


def test_counts_with_fields_or_levels_missing_from_the_query():
    """Ohne Conid zählt das Symbol; ohne die Ebene BaseCurrency zählen die
    Buchungen der Währungsebene."""
    nameless = [performance(kind, n, profit='5').replace(f'conid="{n}" ', '')
                for n, kind in (('1', 'OPT'), ('2', 'OPT'), ('3', 'STK'))]
    (row,) = gaps(funds(booking('BUY', 'Currency'))
                  + '<CorporateActions><CorporateAction type="TC" /></CorporateActions>'
                  + summary(*nameless))
    assert row['bookings'] == '1' and row['instruments'] == '3'


def test_prior_year_without_trades_is_no_gap_of_this_year():
    with tempfile.TemporaryDirectory() as tmp:
        prior = write_xml(tmp, 'v.xml', funds(booking('BUY')).replace('2025', '2024'),
                          '2024-01-01', '2024-12-31')
        year = write_xml(tmp, 'j.xml', FUNDS)
        assert report_for(prior, year, tmp=tmp)['audit']['trades_gaps'] == []


def test_partial_year_names_only_the_incomplete_export():
    with tempfile.TemporaryDirectory() as tmp:
        first = write_xml(tmp, 'h1.xml', trade() + funds(booking('BUY')),
                          '2025-01-01', '2025-06-30')
        second = write_xml(
            tmp, 'h2.xml', funds(booking('SELL')).replace('03-03', '09-03'),
            '2025-07-01', '2025-12-31')
        body = notice_of(report_for(first, second, tmp=tmp))['body']
    assert '01.07.2025 bis 31.12.2025' in body and '01.01.2025' not in body


def test_notice_is_critical_and_names_evidence_and_fix():
    with tempfile.TemporaryDirectory() as tmp:
        report = report_for(write_xml(tmp, 'a.xml', funds(
            booking('BUY', key='1'), booking('SELL', key='2')) + summary(
            performance('OPT', '1', profit='5', total='5'))), tmp=tmp)
    notice = notice_of(report)
    assert notice['class'] == 'prueffall' and notice['severity'] == 'kritisch'
    assert 'können deshalb fehlen' in notice['body']
    for part in ('U123', '01.01.2025 bis 31.12.2025',
                 '2 Handelsbuchungen im Statement of Funds',
                 '1 Instrument mit realisiertem Ergebnis',
                 'Stillhalterprämien', 'Trades', 'Executions', 'Closed Lots'):
        assert part in notice['body'], (part, notice['body'])
    for page in ('kap', 'kap_inv', 'anlage_so'):
        assert ui_model.notice_affects(notice, page), page
    # Der Hinweis rechnet nichts ein.
    assert report['zeile_19_netto_eur'] == 0


def test_rerun_replaces_an_old_gap_and_merge_keeps_accounts():
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, 'out')
        bad = write_xml(tmp, 'a.xml', funds(booking('BUY')), account='U1')
        good = write_xml(tmp, 'b.xml', FUNDS, account='U2')
        other = write_xml(tmp, 'c.xml', funds(booking('SELL')), account='U3')
        first = report_for(bad, tmp=tmp, out=out)
        clean = report_for(good, tmp=tmp, out=out)
        second = report_for(other, tmp=tmp)
    assert first['audit']['trades_gaps'] and not clean['audit']['trades_gaps']
    notice = notice_of(merge_report_data(
        [copy.deepcopy(r) for r in (first, clean, second)]))
    assert notice['count'] == 2
    assert 'U1,' in notice['body'] and 'U3,' in notice['body']
    assert 'U2' not in notice['body']
