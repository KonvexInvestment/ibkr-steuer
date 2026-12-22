"""Export ohne Statement of Funds: Dividenden, Zinsen und Quellensteuer stehen
nur dort einzeln und fehlten bisher ohne Hinweis im Ergebnis. Der Cash Report
liefert die Jahressummen als Beleg. Alle Werte sind erfunden."""
import contextlib
import copy
import csv
import io
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import extract_ibkr_data as extract
import ui_model
from calculate_tax_report import calculate_tax
from test_merge_completeness import load_merge_report_data

ZERO_CASH = {
    'dividends': '0', 'paymentInLieu': '0', 'brokerInterest': '0',
    'bondInterest': '0', 'insuredDepositInterest': '0', 'withholdingTax': '0',
    'withholding871m': '0', 'transactionTax': '0', 'cfdCharges': '0',
}
FUNDS = """
      <StmtFunds>
        <StatementOfFundsLine transactionID="D1" levelOfDetail="BaseCurrency"
            activityCode="DIV" activityDescription="AAA CASH DIVIDEND"
            date="2025-02-15" reportDate="2025-02-15" currency="EUR"
            amount="10" fxRateToBase="1" />
      </StmtFunds>"""
NOTICE = 'funds_section_missing'


def cash_report(currency='EUR', **amounts):
    """Cash Report wie bei IBKR: Summenzeile in Basiswährung zuerst, dann je
    Währung. Die Währungszeile trägt andere Beträge, damit eine Verwechslung
    auffällt."""
    def row(code, level, values):
        attributes = ' '.join(f'{k}="{v}"' for k, v in values.items())
        return (f'<CashReportCurrency currency="{code}" levelOfDetail="{level}" '
                f'{attributes} />')
    base = row('BASE_SUMMARY', 'BaseCurrency', {**ZERO_CASH, **amounts})
    single = row(currency, 'Currency',
                 {**ZERO_CASH, **{k: '999' for k in amounts}})
    return f'<CashReport>{base}{single}</CashReport>'


def write_xml(tmp, name, body, start='2025-01-01', end='2025-12-31',
              currency='EUR', account='U123'):
    path = os.path.join(tmp, name)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse><FlexStatements count="1">
  <FlexStatement accountId="{account}" fromDate="{start}" toDate="{end}">
    <AccountInformation accountId="{account}" currency="{currency}" />
    {body}
  </FlexStatement>
</FlexStatements></FlexQueryResponse>""")
    return path


def gaps(run, paths, tmp):
    out = tempfile.mkdtemp(dir=tmp)
    with contextlib.redirect_stdout(io.StringIO()):
        run(paths[0] if run is extract.parse_ibkr_xml else list(paths), out)
    with open(os.path.join(out, extract.FUNDS_GAPS_CSV), newline='',
              encoding='utf-8') as f:
        return list(csv.DictReader(f)), out


def report_for(*paths, tmp):
    run = extract.parse_ibkr_xml if len(paths) == 1 \
        else extract.extract_quarterly_xmls
    _, out = gaps(run, paths, tmp)
    with contextlib.redirect_stdout(io.StringIO()):
        return calculate_tax(out)


def notice_of(report):
    return {n['id']: n for n in ui_model.collect_notices(report)}.get(NOTICE)


def test_section_present_reports_no_gap():
    with tempfile.TemporaryDirectory() as tmp:
        path = write_xml(tmp, 'a.xml', FUNDS + cash_report(dividends='10'))
        rows, _ = gaps(extract.parse_ibkr_xml, [path], tmp)
        assert rows == []
        report = report_for(path, tmp=tmp)
        assert report['audit']['funds_gaps'] == []
        assert notice_of(report) is None


def test_missing_section_carries_base_currency_totals():
    """Kompakte Daten, USD-Basis: Summen aus der Basiswährungszeile, nicht aus
    der Währungszeile; Quellensteuer samt 871(m)-Anteil."""
    body = cash_report(
        'USD', dividends='1000.5', paymentInLieu='200', brokerInterest='-30.25',
        bondInterest='5', withholdingTax='-150', withholding871m='-2.5')
    with tempfile.TemporaryDirectory() as tmp:
        path = write_xml(tmp, 'a.xml', body, '20250101', '20250630', 'USD')
        (row,), _ = gaps(extract.parse_ibkr_xml, [path], tmp)
    assert row['fromDate'] == '2025-01-01' and row['toDate'] == '2025-06-30'
    assert row['currency'] == 'USD' and row['accountId'] == 'U123'
    assert row['cash_report'] == 'complete'
    assert float(row['dividends']) == 1200.5
    assert float(row['interest']) == -25.25
    assert float(row['withholding_tax']) == -152.5
    assert float(row['transaction_tax']) == 0


def test_no_gap_when_cash_report_proves_nothing_was_booked():
    with tempfile.TemporaryDirectory() as tmp:
        for name, body in (('fehlt.xml', cash_report()),
                           ('leer.xml', '<StmtFunds />' + cash_report()),
                           ('leer_ohne_cash.xml', '<StmtFunds />')):
            path = write_xml(tmp, name, body)
            rows, _ = gaps(extract.parse_ibkr_xml, [path], tmp)
            assert rows == [], (name, rows)


def test_empty_section_with_booked_amounts_is_a_gap():
    with tempfile.TemporaryDirectory() as tmp:
        path = write_xml(tmp, 'a.xml',
                         '<StmtFunds />' + cash_report(brokerInterest='12'))
        (row,), _ = gaps(extract.parse_ibkr_xml, [path], tmp)
        assert float(row['interest']) == 12


def test_transaction_tax_inside_trades_is_not_missing():
    """Der Cash Report nennt die Summe beider Buchungswege. Steuer im Trade
    ist im Ergebnis enthalten; gemeldet wird nur der Rest. ORDER-Zeilen
    wiederholen die Steuer der Ausführung und zählen nicht."""
    trades = ''.join(
        f'<Trade levelOfDetail="{level}" symbol="AAA" conid="1" tradeID="{i}" '
        'assetCategory="STK" currency="USD" fxRateToBase="0.5" taxes="-8" />'
        for i, level in enumerate(('EXECUTION', 'ORDER')))
    with tempfile.TemporaryDirectory() as tmp:
        covered = write_xml(tmp, 'a.xml', f'<Trades>{trades}</Trades>'
                            + cash_report(transactionTax='-4'))
        rows, _ = gaps(extract.parse_ibkr_xml, [covered], tmp)
        assert rows == []
        rest = write_xml(tmp, 'b.xml', f'<Trades>{trades}</Trades>'
                         + cash_report(transactionTax='-7'))
        (row,), _ = gaps(extract.parse_ibkr_xml, [rest], tmp)
        assert float(row['transaction_tax']) == -3
        # Ohne Cash Report wird aus der Trade-Steuer kein Betrag.
        unknown = write_xml(tmp, 'c.xml', f'<Trades>{trades}</Trades>')
        (row,), _ = gaps(extract.parse_ibkr_xml, [unknown], tmp)
        assert float(row['transaction_tax']) == 0


def test_missing_section_without_usable_cash_report_is_a_gap():
    """Ohne Cash Report oder mit abgewählten Feldern ist nicht belegt, dass
    nichts gebucht wurde."""
    partial = ('<CashReport><CashReportCurrency currency="BASE_SUMMARY" '
               'levelOfDetail="BaseCurrency" dividends="0" /></CashReport>')
    with tempfile.TemporaryDirectory() as tmp:
        for name, body, state in (('ohne.xml', '', 'missing'),
                                  ('teil.xml', partial, 'partial')):
            path = write_xml(tmp, name, body)
            (row,), _ = gaps(extract.parse_ibkr_xml, [path], tmp)
            assert row['cash_report'] == state, (name, row)
            notice = notice_of(report_for(path, tmp=tmp))
            assert notice and 'Statement of Funds' in notice['body']
            assert 'laut Cash Report' not in notice['body']
            assert 'Beträge im Export nicht belegt' in notice['body']
            assert ('fehlen Felder' in notice['body']) == (state == 'partial')
            # Transaktionssteuer ist ohne Cash Report nicht ausgeschlossen.
            assert 'Zeilen 20, 22 und 23' in notice['body']


def test_partial_merge_names_only_the_incomplete_export():
    """Teilzeiträume: die Lücke eines Exports verschwindet nicht hinter der
    Sektion des anderen und trägt ihren eigenen Zeitraum."""
    with tempfile.TemporaryDirectory() as tmp:
        first = write_xml(tmp, 'h1.xml', FUNDS + cash_report(dividends='10'),
                          '2025-01-01', '2025-06-30')
        second = write_xml(tmp, 'h2.xml', cash_report(dividends='20'),
                           '2025-07-01', '2025-12-31')
        (row,), _ = gaps(extract.extract_quarterly_xmls, [second, first], tmp)
        assert row['fromDate'] == '2025-07-01'
        assert float(row['dividends']) == 20
        body = notice_of(report_for(first, second, tmp=tmp))['body']
        assert '01.07.2025 bis 31.12.2025' in body
        assert '01.01.2025' not in body


def test_prior_year_export_without_section_is_no_gap():
    """Dividenden eines Vorjahres-Exports gehören nicht in dieses Steuerjahr."""
    with tempfile.TemporaryDirectory() as tmp:
        prior = write_xml(tmp, 'v.xml', cash_report(dividends='50'),
                          '2024-01-01', '2024-12-31')
        year = write_xml(tmp, 'j.xml', FUNDS + cash_report(dividends='10'))
        rows, _ = gaps(extract.extract_fx_multi_xml, [prior, year], tmp)
        assert rows == []
        year_missing = write_xml(tmp, 'j2.xml', cash_report(dividends='10'))
        (row,), _ = gaps(extract.extract_fx_multi_xml, [prior, year_missing], tmp)
        assert float(row['dividends']) == 10


def test_rerun_replaces_an_old_gap():
    with tempfile.TemporaryDirectory() as tmp:
        bad = write_xml(tmp, 'a.xml', cash_report(dividends='10'))
        good = write_xml(tmp, 'b.xml', FUNDS)
        _, out = gaps(extract.parse_ibkr_xml, [bad], tmp)
        with contextlib.redirect_stdout(io.StringIO()):
            extract.parse_ibkr_xml(good, out)
            assert calculate_tax(out)['audit']['funds_gaps'] == []


def test_notice_names_amounts_lines_and_fix():
    body = cash_report('USD', dividends='1000.5', paymentInLieu='200',
                       brokerInterest='1500', withholdingTax='-150')
    with tempfile.TemporaryDirectory() as tmp:
        path = write_xml(tmp, 'a.xml', body, '2025-01-01', '2025-12-31', 'USD')
        report = report_for(path, tmp=tmp)
    # Nur ein Hinweis: die Summen fließen in keinen Formularwert.
    assert report['dividends_eur'] == 0 and report['interest_eur'] == 0
    assert report['zeile_19_netto_eur'] == 0
    assert report['zeile_41_withholding_tax_eur'] == 0
    notice = notice_of(report)
    assert notice['class'] == 'prueffall' and notice['severity'] == 'kritisch'
    text = notice['body']
    for part in ('U123', '01.01.2025 bis 31.12.2025', '1.200,50 USD',
                 '1.500,00 USD', '-150,00 USD', 'Zeilen 19 und 41',
                 'Statement of Funds'):
        assert part in text, (part, text)
    # Nullbeträge werden nicht aufgezählt.
    assert 'Transaktionssteuer' not in text.split('laut Cash Report')[1]
    assert 'Zeilen 20, 22 und 23' not in text
    assert text.count('U123') == 1
    assert ui_model.notice_affects(notice, 'kap')
    assert ui_model.notice_affects(notice, 'kap_inv')
    assert not ui_model.notice_affects(notice, 'anlage_so')
    assert ' 0,00 USD' not in text


def test_transaction_tax_names_the_trade_lines():
    with tempfile.TemporaryDirectory() as tmp:
        path = write_xml(tmp, 'a.xml', cash_report(transactionTax='-7'))
        text = notice_of(report_for(path, tmp=tmp))['body']
    assert 'Zeilen 20, 22 und 23' in text and '-7,00 EUR' in text


def test_fx_notice_says_that_the_fx_result_is_missing():
    """Die FX-Näherung rechnet aus den Kontobewegungen. Fehlen auch die
    FxTransactions, gibt es kein FX-Ergebnis, auch kein genähertes."""
    def fx_text(body, tmp):
        report = report_for(write_xml(tmp, 'a.xml', body), tmp=tmp)
        return {n['id']: n for n in ui_model.collect_notices(report)}[
            'missing_fx_transactions']['body']
    with tempfile.TemporaryDirectory() as tmp:
        missing = fx_text(cash_report(dividends='10'), tmp)
        assert 'fehlen ganz' in missing and 'approximiert' not in missing
        assert 'approximiert' in fx_text(FUNDS, tmp)


def test_merge_keeps_the_gap_of_each_account():
    merge = load_merge_report_data()
    with tempfile.TemporaryDirectory() as tmp:
        clean = report_for(write_xml(tmp, 'a.xml', FUNDS, account='U1'), tmp=tmp)
        gap_a = report_for(write_xml(tmp, 'b.xml', cash_report(dividends='20'),
                                     account='U2'), tmp=tmp)
        gap_b = report_for(write_xml(tmp, 'c.xml', cash_report(dividends='30'),
                                     account='U3'), tmp=tmp)
    merged = merge([copy.deepcopy(r) for r in (clean, gap_a, gap_b)])
    assert [g['account_id'] for g in merged['audit']['funds_gaps']] == ['U2', 'U3']
    notice = notice_of(merged)
    assert notice['count'] == 2
    for part in ('U2', 'U3', '20,00 EUR', '30,00 EUR'):
        assert part in notice['body']
    assert 'U1,' not in notice['body']


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_') and callable(test):
            test()
            print(f'OK: {name}')
