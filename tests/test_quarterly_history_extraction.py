"""Regression tests for quarterly tax-year XMLs with prior-year history."""
import contextlib
from collections import Counter
import io
import os
import re
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from extract_ibkr_data import FX_LEDGER_CSV, FlexExportError
from ibkr_dates import coverage_start, covers_year_start
from tests.helpers import extract, read_csv


def write_xml(tmp, name, from_date, to_date, body):
    path = os.path.join(tmp, name)
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse>
  <FlexStatements count="1">
    <FlexStatement accountId="U123" fromDate="{from_date}" toDate="{to_date}">
      <AccountInformation accountId="U123" name="Synthetic" currency="EUR" />
      {body}
    </FlexStatement>
  </FlexStatements>
</FlexQueryResponse>
"""
    with open(path, "w", encoding="utf-8") as f:
        f.write(xml)
    return path


def test_mixed_period_formats_sort_and_normalize_quarterly_xmls():
    with tempfile.TemporaryDirectory() as tmp:
        q1 = write_xml(tmp, "q1.xml", "2025-01-01", "2025-03-31", """
      <StmtFunds>
        <StatementOfFunds transactionID="Q1" levelOfDetail="Detail"
               activityCode="DIV" date="2025-02-15" reportDate="2025-02-15"
               currency="EUR" amount="10" fxRateToBase="1" />
      </StmtFunds>
""")
        q2 = write_xml(tmp, "q2.xml", "20250401", "20250630", """
      <StmtFunds>
        <StatementOfFunds transactionID="Q2" levelOfDetail="Detail"
               activityCode="DIV" date="20250515" reportDate="20250515"
               currency="EUR" amount="20" fxRateToBase="1" />
      </StmtFunds>
""")
        out_dir = os.path.join(tmp, "out")
        extract([q2, q1], out_dir)

        funds = read_csv(out_dir, "statement_of_funds.csv")
        assert [row["transactionID"] for row in funds] == ["Q1", "Q2"]
        assert [row["reportDate"] for row in funds] == [
            "2025-02-15", "2025-05-15",
        ]
        account_info = read_csv(out_dir, "account_info.csv")
        assert account_info[0]["tax_year"] == "2025"


def test_quarterly_tax_year_with_history_keeps_tax_year_sections():
    with tempfile.TemporaryDirectory() as tmp:
        history = write_xml(tmp, "history_2024.xml", "2024-01-01", "2024-12-31", """
      <Trades>
        <Trade tradeID="HIST_OPT_SELL" levelOfDetail="EXECUTION" assetCategory="OPT"
               transactionType="ExchTrade" buySell="SELL" quantity="-1"
               symbol="SYN 100 P" conid="900" underlyingSymbol="SYN"
               dateTime="2024-12-20 10:00:00"
               tradeDate="2024-12-20" reportDate="2024-12-20"
               closePrice="1.00" fifoPnlRealized="0" cost="-100"
               transactionID="HIST_OPT_SELL" tradePrice="1.00"
               underlyingConid="9000" openCloseIndicator="O" />
      </Trades>
      <StmtFunds>
        <StatementOfFunds transactionID="HIST_DIV" levelOfDetail="Detail"
               activityDescription="Dividends" date="2024-06-01"
               currency="USD" amount="50" fxRateToBase="0.92" />
        <StatementOfFunds transactionID="FX_HIST" levelOfDetail="Currency"
               activityDescription="Starting Balance" date="2024-12-31"
               currency="USD" amount="1000" balance="1000" fxRateToBase="0.92" />
      </StmtFunds>
      <ConversionRates>
        <ConversionRate reportDate="2024-12-20" fromCurrency="USD"
               toCurrency="EUR" rate="0.92" />
      </ConversionRates>
""")
        q1 = write_xml(tmp, "q1_2025.xml", "2025-01-01", "2025-03-31", """
      <StmtFunds>
        <StatementOfFunds transactionID="DIV_Q1" levelOfDetail="Detail"
               activityDescription="Dividends" date="2025-02-15"
               currency="USD" amount="100" fxRateToBase="0.90" />
        <StatementOfFunds transactionID="FX_Q1" levelOfDetail="Currency"
               activityDescription="Currency Conversion" date="2025-02-01"
               currency="USD" amount="200" balance="1200" fxRateToBase="0.91" />
      </StmtFunds>
      <SecuritiesInfo>
        <SecurityInfo conid="1" isin="US0000000001" symbol="DIV"
               assetCategory="STK" />
      </SecuritiesInfo>
      <ConversionRates>
        <ConversionRate reportDate="2025-02-15" fromCurrency="USD"
               toCurrency="EUR" rate="0.90" />
      </ConversionRates>
""")
        q2 = write_xml(tmp, "q2_2025.xml", "2025-04-01", "2025-06-30", """
      <Trades>
        <Trade tradeID="BUY_Q2" levelOfDetail="EXECUTION" assetCategory="STK"
               transactionType="ExchTrade" buySell="BUY" quantity="10"
               symbol="DIV" conid="1" dateTime="2025-04-10 10:00:00"
               tradeDate="2025-04-10" reportDate="2025-04-10"
               closePrice="90" fifoPnlRealized="0"
               transactionID="BUY_Q2" tradePrice="90" />
        <Trade levelOfDetail="CLOSED_LOT" assetCategory="STK" currency="USD"
               symbol="DIV" openDateTime="2025-04-10 10:00:00"
               dateTime="2025-06-15 10:00:00" reportDate="2025-06-15"
               quantity="10" cost="900" fifoPnlRealized="100"
               fxRateToBase="0.93" />
      </Trades>
""")
        q4 = write_xml(tmp, "q4_2025.xml", "2025-10-01", "2025-12-31", """
      <Trades>
        <Trade tradeID="SELL_Q4" levelOfDetail="EXECUTION" assetCategory="STK"
               transactionType="ExchTrade" buySell="SELL" quantity="-10"
               symbol="DIV" conid="1" dateTime="2025-11-20 10:00:00"
               tradeDate="2025-11-20" reportDate="2025-11-20"
               closePrice="100" fifoPnlRealized="100"
               transactionID="SELL_Q4" tradePrice="100" />
      </Trades>
      <StmtFunds>
        <StatementOfFunds transactionID="INT_Q4" levelOfDetail="Detail"
               activityDescription="Interest" date="2025-11-01"
               currency="USD" amount="10" fxRateToBase="0.94" />
      </StmtFunds>
""")

        out_dir = os.path.join(tmp, "out")
        extract([q4, q1, history, q2], out_dir)

        funds = read_csv(out_dir, "statement_of_funds.csv")
        fund_ids = {row.get("transactionID") for row in funds}
        assert "DIV_Q1" in fund_ids, "Q1 steuerjahr-Dividende fehlt"
        assert "INT_Q4" in fund_ids, "Q4 steuerjahr-Zins fehlt"
        assert "HIST_DIV" not in fund_ids, "Vorjahres-Dividende wurde als Steuerjahr-Fund gemergt"

        trades = read_csv(out_dir, "trades.csv")
        trade_ids = {row.get("tradeID") for row in trades}
        assert {"HIST_OPT_SELL", "BUY_Q2", "SELL_Q4"} <= trade_ids

        closed_lots = read_csv(out_dir, "closed_lots.csv")
        assert any(row.get("symbol") == "DIV" for row in closed_lots), "Q2 CLOSED_LOT fehlt"

        fx_rows = read_csv(out_dir, "fx_transactions.csv")
        fx_ids = {row.get("transactionID") for row in fx_rows}
        assert {"FX_HIST", "FX_Q1"} <= fx_ids

        account_info = read_csv(out_dir, "account_info.csv")
        assert account_info[0].get("tax_year") == "2025"


def test_repeated_transaction_id_keeps_every_ledger_row():
    """IBKR vergibt dieselbe transactionID fuer Folgebuchungen derselben Position.

    Realfall: alle taeglichen MTM-Abrechnungen eines Futures teilen sich eine ID
    (40+ Zeilen "... Position MTM"), und auch am selben Tag kollidieren fachlich
    verschiedene Buchungen. Ein Dedupe ueber die ID allein loeschte diese Zeilen
    und verfaelschte den kumulierten Saldo.
    """
    with tempfile.TemporaryDirectory() as tmp:
        history = write_xml(tmp, "history_2024.xml", "2024-01-01", "2024-12-31", """
      <StmtFunds>
        <StatementOfFunds transactionID="SB" levelOfDetail="Currency"
               activityDescription="Starting Balance" date="2024-01-01"
               currency="USD" amount="0" balance="0" fxRateToBase="0.92" />
        <StatementOfFunds transactionID="MTM1" levelOfDetail="Currency"
               activityCode="ADJ" activityDescription="M6E 18MAR24 Position MTM"
               date="2024-12-30" currency="USD" amount="-100" balance="-100"
               fxRateToBase="0.92" />
      </StmtFunds>
""")
        # Gleiche ID, gleicher Tag, andere Buchung + gleiche ID an Folgetagen.
        current = write_xml(tmp, "tax_2025.xml", "2025-01-01", "2025-12-31", """
      <StmtFunds>
        <StatementOfFunds transactionID="MTM1" levelOfDetail="Currency"
               activityCode="ADJ" activityDescription="M6E 18MAR24 Position MTM"
               date="2025-01-02" currency="USD" amount="-250" balance="-350"
               fxRateToBase="0.91" />
        <StatementOfFunds transactionID="MTM1" levelOfDetail="Currency"
               activityCode="ADJ" activityDescription="M6E 18MAR24 Position MTM"
               date="2025-01-03" currency="USD" amount="400" balance="50"
               fxRateToBase="0.91" />
        <StatementOfFunds transactionID="SAMEDAY" levelOfDetail="Currency"
               activityCode="" activityDescription="USD Borrow Fees for Dec-2024"
               date="2025-01-06" currency="USD" amount="-19.63" balance="30.37"
               fxRateToBase="0.91" />
        <StatementOfFunds transactionID="SAMEDAY" levelOfDetail="Currency"
               activityCode="CINT" activityDescription="SYEP Interest"
               date="2025-01-06" currency="USD" amount="1.82" balance="32.19"
               fxRateToBase="0.91" />
      </StmtFunds>
""")
        out_dir = os.path.join(tmp, "out")
        extract([current, history], out_dir)

        rows = [r for r in read_csv(out_dir, FX_LEDGER_CSV)
                if r["kind"] == "booking"]
        assert Counter(r["transactionID"] for r in rows) == {
            "MTM1": 3, "SAMEDAY": 2}
        # Der kumulierte Saldo trifft IBKRs gemeldeten Endstand.
        total = sum(float(r["amount"]) for r in rows)
        assert abs(total - 32.19) < 0.01, f"Saldo-Kumulation: erwartet 32.19, ist {total}"


def test_identical_fills_lots_and_fx_rows_all_count():
    """F4: gleicher Zeitstempel/Menge ist keine eindeutige Buchungs-ID."""
    trade = '''<Trade levelOfDetail="EXECUTION" assetCategory="STK"
        symbol="TEST" conid="2" isin="US0000000001" currency="USD" buySell="SELL"
        dateTime="2025-02-03 10:00:00" quantity="-2" closePrice="100"
        fifoPnlRealized="10" ibCommission="-1"
        transactionID="9001" tradePrice="100" />'''
    lot = '''<Lot levelOfDetail="CLOSED_LOT" assetCategory="STK"
        symbol="TEST" openDateTime="2025-01-02 10:00:00"
        dateTime="2025-02-03 10:00:00" quantity="2"
        transactionID="L1" cost="-190" fifoPnlRealized="10" />'''
    fx = '''<FxTransaction levelOfDetail="TRANSACTION"
        reportDate="2025-02-03" dateTime="2025-02-03 10:00:00"
        functionalCurrency="EUR" fxCurrency="USD" quantity="-200"
        realizedPL="13.22" cost="-190" proceeds="200" code="C" />'''
    body = (
        '<Trades>' + trade * 2
        + trade.replace('fifoPnlRealized="10"', 'fifoPnlRealized="11"')
        + trade.replace('ibCommission="-1"', 'ibCommission="-2"')
        + lot * 2 + lot.replace('transactionID="L1"', 'transactionID="L2"')
        + '</Trades><FxTransactions>' + fx * 2
        + fx.replace('realizedPL="13.22"', 'realizedPL="15"')
        + '</FxTransactions>'
    )
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, 'out')
        extract([write_xml(tmp, 'q1.xml', '2025-01-01', '2025-03-31', body)], out)
        for name, expected in [('trades.csv', 4), ('closed_lots.csv', 3),
                               ('fx_realized_pnl.csv', 3)]:
            assert len(read_csv(out, name)) == expected, name


def test_quarterly_fx_totals_match_one_export():
    """F4: gleiche Fills bleiben zahlungswirksam, in jeder Aufteilung der Exporte."""
    from calculate_tax_report import calculate_tax
    from run_tests import compute_user_facing

    def fx_body(day):
        row = f'''<FxTransaction levelOfDetail="TRANSACTION"
            reportDate="{day}" dateTime="{day} 10:00:00"
            functionalCurrency="EUR" fxCurrency="USD" quantity="-200"
            realizedPL="13.22" code="C" />'''
        return '<FxTransactions>' + row * 2 + '</FxTransactions>'

    with tempfile.TemporaryDirectory() as tmp:
        q1 = write_xml(tmp, 'q1.xml', '2025-01-01', '2025-03-31', fx_body('2025-02-03'))
        q2 = write_xml(tmp, 'q2.xml', '2025-04-01', '2025-06-30', fx_body('2025-05-03'))
        annual_body = (fx_body('2025-02-03')[:-len('</FxTransactions>')]
                       + fx_body('2025-05-03')[len('<FxTransactions>'):])
        annual = write_xml(tmp, 'annual.xml', '2025-01-01', '2025-06-30', annual_body)
        history = write_xml(tmp, 'history.xml', '2024-01-01', '2024-12-31', '')
        reports = []
        for mode, paths in [('single', [annual]), ('quarters', [q2, q1]),
                            ('history', [history, q2, q1])]:
            out = os.path.join(tmp, mode)
            extract(paths, out)
            with contextlib.redirect_stdout(io.StringIO()):
                report = calculate_tax(out)
            assert len(read_csv(out, 'fx_realized_pnl.csv')) == 4, mode
            assert abs(report['fx_total_gain'] - 52.88) < 1e-9, mode
            reports.append(compute_user_facing(report))
        assert all(r == reports[0] for r in reports), reports


def test_identical_history_fills_survive_the_merge():
    """F3b: jede Zeile des Vorjahres-Exports ist eine eigene Ausfuehrung."""
    from calculate_tax_report import _dedupe_trades

    fill = '''<Trade dateTime="2024-05-06 10:00:00" assetCategory="STK"
        symbol="TEST" conid="3" isin="US0000000001" buySell="SELL" quantity="-100"
        closePrice="60" fifoPnlRealized="-129" ibCommission="-1"
        transactionID="9001" tradePrice="60" />'''
    variant = fill.replace('ibCommission="-1"', 'ibCommission="-2"')
    identified = fill.replace('<Trade ', '<Trade tradeID="KNOWN" ')
    with tempfile.TemporaryDirectory() as tmp:
        main = write_xml(tmp, 'main.xml', '2025-01-01', '2025-12-31',
                         '<Trades><Trade tradeID="CURRENT" symbol="CUR" '
                         'conid="5" transactionID="CURRENT" tradePrice="1" '
                         'dateTime="2025-02-03 10:00:00" /></Trades>')
        full = write_xml(tmp, 'full.xml', '2024-01-01', '2024-12-31',
                         '<Trades>' + fill * 3 + variant + identified + '</Trades>')
        out = os.path.join(tmp, 'out')
        extract([main, full], out)
        rows = read_csv(out, 'trades.csv')
        assert Counter(r['ibCommission'] for r in rows if not r['tradeID']) == {
            '-1': 3, '-2': 1}
        trades, duplicates = _dedupe_trades(rows)
        assert len(trades) == 6 and duplicates == 0


def test_overlapping_exports_of_one_account_are_rejected():
    """Dieselben Buchungen in zwei Dateien zaehlten doppelt. Ein Zeitraum, der
    nur bis in den Dezember des Vorjahres zurueckreicht, bucht dort nichts und
    darf neben dem Vorjahres-Export stehen."""
    def periods(tmp, *spans):
        return [write_xml(tmp, f'{i}.xml', *span, '')
                for i, span in enumerate(spans)]

    year_2024 = ('2024-01-01', '2024-12-31')
    q1, q2 = ('2025-01-01', '2025-03-31'), ('2025-04-01', '2025-06-30')
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, 'out')
        for spans in ([q2, q1], [year_2024, ('2025-01-01', '2025-12-31')],
                      [year_2024, ('2024-12-31', '2025-12-31')]):
            extract(periods(tmp, *spans), out)
        for spans in ([q1, q1], [q2, ('2025-01-01', '2025-04-15')],
                      [q1, year_2024, year_2024],
                      [('2024-12-01', '2025-02-01'), ('2025-01-01', '2025-05-01')]):
            try:
                extract(periods(tmp, *spans), out)
            except FlexExportError as exc:
                assert 'Überlappende Berichtszeiträume' in str(exc)
                assert '.xml (' in str(exc) and 'ohne Überschneidung' in str(exc)
            else:
                raise AssertionError(f'Überlappung nicht erkannt: {spans}')


def test_anonymous_trade_totals_match_one_export():
    """F3b: drei identische ETF-Fills erreichen Rechnung und Formularwerte."""
    from calculate_tax_report import calculate_tax
    from run_tests import compute_user_facing

    fill = '''<Trade accountId="U123" assetCategory="STK" subCategory="ETF"
        symbol="VWOB" conid="4" isin="US9219468850" currency="USD"
        dateTime="2025-03-03 10:00:00"
        buySell="SELL" openCloseIndicator="C" quantity="-100" closePrice="60.37"
        fifoPnlRealized="-129.014815" fxRateToBase="0.91973"
        transactionType="ExchTrade" multiplier="1"
        transactionID="9001" tradePrice="60.37" />'''
    with tempfile.TemporaryDirectory() as tmp:
        annual = write_xml(tmp, 'annual.xml', '2025-01-01', '2025-12-31',
                           '<Trades>' + fill * 3 + '</Trades>')
        q1 = write_xml(tmp, 'q1.xml', '2025-01-01', '2025-03-31',
                       '<Trades>' + fill * 3 + '</Trades>')
        q2 = write_xml(tmp, 'q2.xml', '2025-04-01', '2025-12-31', '')
        history = write_xml(tmp, 'history.xml', '2024-01-01', '2024-12-31',
                            '<Trades>' + fill.replace('2025-03-03', '2024-03-03') * 3
                            + '</Trades>')
        reports = []
        for mode, paths in [('single', [annual]), ('quarters', [q1, q2]),
                            ('history', [history, annual]),
                            ('quarter_history', [history, q1, q2])]:
            out = os.path.join(tmp, mode)
            extract(paths, out)
            with contextlib.redirect_stdout(io.StringIO()):
                report = calculate_tax(out)
            expected_loss = 3 * -129.014815 * 0.91973
            fund = report['kap_inv']['etf_by_isin']['US9219468850']
            assert abs(fund['loss'] - expected_loss) < 1e-9, (mode, fund)
            assert len(report['trade_details']) == 3, mode
            from ui_model import build_view_model
            detail, = build_view_model(report, {})['kap_inv_form']['details']
            assert detail['sale_line'] == 26
            assert abs(detail['sale_raw_eur'] - expected_loss) < 1e-9
            final = compute_user_facing(report)
            assert abs(final['etf_net_taxable'] - expected_loss) < 1e-9
            reports.append(final)
        assert all(r == reports[0] for r in reports), reports


def test_anonymous_history_fills_keep_full_prior_year_premium():
    """Drei gleiche Vorjahresverkaeufe sind drei Praemien."""
    from calculate_tax_report import calculate_tax
    from run_tests import compute_user_facing

    opening = '''<Trade accountId="U123" assetCategory="OPT" conid="123"
        underlyingConid="1230"
        underlyingSymbol="SYN" symbol="SYN 100 P" strike="100" putCall="P"
        expiry="2025-12-19" currency="EUR" dateTime="2024-12-20 10:00:00"
        buySell="SELL" openCloseIndicator="O" quantity="-1" tradePrice="2"
        closePrice="2" fifoPnlRealized="0" cost="-199" fxRateToBase="1"
        ibCommission="-1" transactionType="ExchTrade" multiplier="100"
        transactionID="9001" />'''
    closing = opening.replace('2024-12-20', '2025-01-10').replace(
        'buySell="SELL" openCloseIndicator="O" quantity="-1"',
        'buySell="BUY" openCloseIndicator="C" quantity="3"').replace(
        'tradePrice="2"', 'tradePrice="1"').replace(
        'fifoPnlRealized="0" cost="-199"', 'fifoPnlRealized="297" cost="597"').replace(
        'ibCommission="-1"', 'ibCommission="0"').replace('9001', '9002')
    with tempfile.TemporaryDirectory() as tmp:
        history = write_xml(tmp, 'history.xml', '2024-01-01', '2024-12-31',
                            '<Trades>' + opening * 3 + '</Trades>')
        main = write_xml(tmp, 'main.xml', '2025-01-01', '2025-12-31',
                         '<Trades>' + closing + '</Trades>')
        out = os.path.join(tmp, 'out')
        extract([main, history], out)
        with contextlib.redirect_stdout(io.StringIO()):
            report = calculate_tax(out)
        # 3 * (2 EUR * 100 - 1 EUR Gebuehr) = 597 EUR Vorjahrespraemie.
        # IBKR-PnL 297 EUR - 597 EUR = -300 EUR Glattstellung im Steuerjahr.
        assert len(read_csv(out, 'trades.csv')) == 4
        assert report['audit']['prior_zufluss_correction_eur'] == 597
        assert compute_user_facing(report)['zeile_19'] == -300
        assert not report['audit']['zufluss_unmatched']


def test_unusable_files_are_rejected_with_name_and_remedy():
    for content, reason in (
            ("", "keine lesbare XML-Datei"),
            ("<FlexQueryResponse>", "keine lesbare XML-Datei"),
            ('<root><AccountInformation currency="EUR" /></root>',
             "kein Flex-Query-Export von IBKR"),
            ('<FlexQueryResponse><FlexStatement accountId="U1" '
             'fromDate="irgendwann" toDate="2025-12-31" /></FlexQueryResponse>',
             "keinen gültigen Berichtszeitraum")):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "datei.xml")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(content)
            try:
                extract([path], os.path.join(tmp, "out"))
            except FlexExportError as exc:
                assert reason in str(exc) and "datei.xml" in str(exc)
                assert "Bitte" in str(exc), exc
            else:
                raise AssertionError(f"nicht abgewiesen: {content!r}")


def test_statement_coverage_starts_after_the_last_gap():
    """Der Beginn der lueckenlosen Abdeckung entscheidet, ob eine
    Netto-Erstattung ohne Ausschuettung im Export einem Vorjahr zugeordnet
    werden darf (Quartalsexport: Ausschuettung im Quartal davor)."""
    periods = {
        "q1": ("2025-01-01", "2025-03-31"), "q2": ("2025-04-01", "2025-06-30"),
        "q3": ("2025-07-01", "2025-09-30"), "q4": ("2025-10-01", "2025-12-31"),
    }
    with tempfile.TemporaryDirectory() as tmp:
        paths = {
            name: write_xml(tmp, f"{name}.xml", start, end, f"""
      <StmtFunds>
        <StatementOfFunds transactionID="{name}" levelOfDetail="BaseCurrency"
               activityCode="DIV" date="{start}" reportDate="{start}"
               currency="EUR" amount="10" fxRateToBase="1" />
      </StmtFunds>
""")
            for name, (start, end) in periods.items()
        }

        def coverage(names):
            out_dir = tempfile.mkdtemp(dir=tmp)
            extract([paths[n] for n in names], out_dir)
            info = read_csv(out_dir, "account_info.csv")[0]
            return info["statement_coverage_from"]

        assert coverage(["q2"]) == "2025-04-01"
        assert coverage(["q1", "q2", "q3", "q4"]) == "2025-01-01"
        assert coverage(["q4", "q2", "q3"]) == "2025-04-01"
        assert coverage(["q1", "q3", "q4"]) == "2025-07-01", "Luecke Q2"

    # Wochenenden und Neujahr unterbrechen die Abdeckung nicht.
    assert coverage_start([("2025-01-01", "2025-04-04"),
                           ("2025-04-07", "2025-06-30")]) == "2025-01-01"
    assert coverage_start([("2025-01-01", "2025-03-31"),
                           ("2025-04-07", "2025-06-30")]) == "2025-04-07"
    assert coverage_start([]) == ""
    assert covers_year_start("2025-01-01", 2025)
    assert covers_year_start("2024-12-31", 2025)
    assert covers_year_start("2022-01-03", 2022), "1.1. Samstag, 2.1. Sonntag"
    assert covers_year_start("2025-01-02", 2025), "nur Neujahr davor"
    assert not covers_year_start("2025-01-03", 2025), "2.1.2025 war Handelstag"
    assert not covers_year_start("", 2025)


def test_corporate_actions_section_must_be_in_every_export():
    """Issue #98: Ohne Sektion CorporateActions bleibt ein Split zwischen
    Andienung und Verkauf unsichtbar. Fehlt sie in einem der Exporte, wird das
    gemeldet; eine leere, aber ausgewählte Sektion zählt als vorhanden."""
    with tempfile.TemporaryDirectory() as tmp:
        with_ca = write_xml(tmp, "with.xml", "2025-01-01", "2025-06-30",
                            "<CorporateActions />")
        q2_with = write_xml(tmp, "q2.xml", "2025-07-01", "2025-12-31",
                            "<CorporateActions />")
        q2_without = write_xml(tmp, "q2_ohne.xml", "2025-07-01",
                               "2025-12-31", "")
        history_with = write_xml(tmp, "h.xml", "2024-01-01", "2024-12-31",
                                 "<CorporateActions />")
        history_without = write_xml(tmp, "h_ohne.xml", "2024-01-01",
                                    "2024-12-31", "")
        full_with = write_xml(tmp, "full.xml", "2025-01-01", "2025-12-31",
                              "<CorporateActions />")

        def flag(*paths):
            out_dir = tempfile.mkdtemp(dir=tmp)
            extract(paths, out_dir)
            info = read_csv(out_dir, "account_info.csv")[0]
            return info["corporate_actions_section"]

        assert flag(with_ca) == "present"
        assert flag(q2_without) == "missing"
        assert flag(with_ca, q2_with) == "present"
        assert flag(with_ca, q2_without) == "missing"
        assert flag(history_with, full_with) == "present"
        assert flag(history_without, full_with) == "missing", \
            "Vorjahres-Export ohne Sektion"


def test_closed_lots_carry_their_closing_execution():
    """Die Lots stehen im XML direkt hinter ihrer schließenden Ausführung;
    die transactionID des Lots zeigt auf die Eröffnung. Zwei Verkäufe
    derselben Sekunde: Jedes Lot erhält die transactionID seiner
    Ausführung (Tageskurs-Bruttozuordnung je Ausführung). Folgt ein Lot
    einer Ausführung eines anderen Instruments, bleibt das Feld leer."""
    def trade(tx, qty, conid="2"):
        return (f'<Trade levelOfDetail="EXECUTION" assetCategory="STK" '
                f'symbol="TEST" conid="{conid}" tradePrice="1" currency="USD" '
                f'buySell="SELL" dateTime="2025-02-03 10:00:00" '
                f'quantity="{qty}" transactionID="{tx}" tradeID="{tx}" '
                f'fifoPnlRealized="0" />')

    def lot(open_tx, qty):
        return (f'<Lot levelOfDetail="CLOSED_LOT" assetCategory="STK" '
                f'symbol="TEST" conid="2" currency="USD" '
                f'openDateTime="2025-01-02 10:00:00" '
                f'dateTime="2025-02-03 10:00:00" quantity="{qty}" '
                f'transactionID="{open_tx}" />')

    order = ('<Order levelOfDetail="ORDER" assetCategory="STK" '
             'symbol="TEST" conid="2" dateTime="2025-02-03 10:00:00" />')
    body = ('<Trades>' + order + trade("E1", -15) + lot("O1", 10)
            + lot("O2", 5) + order + trade("E2", -5) + lot("O3", 5)
            + trade("E3", -1, conid="9") + lot("O4", 1) + '</Trades>')
    expected = {"O1": "E1", "O2": "E1", "O3": "E2", "O4": ""}
    # Ohne das Feld Level of Detail erkennt nur der Elementname ein Lot.
    for xml in (body, re.sub(r'levelOfDetail="[A-Z_]+" ', '', body)):
        with tempfile.TemporaryDirectory() as tmp:
            main = write_xml(tmp, "main.xml", "2025-01-01", "2025-12-31", xml)
            extract([main], tmp)
            lots = read_csv(tmp, "closed_lots.csv")
            assert {row["transactionID"]: row["closingTransactionID"]
                    for row in lots} == expected
            assert len(read_csv(tmp, "trades.csv")) == 3
