"""Regression tests for verified fund, ETN and partnership routing."""
import contextlib
import csv
import io
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from calculate_tax_report import calculate_tax, get_no_invstg_summary
from ui_model import build_view_model
from etf_classification import (
    ETF_CLASSIFICATION,
    ETF_CLASSIFICATION_REVIEW,
    PRODUCT_CLASSIFICATION_EVIDENCE,
    get_classification,
    get_etf_info,
    get_routing_classification,
    get_teilfreistellung,
    is_valid_isin,
    requires_classification_review,
)


QYLD_ISIN = "US37954Y4834"
BRNT_ISIN = "JE00B78CGV99"
AIGI_ISIN = "GB00B15KYG56"
AIGA_ISIN = "GB00B15KYH63"
GLD_ISIN = "US78463V1070"
VXX_ISIN = "US06748M1962"
IBIT_ISIN = "US46438F1012"
USO_ISIN = "US91232N2071"
UNG_ISIN = "US9123184098"
UNKNOWN_ISIN = "DE0000000001"


def calculate_fixture(
        trades=None, funds=None, closed_lots=None, conversion_rates=None,
        financial_instruments=None, pnl_summary=None,
        statement_coverage_from=None,
        anlage_so_overrides=None, dba_beta=False, no_invstg_overrides=None):
    trades = trades or []
    funds = funds or []
    with tempfile.TemporaryDirectory() as tmp:
        account_row = {
            "currency": "EUR",
            "tax_year": "2025",
            "fx_transactions_count": "0",
        }
        if statement_coverage_from:
            account_row["statement_coverage_from"] = statement_coverage_from
        with open(os.path.join(tmp, "account_info.csv"), "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(account_row.keys()))
            writer.writeheader()
            writer.writerow(account_row)
        if financial_instruments:
            with open(os.path.join(tmp, "financial_instruments.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f, fieldnames=sorted({key for row in financial_instruments for key in row})
                )
                writer.writeheader()
                writer.writerows(financial_instruments)
        if pnl_summary:
            with open(os.path.join(tmp, "pnl_summary.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f, fieldnames=sorted({key for row in pnl_summary for key in row})
                )
                writer.writeheader()
                writer.writerows(pnl_summary)
        if trades:
            with open(os.path.join(tmp, "trades.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f, fieldnames=sorted({key for row in trades for key in row})
                )
                writer.writeheader()
                writer.writerows(trades)
        if funds:
            with open(os.path.join(tmp, "statement_of_funds.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f, fieldnames=sorted({key for row in funds for key in row})
                )
                writer.writeheader()
                writer.writerows(funds)
        if closed_lots:
            with open(os.path.join(tmp, "closed_lots.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f, fieldnames=sorted({key for row in closed_lots for key in row})
                )
                writer.writeheader()
                writer.writerows(closed_lots)
        if conversion_rates:
            with open(os.path.join(tmp, "conversion_rates.csv"), "w", newline="") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=sorted({key for row in conversion_rates for key in row}),
                )
                writer.writeheader()
                writer.writerows(conversion_rates)
        with contextlib.redirect_stdout(io.StringIO()):
            return calculate_tax(
                tmp,
                anlage_so_overrides=anlage_so_overrides,
                dba_wht_beta_enabled=dba_beta,
                no_invstg_overrides=no_invstg_overrides,
            )


def test_qyld_is_aktienfonds_with_30_percent_tfs():
    info = get_etf_info(QYLD_ISIN)
    assert info is not None
    assert info["ticker"] == "QYLD"
    assert info["classification"] == "aktienfonds"
    assert get_teilfreistellung(QYLD_ISIN) == 0.30


def test_qyld_sale_and_distribution_route_to_kap_inv():
    rd = calculate_fixture(
        trades=[{
            "tradeID": "QYLD_SELL",
            "assetCategory": "STK",
            "subCategory": "ETF",
            "transactionType": "ExchTrade",
            "buySell": "SELL",
            "symbol": "QYLD",
            "isin": QYLD_ISIN,
            "quantity": "-100",
            "fifoPnlRealized": "100",
            "fxRateToBase": "1",
            "currency": "EUR",
            "dateTime": "2025-12-15 10:00:00",
            "tradeDate": "2025-12-15",
            "reportDate": "2025-12-15",
        }],
        funds=[
            {
                "activityCode": "DIV",
                "reportDate": "2025-12-01",
                "date": "2025-12-01",
                "amount": "50",
                "currency": "EUR",
                "subCategory": "ETF",
                "isin": QYLD_ISIN,
                "symbol": "QYLD",
            },
            {
                "activityCode": "WHT",
                "reportDate": "2025-12-01",
                "date": "2025-12-01",
                "amount": "-7.5",
                "currency": "EUR",
                "subCategory": "ETF",
                "isin": QYLD_ISIN,
                "symbol": "QYLD",
            },
        ],
    )

    kap_inv = rd["kap_inv"]
    qyld = kap_inv["etf_by_isin"][QYLD_ISIN]
    assert rd["zeile_19_netto_eur"] == 0
    assert round(kap_inv["etf_gain_raw_eur"], 2) == 100.00
    assert round(kap_inv["etf_dividends_raw_eur"], 2) == 50.00
    assert round(qyld["gain_taxable"], 2) == 70.00
    assert round(qyld["div_taxable"], 2) == 35.00
    # Standardmodus vor der optionalen DBA-Beta: Rohsteuer × (1 - TFS).
    assert round(qyld["wht_anrechenbar"], 2) == -5.25
    assert round(kap_inv["etf_wht_anrechenbar_eur"], 2) == 5.25
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 5.25
    assert round(kap_inv["etf_net_taxable_eur"], 2) == 105.00
    form_lines = {line["line"]: line for line in build_view_model(rd, {})["kap_inv_form"]["lines"]}
    assert round(form_lines[4]["amount_raw_eur"], 2) == 50.00
    assert round(form_lines[4]["taxable_control_eur"], 2) == 35.00
    assert round(form_lines[14]["amount_raw_eur"], 2) == 100.00
    assert build_view_model(rd, {})["kap_inv_form"]["status"] == "advance_lump_sum_review_required"


def test_gld_is_verified_other_fund_without_quarantine():
    assert get_classification(GLD_ISIN) == "sonstiger_fonds"
    assert get_teilfreistellung(GLD_ISIN) == 0.0
    assert not requires_classification_review(GLD_ISIN)
    info = get_etf_info(GLD_ISIN)
    assert info["ticker"] == "GLD"
    assert info["evidence"]["status"] == "verified"
    assert "§ 1 Abs. 2" in info["evidence"]["invstg_basis"]


def test_active_classifications_have_valid_isins_and_audited_special_cases():
    assert all(is_valid_isin(isin) for isin in ETF_CLASSIFICATION)
    assert ETF_CLASSIFICATION_REVIEW == {}
    assert all(
        evidence["classification"] == get_classification(isin)
        for isin, evidence in PRODUCT_CLASSIFICATION_EVIDENCE.items()
    )
    for lp_isin in ("US91232N2071", "US9123184098"):  # USO, UNG
        assert not requires_classification_review(lp_isin)
        assert get_routing_classification(lp_isin) == "personengesellschaft"
    assert get_classification("US46641Q3323") == "aktienfonds"  # JEPI
    assert get_classification("US46654Q2030") == "aktienfonds"  # JEPQ
    for other_fund in ("US74347W6012", "US74347W3530", "US9129087964"):
        assert get_classification(other_fund) == "sonstiger_fonds"
        assert not requires_classification_review(other_fund)


def test_ibit_routes_to_kap_inv_without_old_no_invstg_fallback():
    rd = calculate_fixture(funds=[{
        "activityCode": "DIV",
        "reportDate": "2025-12-01",
        "date": "2025-12-01",
        "amount": "20",
        "currency": "EUR",
        "subCategory": "ETF",
        "isin": IBIT_ISIN,
        "symbol": "IBIT",
    }])

    assert IBIT_ISIN in rd["kap_inv"]["etf_by_isin"]
    summary = get_no_invstg_summary(rd)
    assert IBIT_ISIN not in summary
    assert round(rd["kap_inv"]["etf_dividends_raw_eur"], 2) == 20.00
    assert round(rd["kap_inv"]["etf_dividends_taxable_eur"], 2) == 20.00
    assert rd["zeile_19_netto_eur"] == 0
    assert rd["classification_review_items"] == []


def test_limited_partnership_routes_to_topf2_with_notice():
    rd = calculate_fixture(
        trades=[{
            "tradeID": "USO_SELL", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "SELL", "symbol": "USO", "isin": USO_ISIN,
            "quantity": "-10", "fifoPnlRealized": "100",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2025-12-15 10:00:00", "tradeDate": "2025-12-15",
            "reportDate": "2025-12-15",
        }],
        funds=[
            {
                "activityCode": "DIV", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "100", "currency": "EUR",
                "subCategory": "ETF", "isin": USO_ISIN, "symbol": "USO",
            },
            {
                "activityCode": "WHT", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "-37", "currency": "EUR",
                "subCategory": "ETF", "isin": USO_ISIN, "symbol": "USO",
            },
            {
                "activityCode": "INTR", "reportDate": "2025-12-02",
                "date": "2025-12-02", "amount": "5", "currency": "EUR",
                "subCategory": "ETF", "isin": USO_ISIN, "symbol": "USO",
            },
        ],
        dba_beta=True,
    )

    assert USO_ISIN not in rd["kap_inv"]["etf_by_isin"]
    summary = get_no_invstg_summary(rd)
    assert USO_ISIN not in summary
    assert round(rd["options_gain_eur"], 2) == 100.00
    assert round(rd["dividends_eur"], 2) == 100.00
    assert round(rd["interest_eur"], 2) == 5.00
    assert round(rd["topf_2_sonstiges_netto"], 2) == 205.00
    assert round(rd["zeile_19_netto_eur"], 2) == 205.00
    # US-PTP-Quellensteuer (hier 37 % > 25-%-Grenze § 32d Abs. 5 EStG) darf
    # nicht ungeprueft in Zeile 41 angerechnet werden.
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 0.00
    assert round(rd["audit"]["partnership_gain"], 2) == 100.00
    assert round(rd["audit"]["partnership_loss"], 2) == 0.00
    assert round(
        rd["topf2_by_category"]["US-Personengesellschaften (LP/PTP)"]["gain"], 2
    ) == 100.00
    assert rd["trade_details"][0]["topf"] == "Topf2"
    assert rd["classification_review_items"] == []
    item = rd["partnership_tax_items"][USO_ISIN]
    assert item["status"] == "included_in_topf2_with_notice"
    assert item["excluded_from_automatic_tax_calculation"] is False
    assert round(item["observed_trade_pnl_eur"], 2) == 100.00
    assert round(item["observed_trade_gain_eur"], 2) == 100.00
    assert round(item["observed_trade_loss_eur"], 2) == 0.00
    assert round(item["observed_distributions_eur"], 2) == 100.00
    assert round(item["observed_withholding_tax_eur"], 2) == -37.00
    assert round(item["observed_other_cash_eur"], 2) == 5.00
    assert any("K-1/K-3" in document for document in item["required_documents"])


def test_limited_partnership_tageskurs_delta_enters_topf2():
    rd = calculate_fixture(
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "USO", "isin": USO_ISIN, "currency": "USD",
            "quantity": "-10", "cost": "1000", "fifoPnlRealized": "100",
            "openDateTime": "2025-01-15 10:00:00",
            "dateTime": "2025-12-15 10:00:00", "reportDate": "2025-12-15",
        }],
        conversion_rates=[
            {
                "fromCurrency": "USD", "toCurrency": "EUR",
                "reportDate": "2025-01-15", "rate": "0.9",
            },
            {
                "fromCurrency": "USD", "toCurrency": "EUR",
                "reportDate": "2025-12-15", "rate": "1.0",
            },
        ],
    )

    assert "Personengesellschaft" not in rd["fx_correction_by_topf"]
    assert round(rd["fx_correction_by_topf"]["Topf2"], 2) == 100.00
    assert round(rd["fx_correction_total"], 2) == 100.00
    item = rd["partnership_tax_items"][USO_ISIN]
    assert round(item["observed_tageskurs_delta_eur"], 2) == 100.00
    assert round(item["observed_tageskurs_gain_adj_eur"], 2) == 100.00
    assert round(item["observed_tageskurs_loss_adj_eur"], 2) == 0.00
    assert item["excluded_from_automatic_tax_calculation"] is False


def test_tageskurs_adjustment_is_kept_by_category():
    """Jede Korrektur steht unter demselben Namen wie das Ergebnis selbst."""
    def sale(category, symbol, isin="", cost="1000"):
        return {
            "assetCategory": category, "symbol": symbol, "isin": isin,
            "subCategory": "ETF" if category == "STK" else "",
            "currency": "USD", "quantity": "-10", "cost": cost,
            "fifoPnlRealized": "100", "openDateTime": "2025-01-15 10:00:00",
            "dateTime": "2025-12-15 10:00:00", "reportDate": "2025-12-15"}

    rd = calculate_fixture(
        closed_lots=[
            sale("STK", "USO", USO_ISIN), sale("BILL", "B 11/25", cost="2000"),
            sale("BOND", "T 4 2030", cost="3000"), sale("WAR", "WXYZ", cost="4000"),
            sale("FOP", "ESZ5 P5000", cost="5000")],
        conversion_rates=[
            {"fromCurrency": "USD", "toCurrency": "EUR",
             "reportDate": day, "rate": rate}
            for day, rate in (("2025-01-15", "0.9"), ("2025-12-15", "1.0"))])
    # Kurs steigt um 0,10: je 1.000 USD Anschaffungskosten 100 EUR mehr Gewinn.
    assert {label: (round(values["gain"], 2), round(values["loss"], 2))
            for label, values in rd["fx_corr_topf2_by_category"].items()} == {
        "US-Personengesellschaften (LP/PTP)": (100.0, 0.0),
        "T-Bills": (200.0, 0.0), "Anleihen": (300.0, 0.0),
        "Optionsscheine": (400.0, 0.0), "Optionen": (500.0, 0.0)}


def test_limited_partnership_prior_year_only_carried_holding_and_buy_only():
    # Nur historische Trades (nicht im Steuerjahr-Summary / SecuritiesInfo):
    # kein K-1-Hinweis im Folgejahr.
    prior_only = calculate_fixture(
        trades=[{
            "tradeID": "UNG_2024", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "SELL", "symbol": "UNG", "isin": UNG_ISIN,
            "quantity": "-10", "fifoPnlRealized": "50",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2024-11-10 10:00:00", "tradeDate": "2024-11-10",
            "reportDate": "2024-11-10",
        }],
    )
    assert prior_only["partnership_tax_items"] == {}

    # Ueber den Jahreswechsel gehaltener Bestand (nur unrealisierter PnL im
    # Steuerjahr-Summary): K-1-Hinweis bleibt ohne steuerpflichtigen Betrag.
    carried_summary = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        pnl_summary=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "description": "United States Natural Gas Fund LP",
            "isin": UNG_ISIN,
            "realizedSTProfit": "0", "realizedLTProfit": "0",
            "realizedSTLoss": "0", "realizedLTLoss": "0",
            "totalUnrealizedPnl": "120",
        }],
    )
    assert UNG_ISIN in carried_summary["partnership_tax_items"]
    assert carried_summary["partnership_tax_items"][UNG_ISIN]["observed_trade_pnl_eur"] == 0.0
    assert round(carried_summary["zeile_19_netto_eur"], 2) == 0.00

    # Gehaltener Bestand ohne pnl_summary (nur SecuritiesInfo + Vorjahreskauf):
    carried_secinfo = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        trades=[{
            "tradeID": "UNG_BUY_2024", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "BUY", "symbol": "UNG", "isin": UNG_ISIN,
            "quantity": "10", "fifoPnlRealized": "0",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2024-11-10 10:00:00", "tradeDate": "2024-11-10",
            "reportDate": "2024-11-10",
        }],
    )
    assert UNG_ISIN in carried_secinfo["partnership_tax_items"]
    assert round(carried_secinfo["zeile_19_netto_eur"], 2) == 0.00

    # Gehaltener Bestand ohne pnl_summary UND ohne SecuritiesInfo (nur
    # Vorjahreskauf in der Historie): K-1-Hinweis erscheint trotzdem.
    carried_history_only = calculate_fixture(
        trades=[{
            "tradeID": "UNG_BUY_2024_ONLY", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "BUY", "openCloseIndicator": "O",
            "symbol": "UNG", "isin": UNG_ISIN,
            "quantity": "10", "fifoPnlRealized": "0",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2024-11-10 10:00:00", "tradeDate": "2024-11-10",
            "reportDate": "2024-11-10",
        }],
    )
    assert UNG_ISIN in carried_history_only["partnership_tax_items"]
    assert round(carried_history_only["zeile_19_netto_eur"], 2) == 0.00

    # Reine Optionen auf UNG (ohne STK-Bestand): kein K-1-Hinweis.
    opt_only = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        trades=[{
            "tradeID": "UNG_OPT", "assetCategory": "OPT", "subCategory": "",
            "transactionType": "ExchTrade", "buySell": "SELL",
            "symbol": "UNG P15", "underlyingSymbol": "UNG",
            "quantity": "-1", "fifoPnlRealized": "30",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2025-05-10 10:00:00", "tradeDate": "2025-05-10",
            "reportDate": "2025-05-10",
        }],
    )
    assert opt_only["partnership_tax_items"] == {}

    # Eroeffnungskauf im Steuerjahr (fifoPnlRealized=0): K-1-Hinweis erscheint.
    buy_only = calculate_fixture(
        trades=[{
            "tradeID": "UNG_BUY_2025", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "BUY", "symbol": "UNG", "isin": UNG_ISIN,
            "quantity": "10", "fifoPnlRealized": "0",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2025-05-10 10:00:00", "tradeDate": "2025-05-10",
            "reportDate": "2025-05-10",
        }],
    )
    assert UNG_ISIN in buy_only["partnership_tax_items"]
    assert buy_only["partnership_tax_items"][UNG_ISIN]["observed_trade_pnl_eur"] == 0.0
    assert round(buy_only["zeile_19_netto_eur"], 2) == 0.00


def test_limited_partnership_break_even_cross_year_assignment_sale():
    """Verkauf genau zur prämienreduzierten IBKR-Basis (fifoPnlRealized=0)
    muss nach Abzug der bereits im Vorjahr versteuerten Put-Prämie einen
    echten Steuerverlust erzeugen."""
    rd = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        trades=[
            {
                "tradeID": "OPT_SELL_24", "transactionID": "OPT_SELL_24",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "O", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "-1", "tradePrice": "1.9293", "closePrice": "1.9293",
                "proceeds": "192.93", "cost": "-192.93", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2024-12-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2024-11-15 10:00:00", "tradeDate": "2024-11-15",
                "reportDate": "2024-11-15",
            },
            {
                "tradeID": "OPT_ASSIGN_24", "transactionID": "OPT_ASSIGN_24",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "BookTrade", "buySell": "BUY",
                "openCloseIndicator": "C", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "1", "tradePrice": "0", "closePrice": "0",
                "proceeds": "0", "cost": "192.93", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2024-12-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2024-12-20 16:00:00", "tradeDate": "2024-12-20",
                "reportDate": "2024-12-20",
            },
            {
                "tradeID": "UNG_SELL_BE", "transactionID": "UNG_SELL_BE",
                "assetCategory": "STK", "subCategory": "ETF",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "C", "symbol": "UNG",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": UNG_ISIN,
                "quantity": "-100", "tradePrice": "13.0707", "closePrice": "13.0707",
                "proceeds": "1307.07", "cost": "-1307.07", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-03-10 10:00:00", "tradeDate": "2025-03-10",
                "reportDate": "2025-03-10",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN, "currency": "EUR",
            "conid": "9000", "quantity": "100", "cost": "1307.07",
            "fifoPnlRealized": "0", "fxRateToBase": "1",
            "openDateTime": "2024-12-20 16:00:00",
            "dateTime": "2025-03-10 10:00:00", "reportDate": "2025-03-10",
            "closingTransactionID": "UNG_SELL_BE",
        }],
    )
    assert round(rd["options_loss_eur"], 2) == -192.93
    assert round(rd["zeile_22_other_losses_eur"], 2) == 192.93
    assert round(rd["zeile_19_netto_eur"], 2) == -192.93
    assert round(rd["audit"]["partnership_loss"], 2) == -192.93
    assert round(rd["audit"]["cross_year_put_total"], 2) == 192.93
    item = rd["partnership_tax_items"][UNG_ISIN]
    assert round(item["observed_trade_pnl_eur"], 2) == -192.93
    assert round(item["observed_trade_loss_eur"], 2) == -192.93


def test_limited_partnership_break_even_booktrade_and_same_day_binding():
    """(1) Break-even BookTrade-Abgang (z.B. Call-Andienung auf Vorjahres-Put-
    Bestand) mit belegtem CLOSED_LOT erhaelt die Verlustkorrektur.
    (2) Same-Day-Verkauf zum Break-even neben einem separaten +200-EUR-Gewinn:
    Korrektur trifft ueber closingTransactionID den Break-even-Verkauf (+200
    Gewinn, -100 Verlust in Z. 22) und eine Short-Eroeffnung ('O') in derselben
    Sekunde wird nicht als realisierter Trade exportiert."""
    # Fall 1: Break-even BookTrade-Verkauf (Call-Assignment) eines Vorjahres-Puts
    rd_bt = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        trades=[
            {
                "tradeID": "OPT_SELL_24", "transactionID": "OPT_SELL_24",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "O", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "-1", "tradePrice": "1.9293", "closePrice": "1.9293",
                "proceeds": "192.93", "cost": "-192.93", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2024-12-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2024-11-15 10:00:00", "tradeDate": "2024-11-15",
                "reportDate": "2024-11-15",
            },
            {
                "tradeID": "OPT_ASSIGN_24", "transactionID": "OPT_ASSIGN_24",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "BookTrade", "buySell": "BUY",
                "openCloseIndicator": "C", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "1", "tradePrice": "0", "closePrice": "0",
                "proceeds": "0", "cost": "192.93", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2024-12-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2024-12-20 16:00:00", "tradeDate": "2024-12-20",
                "reportDate": "2024-12-20",
            },
            {
                "tradeID": "UNG_BT_CLOSE", "transactionID": "UNG_BT_CLOSE",
                "assetCategory": "STK", "subCategory": "ETF",
                "transactionType": "BookTrade", "buySell": "SELL",
                "openCloseIndicator": "C", "symbol": "UNG",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": UNG_ISIN,
                "quantity": "-100", "tradePrice": "13.0707", "closePrice": "13.0707",
                "proceeds": "1307.07", "cost": "-1307.07", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-03-10 16:00:00", "tradeDate": "2025-03-10",
                "reportDate": "2025-03-10",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN, "currency": "EUR",
            "conid": "9000", "quantity": "100", "cost": "1307.07",
            "fifoPnlRealized": "0", "fxRateToBase": "1",
            "openDateTime": "2024-12-20 16:00:00",
            "dateTime": "2025-03-10 16:00:00", "reportDate": "2025-03-10",
            "closingTransactionID": "UNG_BT_CLOSE",
        }],
    )
    assert round(rd_bt["options_loss_eur"], 2) == -192.93
    assert round(rd_bt["zeile_22_other_losses_eur"], 2) == 192.93

    # Fall 2: Same-Year Put auf UNG (+100 Praemie), angedientes Lot wird zum
    # Break-even verkauft, waehrend am selben Tag ein anderer UNG-Verkauf +200
    # Gewinn erzielt und in derselben Sekunde eine Short-Eroeffnung ('O') liegt.
    rd_same_day = calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN,
        }],
        trades=[
            {
                "tradeID": "OPT_SELL", "transactionID": "OPT_SELL",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "O", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "-1", "tradePrice": "1.00", "closePrice": "1.00",
                "proceeds": "100", "cost": "-100", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2025-06-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2025-05-01 10:00:00", "tradeDate": "2025-05-01",
                "reportDate": "2025-05-01",
            },
            {
                "tradeID": "OPT_ASSIGN", "transactionID": "OPT_ASSIGN",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "BookTrade", "buySell": "BUY",
                "openCloseIndicator": "C", "symbol": "UNG P15",
                "underlyingSymbol": "UNG", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "1", "tradePrice": "0", "closePrice": "0",
                "proceeds": "0", "cost": "100", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2025-06-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2025-06-20 16:00:00", "tradeDate": "2025-06-20",
                "reportDate": "2025-06-20",
            },
            {
                "tradeID": "UNG_GAIN_200", "transactionID": "UNG_GAIN_200",
                "assetCategory": "STK", "subCategory": "ETF",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "C", "symbol": "UNG",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": UNG_ISIN,
                "quantity": "-100", "tradePrice": "16.00", "closePrice": "16.00",
                "proceeds": "1600", "cost": "-1400", "fifoPnlRealized": "200",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-08-01 09:00:00", "tradeDate": "2025-08-01",
                "reportDate": "2025-08-01",
            },
            {
                "tradeID": "UNG_SHORT_OPEN", "transactionID": "UNG_SHORT_OPEN",
                "assetCategory": "STK", "subCategory": "ETF",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "O", "symbol": "UNG",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": UNG_ISIN,
                "quantity": "-50", "tradePrice": "14.00", "closePrice": "14.00",
                "proceeds": "700", "cost": "-700", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-08-01 10:00:00", "tradeDate": "2025-08-01",
                "reportDate": "2025-08-01",
            },
            {
                "tradeID": "UNG_BE_CLOSE", "transactionID": "UNG_BE_CLOSE",
                "assetCategory": "STK", "subCategory": "ETF",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "C", "symbol": "UNG",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": UNG_ISIN,
                "quantity": "-100", "tradePrice": "14.00", "closePrice": "14.00",
                "proceeds": "1400", "cost": "-1400", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-08-01 10:00:00", "tradeDate": "2025-08-01",
                "reportDate": "2025-08-01",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "isin": UNG_ISIN, "currency": "EUR",
            "conid": "9000", "quantity": "100", "cost": "1400",
            "fifoPnlRealized": "0", "fxRateToBase": "1",
            "openDateTime": "2025-06-20 16:00:00",
            "dateTime": "2025-08-01 10:00:00", "reportDate": "2025-08-01",
            "closingTransactionID": "UNG_BE_CLOSE",
        }],
    )
    # +100 Stillhalterpraemie + +200 anderer UNG-Verkauf = +300 Gewinn;
    # Break-even-Verkauf nach Praemienabzug = -100 Verlust in Zeile 22.
    assert round(rd_same_day["options_gain_eur"], 2) == 300.00
    assert round(rd_same_day["options_loss_eur"], 2) == -100.00
    assert round(rd_same_day["zeile_22_other_losses_eur"], 2) == 100.00
    stk_trade_rows = [
        r for r in rd_same_day["trade_details"]
        if r.get("source") == "trades" and r.get("assetCategory") == "STK"
    ]
    # Short-Eroeffnung ('O') darf nicht in trade_details landen.
    assert len(stk_trade_rows) == 2
    assert sorted(round(r["pnl_eur"], 2) for r in stk_trade_rows) == [-100.00, 200.00]


def test_limited_partnership_partial_year_wht_marked_uncredited():
    rd = calculate_fixture(
        statement_coverage_from="2025-04-01",
        funds=[{
            "activityCode": "WHT", "reportDate": "2025-04-10",
            "date": "2025-01-20", "amount": "4", "currency": "EUR",
            "subCategory": "ETF", "isin": UNG_ISIN, "symbol": "UNG",
            "actionID": "ACT-PARTIAL",
            "activityDescription": "UNG Partial Year WHT Refund",
        }],
    )
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 0.00
    unresolved = rd["audit"]["withholding_year_unresolved"]
    assert len(unresolved) == 1
    assert unresolved[0]["uncredited_partnership"] is True


def test_limited_partnership_cli_output_prints_k1_notice():
    with tempfile.TemporaryDirectory() as tmp:
        with open(os.path.join(tmp, "account_info.csv"), "w", newline="") as f:
            writer = csv.DictWriter(
                f, fieldnames=["currency", "tax_year", "fx_transactions_count"]
            )
            writer.writeheader()
            writer.writerow({
                "currency": "EUR", "tax_year": "2025",
                "fx_transactions_count": "0",
            })
        with open(os.path.join(tmp, "statement_of_funds.csv"), "w", newline="") as f:
            writer = csv.DictWriter(
                f, fieldnames=["activityCode", "reportDate", "date", "amount",
                               "currency", "subCategory", "isin", "symbol"]
            )
            writer.writeheader()
            writer.writerow({
                "activityCode": "DIV", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "20", "currency": "EUR",
                "subCategory": "ETF", "isin": UNG_ISIN, "symbol": "UNG",
            })
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            calculate_tax(tmp)
        output = buf.getvalue()
    assert "US-PERSONENGESELLSCHAFTEN (PRÜFHINWEIS · IN TOPF 2 ENTHALTEN)" in output
    assert "UNG" in output and UNG_ISIN in output
    assert "K-1/K-3" in output


def test_limited_partnership_pnl_summary_fallback_routes_to_topf2():
    rd = calculate_fixture(
        pnl_summary=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNG", "description": "United States Natural Gas Fund LP",
            "isin": UNG_ISIN,
            "realizedSTProfit": "80", "realizedLTProfit": "0",
            "realizedSTLoss": "-20", "realizedLTLoss": "0",
        }],
    )
    assert round(rd["options_gain_eur"], 2) == 80.00
    assert round(rd["options_loss_eur"], 2) == -20.00
    assert round(rd["zeile_19_netto_eur"], 2) == 60.00
    assert round(rd["audit"]["partnership_gain"], 2) == 80.00
    assert round(rd["audit"]["partnership_loss"], 2) == -20.00
    item = rd["partnership_tax_items"][UNG_ISIN]
    assert round(item["observed_trade_pnl_eur"], 2) == 60.00
    assert round(item["observed_trade_gain_eur"], 2) == 80.00
    assert round(item["observed_trade_loss_eur"], 2) == -20.00


def test_limited_partnership_prior_year_withholding_excluded_from_line_41():
    rd = calculate_fixture(
        statement_coverage_from="2025-01-01",
        funds=[{
            "activityCode": "WHT", "reportDate": "2025-02-10",
            "date": "2024-12-20", "amount": "4", "currency": "EUR",
            "subCategory": "ETF", "isin": UNG_ISIN, "symbol": "UNG",
            "actionID": "ACT-2024",
            "activityDescription": "UNG Prior Year WHT Refund",
        }],
    )
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 0.00
    assert len(rd["audit"]["prior_year_withholding"]) == 1
    assert rd["partnership_tax_items"] == {}


def _put_assignment_and_sale(isin, sub_category):
    """Put 15 angedient (Praemie 100), 100 Stueck danach mit IBKR-Gewinn 40 verkauft."""
    return calculate_fixture(
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": sub_category,
            "symbol": "XYZ", "isin": isin,
        }],
        trades=[
            {
                "tradeID": "OPT_SELL", "transactionID": "OPT_SELL",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "O", "symbol": "XYZ P15",
                "underlyingSymbol": "XYZ", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "-1", "tradePrice": "1.00", "closePrice": "1.00",
                "proceeds": "100", "cost": "-100", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2025-06-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2025-05-01 10:00:00", "tradeDate": "2025-05-01",
                "reportDate": "2025-05-01",
            },
            {
                "tradeID": "OPT_ASSIGN", "transactionID": "OPT_ASSIGN",
                "assetCategory": "OPT", "subCategory": "",
                "transactionType": "BookTrade", "buySell": "BUY",
                "openCloseIndicator": "C", "symbol": "XYZ P15",
                "underlyingSymbol": "XYZ", "conid": "9001",
                "underlyingConid": "9000", "isin": "",
                "quantity": "1", "tradePrice": "0", "closePrice": "0",
                "proceeds": "0", "cost": "100", "fifoPnlRealized": "0",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "15", "expiry": "2025-06-20", "putCall": "P",
                "multiplier": "100",
                "dateTime": "2025-06-20 16:00:00", "tradeDate": "2025-06-20",
                "reportDate": "2025-06-20",
            },
            {
                "tradeID": "XYZ_SELL", "transactionID": "XYZ_SELL",
                "assetCategory": "STK", "subCategory": sub_category,
                "transactionType": "ExchTrade", "buySell": "SELL",
                "openCloseIndicator": "C", "symbol": "XYZ",
                "underlyingSymbol": "", "conid": "9000",
                "underlyingConid": "", "isin": isin,
                "quantity": "-100", "tradePrice": "14.40", "closePrice": "14.40",
                "proceeds": "1440", "cost": "-1400", "fifoPnlRealized": "40",
                "fxRateToBase": "1", "ibCommission": "0", "currency": "EUR",
                "strike": "", "expiry": "", "putCall": "", "multiplier": "1",
                "dateTime": "2025-08-01 10:00:00", "tradeDate": "2025-08-01",
                "reportDate": "2025-08-01",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": sub_category,
            "symbol": "XYZ", "isin": isin, "currency": "EUR",
            "conid": "9000", "quantity": "100", "cost": "1400",
            "fifoPnlRealized": "40", "fxRateToBase": "1",
            "openDateTime": "2025-06-20 16:00:00",
            "dateTime": "2025-08-01 10:00:00", "reportDate": "2025-08-01",
            "closingTransactionID": "XYZ_SELL",
        }],
    )


def test_limited_partnership_same_year_put_assignment_routes_to_topf2():
    rd = _put_assignment_and_sale(UNG_ISIN, "ETF")
    # Stillhalterpraemie +100 EUR separat, UNG-Verlust -60 EUR -> Netto +40 EUR
    assert round(rd["options_gain_eur"], 2) == 100.00
    assert round(rd["options_loss_eur"], 2) == -60.00
    assert round(rd["zeile_19_netto_eur"], 2) == 40.00
    assert round(rd["audit"]["partnership_gain"], 2) == 0.00
    assert round(rd["audit"]["partnership_loss"], 2) == -60.00
    assert round(rd["audit"]["partnership_correction_cy"], 2) == 100.00
    assert round(
        rd["partnership_tax_items"][UNG_ISIN]["observed_trade_pnl_eur"], 2
    ) == -60.00
    cat = rd["topf2_by_category"]["US-Personengesellschaften (LP/PTP)"]
    assert round(cat["gain"], 2) == 0.00
    assert round(cat["loss"], 2) == -60.00


def test_put_premium_turns_gain_into_loss_in_the_bucket_of_the_product():
    """Die Praemie wandert aus genau dem Topf der Aktie, Gewinn 40 wird Verlust 60."""
    stock = _put_assignment_and_sale("US0378331005", "COMMON")
    fund = _put_assignment_and_sale(QYLD_ISIN, "ETF")
    etp = _put_assignment_and_sale(VXX_ISIN, "ETF")

    def values(rd):
        return [round(value, 2) for value in (
            rd["zeile_20_stock_gains_eur"], rd["zeile_23_stock_losses_eur"],
            rd["options_gain_eur"], rd["options_loss_eur"],
            rd["kap_inv"]["etf_gain_raw_eur"],
            rd["kap_inv"]["etf_loss_raw_eur"],
        )]

    assert values(stock) == [0, 60, 100, 0, 0, 0]
    assert values(fund) == [0, 0, 100, 0, 0, -60]
    assert values(etp) == [0, 0, 100, -60, 0, 0]
    assert round(fund["kap_inv"]["etf_by_isin"][QYLD_ISIN]["loss"], 2) == -60
    assert round(
        etp["topf2_by_category"]["Crypto/Commodity ETPs"]["loss"], 2) == -60


def test_unknown_product_has_no_automatic_tax_or_wht_fallback():
    rd = calculate_fixture(
        trades=[{
            "tradeID": "UNKNOWN_SELL", "assetCategory": "STK",
            "subCategory": "ETF", "transactionType": "ExchTrade",
            "buySell": "SELL", "symbol": "UNKNOWN", "isin": UNKNOWN_ISIN,
            "quantity": "-10", "fifoPnlRealized": "100",
            "fxRateToBase": "1", "currency": "EUR",
            "dateTime": "2025-12-15 10:00:00", "tradeDate": "2025-12-15",
            "reportDate": "2025-12-15",
        }],
        funds=[
            {
                "activityCode": "DIV", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "20", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN,
                "symbol": "UNKNOWN",
            },
            {
                "activityCode": "WHT", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "-3", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN,
                "symbol": "UNKNOWN",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNKNOWN", "isin": UNKNOWN_ISIN, "currency": "USD",
            "quantity": "-10", "cost": "1000", "fifoPnlRealized": "100",
            "openDateTime": "2025-01-15 10:00:00",
            "dateTime": "2025-12-15 10:00:00", "reportDate": "2025-12-15",
        }],
        conversion_rates=[
            {
                "fromCurrency": "USD", "toCurrency": "EUR",
                "reportDate": "2025-01-15", "rate": "0.9",
            },
            {
                "fromCurrency": "USD", "toCurrency": "EUR",
                "reportDate": "2025-12-15", "rate": "1.0",
            },
        ],
    )

    item = rd["kap_inv"]["etf_by_isin"][UNKNOWN_ISIN]
    assert item["classification"] is None
    assert item["classification_confirmed"] is False
    assert round(item["gain"], 2) == 100.00
    assert round(item["div"], 2) == 20.00
    assert round(item["gain_taxable"], 2) == 0.00
    assert round(item["div_taxable"], 2) == 0.00
    assert round(item["wht_anrechenbar"], 2) == 0.00
    assert round(rd["kap_inv"]["etf_net_taxable_eur"], 2) == 0.00
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 0.00
    assert UNKNOWN_ISIN in build_view_model(rd, {})["kap_inv_form"]["blocked_isins"]
    assert build_view_model(rd, {})["kap_inv_form"]["lines"] == []
    assert round(rd["fx_correction_by_topf"]["KAP-INV"], 2) == 100.00
    assert round(rd["fx_correction_kap_inv_taxable"], 2) == 0.00
    assert round(
        rd["fx_correction_kap_inv_by_isin"][UNKNOWN_ISIN]["taxable_delta"], 2
    ) == 0.00

    beta = calculate_fixture(
        funds=[
            {
                "activityCode": "DIV", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "20", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN,
                "symbol": "UNKNOWN",
            },
            {
                "activityCode": "WHT", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "-3", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN,
                "symbol": "UNKNOWN",
            },
        ],
        dba_beta=True,
    )
    assert round(beta["zeile_41_withholding_tax_eur"], 2) == 0.00
    review = beta["kap_inv"]["wht_review_items"]
    assert len(review) == 1
    assert review[0]["status"] == "classification_unconfirmed"
    assert round(review[0]["net_foreign_tax_eur"], 2) == 3.00


def test_no_invstg_summary_is_reconciled_by_isin():
    summary = get_no_invstg_summary({
        "all_traded_etf_isins": [VXX_ISIN],
        "trade_details": [
            {
                "assetCategory": "STK", "topf": "Topf2",
                "isin": VXX_ISIN, "pnl_eur": 100,
            },
            {
                "assetCategory": "STK", "topf": "Topf2",
                "isin": VXX_ISIN, "pnl_eur": -30,
            },
        ],
        "fx_correction_details": [
            {"topf": "Topf2", "isin": VXX_ISIN, "delta_eur": 5},
        ],
        "no_invstg_income_by_isin": {
            VXX_ISIN: {"div": 2, "wht": -0.3},
        },
    }, include_tageskurs=True)

    vxx = summary[VXX_ISIN]
    assert vxx["ticker"] == "VXX"
    assert vxx["gain"] == 100
    assert vxx["loss"] == -30
    assert vxx["tageskurs"] == 5
    assert vxx["div"] == 2
    assert vxx["wht_reported"] == 0.3
    assert vxx["trade_net"] == 75
    assert vxx["total"] == 77


def test_no_invstg_sale_and_distribution_route_to_topf2_summary():
    rd = calculate_fixture(
        trades=[{
            "tradeID": "VXX_SELL",
            "assetCategory": "STK",
            "subCategory": "ETF",
            "transactionType": "ExchTrade",
            "buySell": "SELL",
            "symbol": "VXX",
            "isin": VXX_ISIN,
            "quantity": "-10",
            "fifoPnlRealized": "100",
            "fxRateToBase": "1",
            "currency": "EUR",
            "dateTime": "2025-12-15 10:00:00",
            "tradeDate": "2025-12-15",
            "reportDate": "2025-12-15",
        }],
        funds=[
            {
                "activityCode": "DIV",
                "reportDate": "2025-12-01",
                "date": "2025-12-01",
                "amount": "20",
                "currency": "EUR",
                "subCategory": "ETF",
                "isin": VXX_ISIN,
                "symbol": "VXX",
            },
            {
                "activityCode": "WHT",
                "reportDate": "2025-12-01",
                "date": "2025-12-01",
                "amount": "-3",
                "currency": "EUR",
                "subCategory": "ETF",
                "isin": VXX_ISIN,
                "symbol": "VXX",
            },
        ],
    )

    summary = get_no_invstg_summary(rd)
    vxx = summary[VXX_ISIN]
    assert round(rd["zeile_19_netto_eur"], 2) == 120.00
    assert VXX_ISIN not in rd["kap_inv"]["etf_by_isin"]
    assert round(vxx["gain"], 2) == 100.00
    assert round(vxx["div"], 2) == 20.00
    assert round(vxx["wht_reported"], 2) == 3.00
    assert round(vxx["total"], 2) == 120.00


def test_no_invstg_withholding_tax_refunds_keep_their_sign():
    rd = calculate_fixture(funds=[
        {
            "activityCode": "WHT",
            "reportDate": "2025-12-01",
            "date": "2025-12-01",
            "amount": "-10",
            "currency": "EUR",
            "subCategory": "ETF",
            "isin": VXX_ISIN,
            "symbol": "VXX",
        },
        {
            "activityCode": "WHT",
            "reportDate": "2025-12-02",
            "date": "2025-12-02",
            "amount": "4",
            "currency": "EUR",
            "subCategory": "ETF",
            "isin": VXX_ISIN,
            "symbol": "VXX",
        },
    ])

    summary = get_no_invstg_summary(rd)
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 6.00
    assert round(summary[VXX_ISIN]["wht_reported"], 2) == 6.00

    refund_only = calculate_fixture(funds=[{
        "activityCode": "WHT",
        "reportDate": "2025-12-03",
        "date": "2025-12-03",
        "amount": "5",
        "currency": "EUR",
        "subCategory": "ETF",
        "isin": VXX_ISIN,
        "symbol": "VXX",
    }])
    refund_summary = get_no_invstg_summary(refund_only)
    assert round(refund_only["zeile_41_withholding_tax_eur"], 2) == -5.00
    assert round(refund_summary[VXX_ISIN]["wht_reported"], 2) == -5.00


def test_no_invstg_summary_excludes_anlage_so_overrides():
    summary = get_no_invstg_summary({
        "all_traded_etf_isins": [VXX_ISIN],
        "anlage_so_overrides_applied": [VXX_ISIN],
        "trade_details": [{
            "assetCategory": "STK", "topf": "Anlage SO",
            "isin": VXX_ISIN, "pnl_eur": 100,
        }],
    })

    assert summary == {}


def _etp_sale(trade_id, symbol, isin, pnl):
    return {
        "tradeID": trade_id, "assetCategory": "STK", "subCategory": "ETF",
        "transactionType": "ExchTrade", "buySell": "SELL",
        "symbol": symbol, "description": f"{symbol} ETC", "isin": isin,
        "quantity": "-10", "fifoPnlRealized": str(pnl),
        "fxRateToBase": "1", "currency": "EUR",
        "dateTime": "2025-12-15 10:00:00", "tradeDate": "2025-12-15",
        "reportDate": "2025-12-15",
    }


def test_wisdomtree_commodity_etcs_are_no_invstg_with_evidence():
    # Kundenmeldung 12/2026: BRNT, AIGI und AIGA liefen als unbekannte Fonds
    # nach KAP-INV. Alle sind swapbasierte ETCs ohne Lieferanspruch.
    for isin, ticker in ((BRNT_ISIN, "BRNT"), (AIGI_ISIN, "AIGI"), (AIGA_ISIN, "AIGA")):
        assert is_valid_isin(isin)
        assert get_classification(isin) == "no_invstg"
        assert get_etf_info(isin)["ticker"] == ticker
        evidence = PRODUCT_CLASSIFICATION_EVIDENCE[isin]
        assert evidence["classification"] == "no_invstg"
        # Rn. 48 traegt die Einordnung, Rn. 57 grenzt zu § 23 EStG ab.
        assert "Rn. 48" in evidence["quota_basis"]
        assert "Rn. 57" in evidence["quota_basis"]
        assert "kein Lieferanspruch" in evidence["quota_basis"]


def test_catalogued_commodity_etcs_route_to_topf2_not_stocks():
    rd = calculate_fixture(trades=[
        _etp_sale("BRNT_SELL", "BRNT", BRNT_ISIN, 100),
        _etp_sale("AIGI_SELL", "AIGI", AIGI_ISIN, -40),
        _etp_sale("AIGA_SELL", "AIGA", AIGA_ISIN, 25),
    ])

    assert rd["kap_inv"]["etf_by_isin"] == {}
    assert rd["kap_inv"]["etf_unknown_isins"] == []
    assert round(rd["zeile_19_netto_eur"], 2) == 85.00
    assert round(rd["zeile_20_stock_gains_eur"], 2) == 0.00
    assert round(rd["zeile_23_stock_losses_eur"], 2) == 0.00
    assert round(rd["zeile_22_other_losses_eur"], 2) == 40.00
    summary = get_no_invstg_summary(rd)
    assert round(summary[BRNT_ISIN]["gain"], 2) == 100.00
    assert round(summary[AIGI_ISIN]["loss"], 2) == -40.00
    assert round(summary[AIGA_ISIN]["gain"], 2) == 25.00


def _unknown_etp_rows():
    return dict(
        trades=[_etp_sale("UNKNOWN_SELL", "UNKN", UNKNOWN_ISIN, 100)],
        funds=[
            {
                "activityCode": "DIV", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "20", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN, "symbol": "UNKN",
            },
            {
                "activityCode": "WHT", "reportDate": "2025-12-01",
                "date": "2025-12-01", "amount": "-3", "currency": "EUR",
                "subCategory": "ETF", "isin": UNKNOWN_ISIN, "symbol": "UNKN",
            },
        ],
        closed_lots=[{
            "assetCategory": "STK", "subCategory": "ETF",
            "symbol": "UNKN", "isin": UNKNOWN_ISIN, "currency": "USD",
            "quantity": "-10", "cost": "1000", "fifoPnlRealized": "100",
            "openDateTime": "2025-01-15 10:00:00",
            "dateTime": "2025-12-15 10:00:00", "reportDate": "2025-12-15",
        }],
        conversion_rates=[
            {"fromCurrency": "USD", "toCurrency": "EUR",
             "reportDate": "2025-01-15", "rate": "0.9"},
            {"fromCurrency": "USD", "toCurrency": "EUR",
             "reportDate": "2025-12-15", "rate": "1.0"},
        ],
    )


def _unknown_etp_fixture(**kwargs):
    return calculate_fixture(**_unknown_etp_rows(), **kwargs)


def test_manual_no_invstg_override_routes_unknown_product_to_topf2():
    rd = _unknown_etp_fixture(no_invstg_overrides=[UNKNOWN_ISIN])

    assert rd["no_invstg_overrides_applied"] == [UNKNOWN_ISIN]
    assert UNKNOWN_ISIN not in rd["kap_inv"]["etf_by_isin"]
    assert rd["kap_inv"]["etf_unknown_isins"] == []
    assert build_view_model(rd, {})["kap_inv_form"] == {}  # kein Fonds
    # Gewinn 100 + Ausschuettung 20 in Topf 2, nichts in den Aktienzeilen.
    assert round(rd["zeile_19_netto_eur"], 2) == 120.00
    assert round(rd["zeile_20_stock_gains_eur"], 2) == 0.00
    assert round(rd["zeile_41_withholding_tax_eur"], 2) == 3.00
    # Tageskurs-Delta wandert mit nach Topf 2, nicht nach KAP-INV.
    assert round(rd["fx_correction_by_topf"]["Topf2"], 2) == 100.00
    assert round(rd["fx_correction_by_topf"].get("KAP-INV", 0), 2) == 0.00
    trade_rows = [row for row in rd["trade_details"]
                  if row.get("isin") == UNKNOWN_ISIN]
    assert trade_rows and all(row["topf"] == "Topf2" for row in trade_rows)

    summary = get_no_invstg_summary(rd, include_tageskurs=True)
    item = summary[UNKNOWN_ISIN]
    assert item["ticker"] == "UNKN"
    assert round(item["gain"], 2) == 100.00
    assert round(item["div"], 2) == 20.00
    assert round(item["tageskurs"], 2) == 100.00
    assert round(item["wht_reported"], 2) == 3.00

    # Ohne Zuordnung bleibt das Produkt ein unbestaetigter Fonds.
    baseline = _unknown_etp_fixture()
    assert baseline["no_invstg_overrides_applied"] == []
    assert baseline["kap_inv"]["etf_unknown_isins"] == [UNKNOWN_ISIN]


def test_manual_no_invstg_override_never_beats_catalogue_or_anlage_so():
    qyld_sale = _etp_sale("QYLD_SELL", "QYLD", QYLD_ISIN, 100)
    rd = calculate_fixture(trades=[qyld_sale],
                           no_invstg_overrides=[QYLD_ISIN])
    assert rd["no_invstg_overrides_applied"] == []
    assert QYLD_ISIN in rd["kap_inv"]["etf_by_isin"]

    both = _unknown_etp_fixture(anlage_so_overrides=[UNKNOWN_ISIN],
                                no_invstg_overrides=[UNKNOWN_ISIN])
    assert both["anlage_so_overrides_applied"] == [UNKNOWN_ISIN]
    assert both["no_invstg_overrides_applied"] == []
    assert UNKNOWN_ISIN in both["anlage_so"]["by_isin"]
    assert get_no_invstg_summary(both) == {}


def test_no_invstg_summary_includes_manual_overrides_with_export_names():
    summary = get_no_invstg_summary({
        "all_traded_etf_isins": [UNKNOWN_ISIN],
        "no_invstg_overrides_applied": [UNKNOWN_ISIN],
        "trade_details": [{
            "assetCategory": "STK", "topf": "Topf2", "isin": UNKNOWN_ISIN,
            "symbol": "UNKN", "description": "Unknown Commodity ETC",
            "pnl_eur": 50,
        }],
    })

    item = summary[UNKNOWN_ISIN]
    assert item["ticker"] == "UNKN"
    assert item["name"] == "Unknown Commodity ETC"
    assert item["gain"] == 50


def test_invstg_toggle_off_keeps_commodity_etc_out_of_stock_lines():
    # Der gemeldete Fehler: InvStG-Schalter aus schob die ETCs nach Zeile 20.
    # Mit Katalogeintrag bleiben sie in Topf 2; nur echte Fonds (QYLD) werden
    # beim ausgeschalteten Schalter wie Aktien behandelt.
    import ui_model

    rd = calculate_fixture(trades=[
        _etp_sale("BRNT_SELL", "BRNT", BRNT_ISIN, 100),
        _etp_sale("QYLD_SELL", "QYLD", QYLD_ISIN, 50),
    ])
    availability = ui_model.toggle_availability(rd)
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), invstg=False), availability)
    final = ui_model.build_final_values(rd, toggles)
    assert round(final["zeile_20"], 2) == 50.00
    assert round(final["options_gain"], 2) == 100.00
    assert round(final["zeile_19"], 2) == 150.00

    on = ui_model.build_final_values(
        rd, ui_model.effective_toggles(ui_model.default_toggles(),
                                       availability))
    assert round(on["zeile_20"], 2) == 0.00
    assert round(on["options_gain"], 2) == 100.00


def test_manual_no_invstg_override_on_pnl_summary_only_product_stays_selectable():
    summary_row = {
        "assetCategory": "STK", "subCategory": "ETF", "symbol": "UNKN",
        "description": "Unknown ETC", "isin": UNKNOWN_ISIN,
        "realizedSTProfit": "80", "realizedLTProfit": "0",
        "realizedSTLoss": "-20", "realizedLTLoss": "0",
    }
    baseline = calculate_fixture(pnl_summary=[summary_row])
    assert baseline["all_traded_etf_isins"] == [UNKNOWN_ISIN]
    assert baseline["kap_inv"]["etf_unknown_isins"] == [UNKNOWN_ISIN]

    rd = calculate_fixture(pnl_summary=[summary_row],
                           no_invstg_overrides=[UNKNOWN_ISIN])
    # Bliebe die ISIN hier nicht stehen, wuerde die GUI-Auswahl sie beim
    # naechsten Lauf wegbereinigen (Zuordnung springt zurueck).
    assert rd["all_traded_etf_isins"] == [UNKNOWN_ISIN]
    assert rd["kap_inv"]["etf_unknown_isins"] == []
    assert round(rd["zeile_19_netto_eur"], 2) == 60.00
    assert round(rd["zeile_22_other_losses_eur"], 2) == 20.00
    assert round(rd["zeile_20_stock_gains_eur"], 2) == 0.00
    assert get_no_invstg_summary(rd)[UNKNOWN_ISIN]["manual"] is True

    # Katalogisierte ETCs nur aus der PnL-Summary erscheinen ebenfalls in
    # der Produktliste des Uploads.
    brnt = calculate_fixture(pnl_summary=[dict(
        summary_row, symbol="BRNT", isin=BRNT_ISIN)])
    assert brnt["all_traded_etf_isins"] == [BRNT_ISIN]
    assert round(brnt["zeile_19_netto_eur"], 2) == 60.00
    assert get_no_invstg_summary(brnt)[BRNT_ISIN]["manual"] is False


def test_manual_no_invstg_override_applies_without_etf_marker_on_rows():
    # Die Flex-Feldauswahl ist je Sektion frei: Liefert nur SecuritiesInfo
    # subCategory=ETF, muessen Trade, Tageskurs und Ausschuettung trotzdem
    # der manuellen Zuordnung folgen (sonst Topf 1 trotz Topf-2-Hinweis).
    def strip(rows):
        return [dict(row, subCategory="") for row in rows]

    base = _unknown_etp_rows()
    rd = calculate_fixture(
        trades=strip(base["trades"]), funds=strip(base["funds"]),
        closed_lots=strip(base["closed_lots"]),
        conversion_rates=base["conversion_rates"],
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF", "symbol": "UNKN",
            "isin": UNKNOWN_ISIN, "description": "Unknown ETC",
        }],
        no_invstg_overrides=[UNKNOWN_ISIN],
    )
    assert rd["no_invstg_overrides_applied"] == [UNKNOWN_ISIN]
    assert round(rd["zeile_20_stock_gains_eur"], 2) == 0.00
    assert round(rd["zeile_19_netto_eur"], 2) == 120.00
    assert round(rd["fx_correction_by_topf"].get("Topf1", 0), 2) == 0.00
    assert round(rd["fx_correction_by_topf"]["Topf2"], 2) == 100.00
    item = get_no_invstg_summary(rd, include_tageskurs=True)[UNKNOWN_ISIN]
    assert round(item["gain"], 2) == 100.00
    assert round(item["div"], 2) == 20.00


def test_manual_no_invstg_names_ignore_option_rows_on_same_isin():
    # Stillhalter-Zeilen tragen die ISIN des Basiswerts, aber Optionssymbol
    # und Praemientext; der Produktname muss aus der Wertpapierzeile kommen.
    import ui_model

    rd = _unknown_etp_fixture(no_invstg_overrides=[UNKNOWN_ISIN])
    option_row = {
        "isin": UNKNOWN_ISIN, "assetCategory": "OPT",
        "symbol": "UNKN  250620P00010000",
        "description": "Stillhalterprämie (Put, BMF Rn. 33)",
        "dateTime": "2025-06-20 10:00:00", "topf": "Topf2", "pnl_eur": 0.0,
    }
    rd["trade_details"] = [option_row] + list(rd["trade_details"])
    item = get_no_invstg_summary(rd)[UNKNOWN_ISIN]
    assert item["ticker"] == "UNKN"
    assert item["name"] == "UNKN ETC"
    notices = ui_model.collect_notices(rd)
    body = next(n["body"] for n in notices
                if n["id"] == "no_invstg_manual_assignment")
    assert f"UNKN ({UNKNOWN_ISIN})" in body
    assert "250620P" not in body


def test_manual_so_fifo_fallback_counts_buys_without_etf_marker():
    # Ohne CLOSED_LOTs ermittelt der FIFO-Fallback die Haltedauer aus den
    # Kaeufen. Er muss dieselben Zeilen sehen wie das Routing, auch wenn nur
    # SecuritiesInfo subCategory=ETF liefert.
    buy = dict(_etp_sale("UNKNOWN_BUY", "UNKN", UNKNOWN_ISIN, 0),
               buySell="BUY", quantity="10", fifoPnlRealized="0",
               dateTime="2023-01-10 10:00:00", tradeDate="2023-01-10",
               reportDate="2023-01-10", subCategory="")
    sell = dict(_etp_sale("UNKNOWN_SELL", "UNKN", UNKNOWN_ISIN, 100),
                subCategory="")
    rd = calculate_fixture(
        trades=[buy, sell],
        financial_instruments=[{
            "assetCategory": "STK", "subCategory": "ETF", "symbol": "UNKN",
            "isin": UNKNOWN_ISIN, "description": "Unknown ETC",
        }],
        anlage_so_overrides=[UNKNOWN_ISIN],
    )
    so = rd["anlage_so"]
    assert round(so["tax_free_gain"], 2) == 100.00
    assert round(so["unknown_gain"], 2) == 0.00
    assert round(rd["zeile_20_stock_gains_eur"], 2) == 0.00


def test_so_leap_day_fifo_matches_closed_lot():
    """A leap-day purchase is taxable through February 28 and tax-free from March 1."""
    isin = "DE000A0S9GB0"
    buy = dict(_etp_sale("BUY", "4GLD", isin, 0), buySell="BUY", quantity="10",
               dateTime="2024-02-29 10:00:00", tradeDate="2024-02-29",
               reportDate="2024-02-29")
    for day, expected_free in (("2025-02-28", 0), ("2025-03-01", 100), ("2025-03-02", 100)):
        sell = dict(_etp_sale("SELL", "4GLD", isin, 100),
                    dateTime=f"{day} 10:00:00", tradeDate=day, reportDate=day)
        lot = dict(sell, openDateTime=buy["dateTime"], quantity="10")
        closed = calculate_fixture(trades=[buy, sell], closed_lots=[lot])["anlage_so"]
        fifo = calculate_fixture(trades=[buy, sell])["anlage_so"]
        assert closed["tax_free_gain"] == expected_free, day
        assert closed["taxable_gain"] == 100 - expected_free, day
        assert fifo["tax_free_gain"] == closed["tax_free_gain"], day
        assert fifo["taxable_gain"] == closed["taxable_gain"], day
