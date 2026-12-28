"""Plausibilitaetscheck (build_plausibility in app.py) als reine Funktion.

Der Check vergleicht unsere Kategoriesummen mit IBKRs unkorrigierten
CSV-Summen. Alle Stillhalter-Korrekturen muessen dafuer zurueckgerechnet
werden: bei Aktien ueber stk/etf_correction_cy, bei Future-Optionen ueber
audit['future_assignment_corrections'] (Realfall: Put auf einen Euro-FX-Future).
Ohne den Future-Addback meldete der Check nach jeder FOP-Andienung eine
Abweichung in Praemienhoehe, obwohl die Rechnung stimmte.

app.py ist ein Streamlit-Skript und kann nicht importiert werden;
build_plausibility wird wie in test_merge_completeness per ast extrahiert.
"""
import ast
import copy
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report  # noqa: E402

APP_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'app.py')


def load_build_plausibility():
    with open(APP_PATH, encoding='utf-8') as f:
        tree = ast.parse(f.read())
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == 'build_plausibility':
            module = ast.Module(body=[node], type_ignores=[])
            namespace = {'calculate_tax_report': calculate_tax_report, 'copy': copy}
            exec(compile(module, APP_PATH, 'exec'), namespace)
            return namespace['build_plausibility']
    raise AssertionError('build_plausibility nicht in app.py gefunden')


build_plausibility = load_build_plausibility()
TOGGLES = {'invstg': False}


def base_report(**overrides):
    """IBKR meldet Futures -100. Wir: Praemie 20 separat (options_gain),
    FUT-PnL um 20 bereinigt (options_loss -120). Netto identisch -100."""
    report = {
        'csv_category_totals': {
            'Aktien': {'gain': 100, 'loss': 0, 'net': 100},
            'Futures': {'gain': 0, 'loss': -100, 'net': -100},
            'Devisen': {'gain': 0, 'loss': 0, 'net': 0},
        },
        'stocks_gain_eur': 100, 'stocks_loss_eur': 0,
        'options_gain_eur': 20, 'options_loss_eur': -120,
        'fx_total_gain': 0, 'fx_total_loss': 0,
        'audit': {
            'stillhalter_premium_eur': 20,
            'future_assignment_corrections': [
                {'assignment_symbol': 'X P100', 'future_symbol': 'X',
                 'mode': 'deferred_close', 'quantity': 1.0,
                 'amount_raw': 20, 'amount_eur': 20},
            ],
        },
        'kap_inv': {},
        'anlage_so': {},
    }
    report.update(overrides)
    return report


def topf2_row(plaus):
    return next(r for r in plaus['rows'] if r['label'] == 'Sonstiges (Topf 2) Netto')


def aktien_row(plaus):
    return next(r for r in plaus['rows'] if r['label'] == 'Aktien (Topf 1) Netto')


def test_future_assignment_correction_is_added_back():
    report = base_report()
    snapshot = copy.deepcopy(report)
    plaus = build_plausibility(report, TOGGLES)
    row = topf2_row(plaus)
    assert row['match'], row
    assert abs(row['diff']) < 0.01, row
    assert plaus['all_match']
    assert report == snapshot, 'build_plausibility darf den Report nicht mutieren'
    print("  OK  Future-Korrektur wird beim IBKR-Vergleich zurueckgerechnet")


def test_same_numbers_without_correction_entry_would_mismatch():
    """Kontrolle: derselbe Report ohne Korrektur-Eintrag zeigt die 20 EUR."""
    report = base_report(audit={'stillhalter_premium_eur': 20})
    row = topf2_row(build_plausibility(report, TOGGLES))
    assert not row['match'], row
    assert abs(row['diff'] + 20) < 0.01, row
    print("  OK  ohne Addback bliebe die Praemie als Abweichung sichtbar")


def test_report_without_future_corrections_is_unchanged():
    report = base_report(options_loss_eur=-100,
                         audit={'stillhalter_premium_eur': 20})
    plaus = build_plausibility(report, TOGGLES)
    assert topf2_row(plaus)['match']
    assert plaus['all_match']
    print("  OK  Reports ohne Future-Optionen rechnen wie bisher")


def test_stock_correction_addback_still_applies():
    """Aktien-Addback (stk_correction_cy) bleibt unabhaengig vom FUT-Pfad."""
    report = base_report(
        stocks_gain_eur=80,
        audit={'stillhalter_premium_eur': 20, 'stk_correction_cy': 20,
               'future_assignment_corrections': [{'amount_eur': 20}]},
    )
    plaus = build_plausibility(report, TOGGLES)
    assert aktien_row(plaus)['match'], aktien_row(plaus)
    assert topf2_row(plaus)['match'], topf2_row(plaus)
    assert plaus['all_match']
    print("  OK  Aktien- und Future-Addback wirken unabhaengig")


def test_prior_year_withholding_is_added_back():
    """F5: IBKRs Jahressumme enthaelt Quellensteuer-Korrekturen fuer
    Vorjahres-Ausschuettungen, Zeile 41 nicht. Der Vergleich rechnet sie
    zurueck (Fonds-Anteil nur, wenn KAP-INV aktiv und im Vergleich ist)."""
    def wht_row(plaus):
        return next(r for r in plaus['rows'] if r['label'] == 'Quellensteuer')
    audit = {'stillhalter_premium_eur': 20,
             'future_assignment_corrections': [{'amount_eur': 20}],
             'prior_year_withholding': [
                 {'amount_eur': 30.0, 'fund': False},
                 {'amount_eur': -12.0, 'fund': False},
                 {'amount_eur': 50.0, 'fund': True},
             ]}
    # Eigene Einbehalte 15 EUR; IBKR netto: 15 - (30 - 12) = -3 (Erstattung)
    report = base_report(withholding_tax_eur=15, audit=audit,
                         csv_income_totals={'withholding_tax_eur': 3})
    row = wht_row(build_plausibility(report, TOGGLES))
    assert row['match'], row
    without = base_report(withholding_tax_eur=15,
                          csv_income_totals={'withholding_tax_eur': 3})
    assert not wht_row(build_plausibility(without, TOGGLES))['match']
    # Mit KAP-INV im Vergleich zaehlen auch Fonds-Korrekturen, selbst wenn
    # sie die einzige Fondsaktivitaet sind (kein etf_by_isin-Eintrag).
    with_fund = build_plausibility(
        base_report(withholding_tax_eur=15, audit=audit,
                    csv_income_totals={'withholding_tax_eur': 53}),
        {'invstg': True})
    assert wht_row(with_fund)['match'], wht_row(with_fund)
    print("  OK  Vorjahres-Quellensteuerkorrekturen werden zurueckgerechnet")


def test_withholding_on_credit_interest_is_added_back():
    """IBKRs Jahressumme enthaelt die Quellensteuer auf Guthabenzinsen,
    Zeile 41 nicht: 15 EUR Dividendensteuer + 20 EUR - 6 EUR Storno = 29
    (Einbehalte stehen bei IBKR negativ)."""
    audit = {'interest_withholding': [{'amount_eur': -20.0}, {'amount_eur': 6.0}]}
    report = base_report(withholding_tax_eur=15, audit=audit,
                         csv_income_totals={'withholding_tax_eur': -29})
    row = next(r for r in build_plausibility(report, TOGGLES)['rows']
               if r['label'] == 'Quellensteuer')
    assert row['match'], row
    without = base_report(withholding_tax_eur=15,
                          csv_income_totals={'withholding_tax_eur': -29})
    assert not next(r for r in build_plausibility(without, TOGGLES)['rows']
                    if r['label'] == 'Quellensteuer')['match']


def test_partnership_topf2_and_stillhalter_addback_matches_ibkr():
    """US-Personengesellschaften (USO/UNG) zaehlt IBKR als Aktien, das Tool
    rechnet sie in Topf 2 ein; Plausibilitaetscheck gleicht Stillhalter-
    Korrektur, separate TTAX und beobachtete LP-QSt sauber ab."""
    # IBKR meldet Aktien +45 (UNG +40 nach Put-Andienung + 5 EUR vor TTAX),
    # Optionen 0, QSt -37 (einbehaltene US-PTP-QSt, nicht in Zeile 41).
    # Wir: Praemie +100 (options_gain), UNG bereinigt -60 nach Stillhalter und
    # -5 TTAX = -65 (options_loss, partnership_loss -65),
    # partnership_correction_cy = 100, partnership_ttax_eur = 5.
    # Aktien-Abgleich: 0 + 100 - 65 + 5 = +40; +5 weiter oben? Korrekt:
    # IBKR Aktien = +40 (vor TTAX) -> bei -5 TTAX: our_stk = 100 - 65 + 5 = 40.
    report = {
        'csv_category_totals': {
            'Aktien': {'gain': 40, 'loss': 0, 'net': 40},
            'Aktien- und Indexoptionen': {'gain': 0, 'loss': 0, 'net': 0},
            'Devisen': {'gain': 0, 'loss': 0, 'net': 0},
        },
        'csv_income_totals': {'withholding_tax_eur': -37},
        'stocks_gain_eur': 0, 'stocks_loss_eur': 0,
        'options_gain_eur': 100, 'options_loss_eur': -65,
        'fx_total_gain': 0, 'fx_total_loss': 0,
        'withholding_tax_eur': 0,
        'partnership_tax_items': {
            'US9123184098': {'observed_withholding_tax_eur': -37},
        },
        'audit': {
            'stillhalter_premium_eur': 100,
            'partnership_gain': 0,
            'partnership_loss': -65,
            'partnership_correction_cy': 100,
            'partnership_ttax_eur': 5,
        },
        'kap_inv': {},
        'anlage_so': {},
    }
    plaus = build_plausibility(report, TOGGLES)
    assert aktien_row(plaus)['match'], aktien_row(plaus)
    assert topf2_row(plaus)['match'], topf2_row(plaus)
    wht = next(r for r in plaus['rows'] if r['label'] == 'Quellensteuer')
    assert wht['match'], wht
    assert plaus['all_match'], plaus
    print("  OK  US-Personengesellschaften in Topf 2 gleichen Plausibilitaet ab")


def test_own_fx_result_is_not_compared_with_ibkrs_dollar_result():
    """IBKR misst FX dort in USD; auch ohne Buchung im Ledger kein Vergleich."""
    def plaus(**overrides):
        report = base_report(**overrides)
        report['csv_category_totals']['Devisen'] = {'gain': 50, 'loss': 0, 'net': 50}
        return build_plausibility(report, TOGGLES)

    assert not plaus()['all_match'], "Gegenprobe: ohne Ledger wird verglichen"
    result = plaus(fx_source='ledger')
    assert result['all_match']
    assert 'FX (Devisen) Netto' not in [row['label'] for row in result['rows']]
    print("  OK  Selbst ermitteltes FX-Ergebnis ohne Vergleich mit IBKRs Dollar-Wert")
