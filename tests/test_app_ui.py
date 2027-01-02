"""AppTest-Verhaltenstests fuer app.py (PLAN.md Revision 6, Phase 3).

st.file_uploader ist im AppTest-Elementbaum nicht steuerbar; deshalb nutzt
jeder Test den dokumentierten Test-Seam: ein synthetischer Upload-Snapshot
wird direkt in ``AppTest.session_state['dataset']`` injiziert, der Rest der
App (Compute, View-Model, Renderer, Navigation) laeuft echt.

Abgedeckt: Start-Screen, alle Bereiche ohne Exception, Nav-Normalisierung,
Widget-Persistenz ueber Bereichswechsel (Fondsbestaetigung), Compute-Cache
(kein Neulauf bei Navigation, Neulauf bei Compute-Toggle), Datensatzwechsel
setzt Domain-State zurueck, Fehlerpfad committet keinen Snapshot,
Upload-Validierung (Duplikate, Ueberlappung, Fremd-XML,
Multi-Statement-Dateien), Exportvollstaendigkeit.
"""

import ast
import os
import re
import sys
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ui_model  # noqa: E402

from streamlit import config as st_config  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

APP_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app.py",
)
INDEX_PATH = os.path.join(os.path.dirname(APP_PATH), "index.html")

SYNTHETIC_BODY = """
      <Trades>
        <Trade accountId="U123" assetCategory="STK" subCategory="COMMON" symbol="AAPL" description="APPLE" conid="1" isin="US0378331005" tradeID="t1" transactionID="t1" reportDate="2025-03-10" dateTime="2025-03-10 10:00:00" buySell="SELL" openCloseIndicator="C" quantity="-10" tradePrice="200" closePrice="200" proceeds="2000" cost="-1800" fifoPnlRealized="200" fxRateToBase="0.9" ibCommission="-1" currency="USD" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U123" assetCategory="STK" subCategory="ETF" symbol="FAKE" description="FAKE ETF" conid="2" isin="XX0000000001" tradeID="t2" transactionID="t2" reportDate="2025-04-10" dateTime="2025-04-10 10:00:00" buySell="SELL" openCloseIndicator="C" quantity="-5" tradePrice="50" closePrice="50" proceeds="250" cost="-200" fifoPnlRealized="50" fxRateToBase="0.9" ibCommission="-1" currency="USD" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
      </Trades>
      <StmtFunds>
        <StatementOfFundsLine accountId="U123" currency="EUR" fxRateToBase="1" assetCategory="STK" symbol="AAPL" isin="US0378331005" reportDate="2025-05-15" date="2025-05-15" activityCode="DIV" activityDescription="AAPL Cash Dividend" amount="100" transactionID="f1" levelOfDetail="BaseCurrency" />
        <StatementOfFundsLine accountId="U123" currency="EUR" fxRateToBase="1" assetCategory="STK" symbol="AAPL" isin="US0378331005" reportDate="2025-05-15" date="2025-05-15" activityCode="FRTAX" activityDescription="AAPL Withholding Tax" amount="-15" transactionID="f2" levelOfDetail="BaseCurrency" />
      </StmtFunds>
"""


def make_xml(body=SYNTHETIC_BODY, from_date="2025-01-01",
             to_date="2025-12-31", account="U123"):
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse>
  <FlexStatements count="1">
    <FlexStatement accountId="{account}" fromDate="{from_date}" toDate="{to_date}">
      <AccountInformation accountId="{account}" name="Synthetic" currency="EUR" />
      {body}
    </FlexStatement>
  </FlexStatements>
</FlexQueryResponse>
"""


def make_dataset(named_xmls, csv=None):
    entries = []
    for name, xml in named_xmls:
        data = xml.encode("utf-8")
        entries.append({
            'name': name, 'digest': ui_model.file_digest(data),
            'kind': 'xml', 'data': data,
        })
    meta = [{'name': e['name'], 'digest': e['digest'], 'kind': e['kind']}
            for e in entries]
    return {
        'files': entries,
        'dropped_duplicates': [],
        'dataset_id': ui_model.build_dataset_id(meta),
        'raw_upload_id': ui_model.build_raw_upload_id(meta),
        'csv': csv,
    }


def make_compact_xml():
    """IBKR defaults: yyyyMMdd, HHmmss and semicolon separator."""
    body = SYNTHETIC_BODY
    replacements = {
        "2025-03-10 10:00:00": "20250310;100000",
        "2025-04-10 10:00:00": "20250410;100000",
        "2025-03-10": "20250310",
        "2025-04-10": "20250410",
        "2025-05-15": "20250515",
    }
    for old, new in replacements.items():
        body = body.replace(old, new)
    return make_xml(body=body, from_date="20250101", to_date="20251231")


def make_csv_entry(more=""):
    data = ("Dividenden,Data,Gesamt Dividenden in EUR,,,100.00\n" + more).encode()
    return {
        'name': 'ibkr_report.csv',
        'digest': ui_model.file_digest(data),
        'kind': 'csv',
        'data': data,
    }


def run_app(dataset=None, nav=None, session=None):
    at = AppTest.from_file(APP_PATH, default_timeout=300)
    if dataset is not None:
        at.session_state['dataset'] = dataset
    if nav is not None:
        at.session_state['nav'] = nav
    for key, value in (session or {}).items():
        at.session_state[key] = value
    at.run()
    return at


def assert_no_exception(at, label):
    excs = [str(e.value)[:300] for e in at.exception]
    assert not excs, f"{label}: {excs}"


def all_markdown(at):
    return "\n".join(m.value for m in at.markdown)


def test_start_screen_without_dataset():
    at = run_app()
    assert_no_exception(at, "Start-Screen")
    rendered = all_markdown(at)
    assert 'start-title' in rendered
    assert "IBKR-Steuerbericht" in rendered
    assert "Dein IBKR-Steuerbericht" not in rendered
    assert "100 % lokal" in rendered
    assert "vollständig lokal auf dem eigenen Rechner" in rendered
    assert "Keine Steuerberatung · Haftungsbeschränkung" in rendered
    assert "Nutzung und Prüfung der Ergebnisse erfolgen eigenverantwortlich" in rendered
    assert "Soweit gesetzlich zulässig" in rendered
    # Anbieterkennzeichnung und Datenschutzhinweis schon vor dem Upload
    assert 'href="https://konvexinvestment.de/impressum/"' in rendered
    assert 'href="https://konvexinvestment.de/datenschutz/#ibkr-steuerrechner"' in rendered
    assert all(button.label != "Beispielbericht ansehen" for button in at.button)


def test_preview_comparison_navigation_and_provisional_exports():
    import io
    from openpyxl import load_workbook
    from tests.test_tax_preview import box, butterfly, sample_xml

    xml = sample_xml(box() + butterfly())
    dataset = make_dataset([('teiljahr.xml', xml)])
    at = run_app(dataset)
    assert_no_exception(at, 'Teiljahr')
    rendered = all_markdown(at)
    assert 'Teiljahr · 30.11.2026' in rendered
    assert 'Die Formularwerte zum Übertragen' not in rendered
    assert '11.500,00 €' in rendered and '3.033,12 €' in rendered
    # Jahreswechsel-Block: alle Positionen, Gesamteffekt und Frist.
    assert 'Vor dem Jahreswechsel schließen: Steuer 2026 sinkt um bis zu' in rendered
    assert 'Schließt du alle bis 30.12.2026, zahlst du zusammen 9.700,00 €' in rendered
    assert 'SPX Box Spread 100/200' in rendered and '9.900,00 € zahlen' in rendered
    assert 'ABC Long Call Butterfly: Call 90 long, 2× Call 100 short, Call 110 long' in rendered
    assert '200,00 € erhalten' in rendered
    assert 'Keine Anlage- oder Steuerberatung' in rendered
    assert at.button(key='_ui_show_preview').label == 'Auswahl anpassen und gemeinsam rechnen'
    generation = at.session_state['compute_generation']
    at.button(key='_ui_show_preview').click().run()
    assert_no_exception(at, 'Steuervorschau')
    assert 'Vor dem Jahreswechsel schließen' in all_markdown(at)
    prefix = '_ui_preview_close_'
    boxes = [c for c in at.checkbox if (c.key or '').startswith(prefix)]
    assert [c.label.split(':')[0] for c in boxes] == [
        'SPX Box Spread 100/200', 'ABC Long Call Butterfly']
    assert not any(c.value for c in boxes)
    # Beide Gruppen sind Kandidaten, es bleibt nur die Auswahl einzelner Legs.
    assert [m.label for m in at.multiselect] == ['Einzelne Legs schließen']
    assert len(at.multiselect[0].options) == 3  # keine einzelnen Box-Legs
    boxes[0].check().run()
    assert '329,68 €' in all_markdown(at)
    assert 'Deine Auswahl · 1 Position' in all_markdown(at)
    at.number_input[0].set_value(1000.0).run()
    assert '65,93 €' in all_markdown(at)
    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, 'Teiljahr Export')
    exports = at.session_state['export_cache']
    assert 'Teiljahr · 30.11.2026' in exports['txt']
    assert '11.500,00 EUR' in exports['txt']
    assert '65,93 EUR' not in exports['txt']
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    assert 'nicht zur Abgabe' in wb['Zusammenfassung']['A1'].value
    assert '30.11.2026' in wb['Trade-Details 2026']['A2'].value
    z19 = next(row for row in wb['Zusammenfassung'].values
               if row[1] == 'Zeile 16 - ausländische Kapitalerträge netto')
    assert z19[2] == 11500
    at.session_state['nav'] = 'preview'
    at.run()
    assert at.checkbox(key=f"{prefix}0_{dataset['dataset_id'][:12]}").value is True
    assert at.number_input[0].value == 1000
    assert at.session_state['compute_generation'] == generation
    at.session_state['dataset'] = make_dataset([
        ('teiljahr.xml', xml), ('dez.xml', sample_xml(
            [], start='2026-12-01', end='2026-12-31')),
    ])
    at.run()
    assert_no_exception(at, 'Gesamtes Jahr')
    assert at.session_state['nav'] == 'overview'
    assert 'Eintragungsübersicht 2026' in all_markdown(at)
    assert 'Teiljahr ·' not in all_markdown(at)


def test_preview_history_account_separation_and_missing_fx():
    from tests.test_tax_preview import box, sample_xml
    previous = sample_xml(box(), start='2025-11-03', end='2025-12-31')
    current = sample_xml(box(), trades=False)
    other = sample_xml(box(), account='B', trades=False)
    fx = '''<FxTransactions><FxTransaction reportDate="2026-11-30"
        functionalCurrency="USD" fxCurrency="EUR" quantity="300"
        realizedPL="100" levelOfDetail="TRANSACTION"/></FxTransactions>'''
    other = other.replace('</FlexStatement>', fx + '</FlexStatement>')
    at = run_app(make_dataset([
        ('prior.xml', previous), ('ytd.xml', current), ('other.xml', other),
    ]), nav='preview')
    assert_no_exception(at, 'Kontogrenzen')
    snapshot = at.session_state['snapshot']['payload']
    assert snapshot['merged']['audit']['zufluss_premium_eur'] == 0
    assert len(snapshot['merged']['audit']['open_short_lots']) == 2
    # B's shorts have no opening in an export from 1 January: prior year,
    # compared without DEMO's lots and shown as a hint for B only.
    assert {g['account'] for g in snapshot['preview']['groups']} == {'DEMO', 'B'}
    assert snapshot['preview']['blockers'] == []
    assert 'B · 2 Short-Position(en) vor 2026 eröffnet' in all_markdown(at)
    assert 'DEMO · 2 Short-Position(en)' not in all_markdown(at)
    assert 'Vorläufige Teilberechnung' in all_markdown(at)
    # The estimate stays, with the FX gap as a caution next to it.
    assert 'Reststeuer am Stichtag' in all_markdown(at)
    assert 'FX ungeklärt (Konto B): Das Fremdwährungsergebnis' in all_markdown(at)
    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, 'Teiljahr mit FX-Lücke')
    txt = at.session_state['export_cache']['txt']
    assert 'Teiljahr' in txt and 'Vorläufige Teilberechnung' in txt


def test_preview_year_end_checkboxes_and_further_groups_share_one_selection():
    from tests.test_tax_preview import box, butterfly, option, sample_xml

    # The XYZ short expires this year: no year-end candidate, still selectable.
    rows = box() + butterfly() + [option(8, 50, 'P', -1, 3, -400, 'XYZ', '2026-12-18')]
    dataset = make_dataset([('teiljahr.xml', sample_xml(rows))])
    at = run_app(dataset, nav='preview')
    assert_no_exception(at, 'Jahreswechsel')
    suffix = dataset['dataset_id'][:12]
    boxes = [c for c in at.checkbox if (c.key or '').startswith('_ui_preview_close_')]
    assert len(boxes) == 2 and 'XYZ' not in ' '.join(c.label for c in boxes)
    further = at.multiselect(key=f'_ui_preview_groups_{suffix}')
    assert further.label == 'Weitere Gruppen schließen' and len(further.options) == 1
    assert 'XYZ' in further.options[0]
    xyz = int(further.options[0].split(' · ')[0]) - 1  # Label "Nr. · Klasse · ..."
    boxes[0].check().run()
    at.multiselect(key=f'_ui_preview_groups_{suffix}').select(xyz).run()
    assert_no_exception(at, 'Auswahl')
    assert 'Deine Auswahl · 2 Positionen' in all_markdown(at)
    at.checkbox(key=boxes[0].key).uncheck().run()
    assert 'Deine Auswahl · 1 Position' in all_markdown(at)
    assert at.multiselect(key=f'_ui_preview_groups_{suffix}').value == [xyz]
    at.session_state['nav'] = 'overview'
    at.run()
    at.session_state['nav'] = 'preview'
    at.run()
    assert at.checkbox(key=boxes[0].key).value is False
    assert at.multiselect(key=f'_ui_preview_groups_{suffix}').value == [xyz]
    assert 'Deine Auswahl · 1 Position' in all_markdown(at)


def test_preview_fx_gap_keeps_short_warning():
    # With an FX gap the estimate is still shown. The warning about a missing
    # opening sale and the FX gap both appear as cautions next to it.
    from tests.test_tax_preview import box, sample_xml
    dated = dict(box()[0], levelOfDetail='LOT', openDateTime='2026-03-02 10:00:00')
    xml = sample_xml(box() + [dated], trades=False)
    fx = '''<FxTransactions><FxTransaction reportDate="2026-11-30"
        functionalCurrency="USD" fxCurrency="EUR" quantity="300"
        realizedPL="100" levelOfDetail="TRANSACTION"/></FxTransactions>'''
    xml = xml.replace('</FlexStatement>', fx + '</FlexStatement>')
    at = run_app(make_dataset([('ytd.xml', xml)]), nav='overview')
    assert_no_exception(at, 'FX-Lücke mit unbelegtem Short')
    assert at.session_state['snapshot']['payload']['preview']['blockers']
    assert 'Reststeuer am Stichtag' in all_markdown(at)
    assert all_markdown(at).count('Eröffnungsverkauf nicht belegt. Die Prämie fehlt') == 1
    assert 'FX ungeklärt (Konto' in all_markdown(at)
    # Pages without the estimate keep the warning in the global banner.
    for page in ('prueffaelle', 'kap'):
        at.session_state['nav'] = page
        at.run()
        assert_no_exception(at, page)
        assert all_markdown(at).count('Eröffnungsverkauf nicht belegt. Die Prämie fehlt') == 1, page


def test_preview_usd_without_bundled_ecb_rates():
    from tests.test_tax_preview import box, sample_xml
    xml = sample_xml(box()).replace('currency="EUR"', 'currency="USD"')
    at = run_app(make_dataset([('missing.xml', xml)]))
    assert_no_exception(at, 'Keine USD-Kurse')
    assert 'Include Currency Rates?' in all_markdown(at)
    assert 'snapshot' not in at.session_state
    rates = '''<ConversionRates>
        <ConversionRate reportDate="20260101" fromCurrency="EUR" toCurrency="USD" rate="1.25" />
        <ConversionRate reportDate="20261130" fromCurrency="USD" toCurrency="EUR" rate="0.9" />
    </ConversionRates>'''
    xml = xml.replace('</FlexStatement>', rates + '</FlexStatement>')
    at = run_app(make_dataset([('usd.xml', xml)]))
    assert_no_exception(at, 'USD mit IBKR-Kursen im laufenden Jahr')
    payload = at.session_state['snapshot']['payload']
    assert payload['merged']['audit']['zufluss_premium_eur'] == 8160
    # Liquidation today at 0.9, remaining long basis at purchase at 0.8.
    assert payload['preview']['groups'][0]['delta'] == -9900 * .9 - 350 * .8


def test_preview_only_after_fund_confirmation():
    dataset = make_dataset([('fund.xml', make_xml(to_date='2025-11-28'))])
    at = run_app(dataset, nav='preview')
    assert_no_exception(at, 'Teiljahr mit ungeklärter Fondsart')
    assert 'Reststeuer am Stichtag' in all_markdown(at)
    assert 'Schätzung mit 1 offenen Punkt' in all_markdown(at)
    assert 'Fondsart bestätigen' in all_markdown(at)
    at.session_state['nav'] = 'kap_inv'
    at.run()
    at.checkbox(key=f"_ui_etf_conf_{dataset['dataset_id'][:12]}_XX0000000001").check().run()
    at.session_state['nav'] = 'preview'
    at.run()
    assert_no_exception(at, 'Teiljahr nach Fondsbestätigung')
    assert 'Reststeuer am Stichtag' in all_markdown(at)
    assert 'Schätzung mit' not in all_markdown(at)


def test_preview_invalid_periods_and_untrusted_values():
    for start, end in [('', '2026-11-30'), ('2026-12-01', '2026-11-30'),
                       ('2026-01-01', '')]:
        at = run_app(make_dataset([('bad.xml', make_xml('', start, end))]))
        assert 'snapshot' not in at.session_state
        assert 'Berechnung nicht möglich' in all_markdown(at)
    at = run_app(make_dataset([('teil.xml', make_xml(
        '', '2026-05-01', '2026-11-30', '&lt;img src=x&gt;'))]), nav='preview')
    assert '01.01.2026 bis 30.04.2026' in all_markdown(at)
    assert '&lt;img src=x&gt;' in all_markdown(at)
    assert '<img src=x>' not in all_markdown(at)


def test_all_pages_render_and_nav_normalizes():
    dataset = make_dataset([("synthetic_2025.xml", make_xml())])
    at = run_app(dataset)
    assert_no_exception(at, "overview")
    # Nach dem Upload bleiben Impressum und Datenschutz in der Seitenleiste erreichbar
    sidebar = "\n".join(m.value for m in at.sidebar.markdown)
    assert 'href="https://konvexinvestment.de/impressum/"' in sidebar
    assert 'href="https://konvexinvestment.de/datenschutz/#ibkr-steuerrechner"' in sidebar
    vm_pages = ['overview', 'kap', 'kap_inv', 'prueffaelle', 'rechenwege',
                'export']
    for page in vm_pages[1:]:
        at.session_state['nav'] = page
        at.run()
        assert_no_exception(at, page)
    # Unsichtbare/unbekannte Seite normalisiert atomar auf overview
    at.session_state['nav'] = 'anlage_so'  # keine SO-Daten im Fixture
    at.run()
    assert_no_exception(at, "anlage_so normalisiert")
    assert at.session_state['nav'] == 'overview'
    at.session_state['nav'] = 'gibt_es_nicht'
    at.run()
    assert at.session_state['nav'] == 'overview'


def test_compact_dates_and_optional_csv_preserve_expected_values():
    dataset = make_dataset(
        [("compact_2025.xml", make_compact_xml())],
        csv=make_csv_entry(),
    )
    at = run_app(dataset)
    assert_no_exception(at, "kompakte IBKR-Datumswerte mit CSV")

    payload = at.session_state['snapshot']['payload']
    report = payload['merged']
    assert payload['csv_present'] is True
    assert payload['csv_enabled'] is True
    assert report['zeile_19_netto_eur'] == 280.0
    assert report['zeile_20_stock_gains_eur'] == 180.0
    assert report['dividends_eur'] == 100.0
    assert report['zeile_41_withholding_tax_eur'] == 15.0
    assert report['csv_income_totals']['dividends_eur'] == 100.0
    assert len(report['trade_details']) == 2
    assert report['trade_details'][0]['reportDate'] == '2025-03-10'
    assert report['trade_details'][0]['dateTime'] == '2025-03-10 10:00:00'


def test_widget_persistence_fund_confirmation_survives_navigation():
    dataset = make_dataset([("synthetic_2025.xml", make_xml())])
    dataset_id = dataset['dataset_id']
    isin = 'XX0000000001'
    conf_key = f"_ui_etf_conf_{dataset_id[:12]}_{isin}"

    at = run_app(dataset, nav='kap_inv')
    assert_no_exception(at, "kap_inv initial")
    checkbox = at.checkbox(key=conf_key)
    checkbox.check()
    at.run()
    assert_no_exception(at, "kap_inv nach Bestaetigung")
    domain = at.session_state['domain'][dataset_id]
    assert isin in domain['etf_overrides'], \
        "Fondsbestaetigung muss im Domain-State liegen, nicht im Widget-State"

    # Zwei Bereichswechsel: das Widget wird nicht gerendert, die
    # Bestaetigung muss trotzdem erhalten bleiben.
    for page in ('kap', 'overview', 'kap_inv'):
        at.session_state['nav'] = page
        at.run()
        assert_no_exception(at, f"wechsel {page}")
        domain = at.session_state['domain'][dataset_id]
        assert isin in domain['etf_overrides'], \
            f"Bestaetigung nach Wechsel zu {page} verloren"
    # Zurueck im Bereich: Widget spiegelt den Domain-State
    assert at.checkbox(key=conf_key).value is True


def test_compute_cache_hits_on_navigation_and_recomputes_on_compute_toggle():
    dataset = make_dataset([("synthetic_2025.xml", make_xml())])
    at = run_app(dataset)
    gen_after_first = at.session_state['compute_generation']
    snapshot_key = at.session_state['snapshot']['input_key']

    for page in ('kap', 'prueffaelle', 'export', 'overview'):
        at.session_state['nav'] = page
        at.run()
    assert at.session_state['compute_generation'] == gen_after_first, \
        "Navigation darf keine Neuberechnung ausloesen"
    assert at.session_state['snapshot']['input_key'] == snapshot_key

    # Compute-Toggle (DBA-Beta; FX-Saldo ist ohne FX-Daten unsichtbar)
    # aendert den input_key -> genau ein Neulauf
    dataset_id = dataset['dataset_id']
    dba_key = f"_ui_tg_dba_beta_{dataset_id[:12]}"
    at.checkbox(key=dba_key).check()
    at.run()
    assert_no_exception(at, "nach fx_margin-Toggle")
    assert at.session_state['compute_generation'] == gen_after_first + 1
    assert at.session_state['snapshot']['input_key'] != snapshot_key


def test_dataset_switch_resets_domain_state_and_nav():
    dataset_a = make_dataset([("a_2025.xml", make_xml())])
    at = run_app(dataset_a, nav='kap_inv')
    isin = 'XX0000000001'
    conf_key = f"_ui_etf_conf_{dataset_a['dataset_id'][:12]}_{isin}"
    at.checkbox(key=conf_key).check()
    at.run()
    assert isin in at.session_state['domain'][dataset_a['dataset_id']][
        'etf_overrides']

    # Neuer Datensatz (ohne ETF): eigene Domain, Nav normalisiert.
    body_no_etf = SYNTHETIC_BODY.replace('subCategory="ETF"',
                                         'subCategory="COMMON"')
    dataset_b = make_dataset([("b_2025.xml", make_xml(body=body_no_etf))])
    at.session_state['dataset'] = dataset_b
    at.session_state['nav'] = 'kap_inv'
    at.run()
    assert_no_exception(at, "dataset switch")
    assert at.session_state['nav'] == 'overview', \
        "kap_inv ist ohne ETF-Daten unsichtbar -> Normalisierung"
    domain_b = at.session_state['domain'][dataset_b['dataset_id']]
    assert domain_b['etf_overrides'] == {}, \
        "Domain-State darf nicht auf den neuen Datensatz durchsickern"


def test_added_xml_keeps_the_inputs():
    """Eine nachgereichte XML darf Schalter und Zuordnungen nicht still auf
    Standard setzen."""
    isin = 'XX0000000001'
    dataset = make_dataset([("2025.xml", make_xml())])
    at = run_app(dataset, nav='kap_inv')
    old = dataset['dataset_id'][:12]
    at.selectbox(key=f"_ui_etf_cls_{old}_{isin}").select("Mischfonds (15% TFS)")
    at.checkbox(key=f"_ui_etf_conf_{old}_{isin}").check()
    at.checkbox(key=f"_ui_tg_dba_beta_{old}").check()
    at.run()
    before = at.session_state['domain'][dataset['dataset_id']]
    assert before['etf_overrides'] == {isin: 0.15}
    assert before['toggles']['dba_beta'] is True
    # Auswahl per Position und eingetippter Betrag der Steuervorschau
    before['preview'] = {'groups': [0], 'legs': [1], 'allowance': 500.0}

    # Zwei XMLs und eine CSV, bevor die Seite neu aufgebaut wird: So kommen
    # sie an, wenn der Nutzer sie während einer Berechnung auswählt.
    added = at.session_state['dataset']
    for year in (2024, 2023):
        prior = make_dataset([(f"{year}.xml", make_xml(
            body="", from_date=f"{year}-01-01", to_date=f"{year}-12-31"))])
        added = ui_model.append_xml_uploads(added, prior['files'])
    csv_entry = make_csv_entry()
    at.session_state['dataset'] = ui_model.update_upload_dataset(
        added, csv_entry=csv_entry)
    at.run()
    assert_no_exception(at, "XML hinzugefügt")
    new_id = at.session_state['dataset']['dataset_id']
    assert new_id != dataset['dataset_id']
    after = at.session_state['domain'][new_id]
    assert after['toggles'] == before['toggles']
    assert after['etf_overrides'] == before['etf_overrides']
    assert after['preview'] == {'allowance': 500.0}, \
        "Positionen können nach dem Hinzufügen andere Optionen meinen"
    # Anzeige und Rechnung folgen den übernommenen Eingaben.
    assert at.selectbox(key=f"_ui_etf_cls_{new_id[:12]}_{isin}").value == "Mischfonds (15% TFS)"
    assert at.checkbox(key=f"_ui_etf_conf_{new_id[:12]}_{isin}").value is True
    assert at.checkbox(key=f"_ui_tg_dba_beta_{new_id[:12]}").value is True
    assert at.session_state['snapshot']['input_key'] == ui_model.build_input_key(
        new_id, csv_entry['digest'], True, True, [])

    # Eine Änderung danach gehört nur zum neuen Datensatz.
    at.checkbox(key=f"_ui_etf_conf_{new_id[:12]}_{isin}").uncheck()
    at.run()
    assert at.session_state['domain'][new_id]['etf_overrides'] == {}
    assert before['etf_overrides'] == {isin: 0.15}

    # Alle Daten entfernen bleibt ein vollständiger Neustart.
    at.button(key="_ui_reset_all").click()
    at.run()
    at.session_state['dataset'] = dataset
    at.run()
    fresh = at.session_state['domain'][dataset['dataset_id']]
    assert fresh['toggles'] == ui_model.default_toggles()
    assert fresh['etf_overrides'] == {}


def test_csv_from_the_start_screen_can_be_removed():
    dataset = make_dataset([("2025.xml", make_xml())], csv=make_csv_entry())
    at = run_app(dataset)
    dba_key = f"_ui_tg_dba_beta_{dataset['dataset_id'][:12]}"
    at.checkbox(key=dba_key).check()
    at.run()
    assert "2025.xml, ibkr_report.csv" in all_markdown(at)
    at.button(key="_ui_remove_csv").click()
    at.run()
    assert_no_exception(at, "CSV entfernt")
    assert at.session_state['dataset']['csv'] is None
    assert at.session_state['dataset']['files'] == dataset['files']
    assert at.checkbox(key=dba_key).value is True
    assert "ibkr_report.csv" not in all_markdown(at)
    assert not [b for b in at.button if b.key == "_ui_remove_csv"]

    # Ohne Bericht gibt es keine Datenkarte; der Name steht trotzdem da.
    at = run_app(make_dataset(
        [("kaputt.xml", "<FlexQueryResponse><Flex")], csv=make_csv_entry()))
    assert "Berechnung nicht möglich" in all_markdown(at)
    assert "ibkr_report.csv" in all_markdown(at)
    assert [b for b in at.button if b.key == "_ui_remove_csv"]


def test_csv_is_compared_only_with_a_single_account():
    """Der CSV-Bericht gehört zu einem Konto; gegen die Summe mehrerer Konten
    wäre jeder Abgleich falsch."""
    disabled = "nur bei genau einem Konto aktiv"
    section = "Übersicht  zur realisierten und unrealisierten Performance,Data,"
    stocks = (f"{section}Aktien,ABC,,70,0,0,0,70\n"
              f"{section}Gesamt,,,70,0,0,0,70\n")
    for accounts, compared in ((("U111",), True), (("U111", "U222"), False)):
        at = run_app(make_dataset(
            [(f"{a}.xml", make_xml(account=a)) for a in accounts],
            csv=make_csv_entry(stocks)), nav='rechenwege')
        assert_no_exception(at, f"CSV mit {len(accounts)} Konto/Konten")
        totals = at.session_state['snapshot']['payload']['merged'][
            'csv_category_totals']
        assert bool(totals) == compared, (accounts, totals)
        assert (disabled in all_markdown(at)) == (not compared)


def test_failed_compute_commits_no_snapshot():
    dataset = make_dataset([("kaputt.xml", "<FlexQueryResponse><Flex")])
    at = run_app(dataset)
    assert_no_exception(at, "kaputtes XML wird als Uploadfehler behandelt")
    assert 'snapshot' not in at.session_state, \
        "Fehlgeschlagene Berechnung darf keinen Snapshot committen"
    rendered = all_markdown(at)
    assert "Berechnung nicht möglich" in rendered


def test_incompatible_fx_currency_keeps_marked_partial_snapshot():
    body = SYNTHETIC_BODY + """
      <FxTransactions>
        <FxTransaction reportDate="2025-06-01" dateTime="2025-06-01 10:00:00"
          functionalCurrency="USD" fxCurrency="EUR" quantity="-13000"
          realizedPL="1051.17" code="C" levelOfDetail="TRANSACTION" />
      </FxTransactions>
    """
    dataset = make_dataset([
        ("valid.xml", make_xml(account="U111", body=SYNTHETIC_BODY + '''
            <FxTransactions><FxTransaction reportDate="2025-06-01"
              functionalCurrency="EUR" fxCurrency="USD" quantity="-100"
              realizedPL="22" code="C" levelOfDetail="TRANSACTION" />
            </FxTransactions>''')),
        ("wrong-fx.xml", make_xml(body=body, account="U222")),
    ])
    at = run_app(dataset)
    assert_no_exception(at, "F2 erlaubt gekennzeichnete Teilberechnung")
    report = at.session_state['snapshot']['payload']['merged']
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert final['fx_incomplete']
    assert report['fx_total_gain'] == 22, 'FX des kompatiblen Kontos bleibt enthalten'
    assert report['dividends_eur'] == 200
    assert report['stocks_gain_eur'] == 360
    assert final['zeile_19'] == 582
    assert len(report['fx_unresolved']) == 1
    assert report['fx_unresolved'][0]['account_id'] == 'U222'
    rendered = all_markdown(at)
    assert "Berechnung nicht möglich" not in rendered
    assert "Vorläufige Teilberechnung" in rendered
    assert 'vorläufig · FX fehlt' in rendered
    assert 'Die Formularwerte zum Übertragen' not in rendered

    at.session_state['nav'] = 'kap'
    at.run()
    assert_no_exception(at, 'FX-Sektion mit Warnhinweis')
    rendered = all_markdown(at)
    assert "functionalCurrency=USD" in rendered
    assert "Kontobasiswährung EUR" in rendered
    assert "nicht zwingend fehlerhaft" in rendered
    assert "Dem Export fehlen die Kontobewegungen je Währung" in rendered
    assert "Include Currency Rates?" in rendered
    assert 'Berechneter FX-Anteil der übrigen Konten' in rendered
    assert 'Konto 2 (Synthetic) · FX ungeklärt' in rendered
    assert "<br><br>" in rendered, "Erklaerung in lesbare Absaetze gliedern"

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, 'Teilbericht exportierbar')
    exports = at.session_state['export_cache']
    assert at.get('download_button'), 'Exporte bleiben verfuegbar'
    assert 'Vorläufige Teilberechnung' in exports['txt']
    assert 'Konto U222' in exports['txt']
    assert 'Nicht ermittelt bedeutet nicht null' in exports['txt']
    assert 'Zeile 19 (Netto):' in exports['txt']
    assert '582,00 EUR (vorläufig · FX fehlt)' in exports['txt']
    import io
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    assert wb.active.title == 'FX-Prüfhinweis'
    assert 'Vorläufige Teilberechnung' in wb.active['A1'].value
    assert 'Konto U222' in wb.active['A2'].value
    z19 = next(row for row in wb['Zusammenfassung'].values
               if row[1] == 'Zeile 19 - ausländische Kapitalerträge netto')
    assert z19[2] == 582
    assert 'Vorläufig' in z19[3]
    assert 'Vorläufig' in wb['Trade-Details 2025']['A2'].value

    # Ein neuer, kompatibler Datensatz darf weder Warnung noch alten Export behalten.
    at.session_state['dataset'] = make_dataset([('fixed.xml', make_xml())])
    at.session_state['nav'] = 'overview'
    at.run()
    assert_no_exception(at, 'Datensatzwechsel entfernt FX-Prueffall')
    assert 'FX ungeklärt' not in all_markdown(at)
    assert not at.session_state['snapshot']['payload']['merged']['fx_unresolved']


def test_own_fx_result_next_to_an_ibkr_result():
    """Ein Konto mit eigener FIFO in EUR, eines mit IBKRs Ergebnis (#123)."""
    from test_fx_ledger import statement
    ibkr = statement(base='EUR', account='U2', body='''<FxTransactions>
        <FxTransaction reportDate="2026-04-10" functionalCurrency="EUR"
          fxCurrency="USD" quantity="-10" realizedPL="7" code="C"
          levelOfDetail="TRANSACTION" /></FxTransactions>''')
    dollar = statement(base='EUR', account='U1', body='''<FxTransactions>
        <FxTransaction reportDate="2026-04-10" functionalCurrency="USD"
          fxCurrency="EUR" quantity="-10" realizedPL="999" code="C"
          levelOfDetail="TRANSACTION" /></FxTransactions>''')
    at = run_app(make_dataset([('a.xml', dollar), ('b.xml', ibkr)]), nav='kap')
    assert_no_exception(at, 'Ledger- und IBKR-Konto')
    merged = at.session_state['snapshot']['payload']['merged']
    assert merged['fx_source'] == 'mixed' and not merged['fx_unresolved']
    assert abs(merged['fx_total_gain'] - (43 + 7)) < 1e-6
    rendered = all_markdown(at)
    assert 'je Konto verschiedene Quellen' in rendered
    assert 'IBKR-Rohwert' not in rendered
    assert 'FX ungeklärt' not in rendered
    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, 'Export')
    text = at.session_state['export_cache']['txt']
    assert 'Anfangsbestand in Fremdwährung mit geschätztem Kurs' in text
    assert 'FX fehlt' not in text


def test_fx_partial_single_account_has_no_zero_fx_result():
    body = SYNTHETIC_BODY + '''<FxTransactions>
      <FxTransaction reportDate="2025-06-01" functionalCurrency="USD"
        fxCurrency="EUR" quantity="-100" realizedPL="0" code="O"
        levelOfDetail="TRANSACTION" /></FxTransactions>'''
    at = run_app(make_dataset([('partial.xml', make_xml(body=body))]), nav='kap')
    assert_no_exception(at, 'Einzelkonto mit Null-PnL in abweichender Waehrung')
    rendered = all_markdown(at)
    assert 'Fremdwährungs-Gewinne/Verluste · ungeklärt' in rendered
    assert 'FX Netto' not in rendered
    assert 'FX Gewinne' not in rendered
    assert 'functionalCurrency=USD' in rendered
    assert at.session_state['snapshot']['payload']['merged']['fx_results'] == {}


def test_fx_currency_guidance_escapes_xml_content():
    body = '''<FxTransactions>
        <FxTransaction reportDate="2025-06-01" dateTime="2025-06-01 10:00:00"
          functionalCurrency="&lt;img src=x&gt;" fxCurrency="EUR" quantity="-100"
          realizedPL="10" code="C" levelOfDetail="TRANSACTION" />
      </FxTransactions>'''
    at = run_app(make_dataset([('untrusted-currency.xml', make_xml(body=body))]))
    assert_no_exception(at, 'Waehrungstext aus XML wird escaped')
    rendered = all_markdown(at)
    assert '&lt;IMG SRC=X&gt;' in rendered
    assert '<IMG SRC=X>' not in rendered
    assert 'snapshot' not in at.session_state


def test_quarterly_fx_fills_reach_final_values():
    def body(day):
        row = f'''<FxTransaction levelOfDetail="TRANSACTION"
            reportDate="{day}" dateTime="{day} 10:00:00"
            functionalCurrency="EUR" fxCurrency="USD" quantity="-200"
            realizedPL="13.22" code="C" />'''
        return '<FxTransactions>' + row * 2 + '</FxTransactions>'

    dataset = make_dataset([
        ('q1.xml', make_xml(body=body('2025-02-03'), to_date='2025-03-31')),
        ('q2.xml', make_xml(body=body('2025-05-03'),
                            from_date='2025-04-01', to_date='2025-06-30')),
    ])
    at = run_app(dataset)
    assert_no_exception(at, 'F4 Quartals-Upload')
    report = at.session_state['snapshot']['payload']['merged']
    assert abs(report['fx_total_gain'] - 52.88) < 1e-9
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert abs(final['zeile_19'] - 52.88) < 1e-9

    # Ein Snapshot von vor den Rechenfixes darf auch bei gleichen Uploads
    # nicht weiterverwendet werden.
    old_generation = at.session_state['compute_generation']
    snapshot = dict(at.session_state['snapshot'])
    snapshot['schema_version'] = ui_model.SCHEMA_VERSION - 1
    at.session_state['snapshot'] = snapshot
    at.run()
    assert_no_exception(at, 'F4 veralteter Snapshot wird neu berechnet')
    assert at.session_state['compute_generation'] == old_generation + 1
    assert at.session_state['snapshot']['schema_version'] == ui_model.SCHEMA_VERSION


def test_unusable_uploads_name_file_and_remedy():
    """Jede ausgewählte XML muss verwendbar sein, sonst fehlte ein Teil still
    im Steuerreport. Die Meldung nennt die Datei und die Lösung."""
    valid = make_xml()
    start = valid.index('    <FlexStatement')
    end = valid.index('  </FlexStatements>')
    two_accounts = valid[:end] + valid[start:end].replace(
        'U123', 'U999') + valid[end:]
    # F3a: symbol/conid nicht in der Flex Query ausgewählt.
    reduced = make_xml(body=SYNTHETIC_BODY.replace(' symbol="AAPL"', '').replace(
        ' symbol="FAKE"', '').replace(' conid="1"', '').replace(
        ' conid="2"', ''))
    cases = {
        "kein Export, kaputte Datei": (
            [("valid.xml", valid),
             ("not-flex.xml", "<?xml version='1.0'?><root><value>42</value></root>"),
             ("broken.xml", valid[:-40])],
            ["not-flex.xml ist kein Flex-Query-Export von IBKR",
             "Activity Flex Query im Format XML",
             "broken.xml ist keine lesbare XML-Datei",
             "Query neu ausführen"]),
        "mehrere Konten in einer Datei": (
            [("two-accounts.xml", two_accounts)],
            ["two-accounts.xml enthält mehrere Konten (U123, U999)",
             "pro Konto eine eigene Flex Query"]),
        "fehlende Felder": (
            [("reduced.xml", reduced)],
            ["Flex Query unvollständig (reduced.xml)", "Symbol, Conid",
             "alle Felder auswählen"]),
        "Überlappung": (
            [("anderes-konto.xml", make_xml(account="U001")),
             ("h1.xml", make_xml(to_date="2025-06-30")),
             ("h2.xml", make_xml(from_date="2025-04-01"))],
            ["Überlappende Berichtszeiträume: h1.xml "
             "(2025-01-01 bis 2025-06-30) und h2.xml",
             "ohne Überschneidung hochladen"]),
        "kein Zeitraum": (
            [("offen.xml", make_xml(to_date=""))],
            ["offen.xml hat keinen gültigen Berichtszeitraum",
             "festen Zeitraum und das Datumsformat yyyy-MM-dd"]),
        "Basiswährung unbekannt": (
            [("ohne-konto.xml", make_xml(body="<StmtFunds />").replace(
                'currency="EUR" />', '/>'))],
            ["Basiswährung nicht bestimmbar (ohne-konto.xml)",
             "Account Information"]),
    }
    for label, (files, expected) in cases.items():
        with patch('calculate_tax_report.calculate_tax') as calculate:
            at = run_app(make_dataset(files))
        assert not calculate.called, (label, 'vor der Meldung gerechnet')
        assert_no_exception(at, label)
        rendered = all_markdown(at)
        for text in ["Berechnung nicht möglich", *expected]:
            assert text in rendered, (label, text)
        assert 'snapshot' not in at.session_state, label


def test_anonymous_fills_reach_ui_and_exports():
    """F3b: identische Ausfuehrungen bleiben bis zur KAP-INV-Ausgabe erhalten."""
    import io
    from openpyxl import load_workbook

    fill = '''<Trade accountId="U123" assetCategory="STK" subCategory="ETF"
        symbol="VWOB" conid="4" isin="US9219468850" currency="USD"
        dateTime="2025-03-03 10:00:00"
        buySell="SELL" openCloseIndicator="C" quantity="-100" closePrice="60.37"
        fifoPnlRealized="-129.014815" fxRateToBase="0.91973"
        transactionType="ExchTrade" multiplier="1"
        transactionID="9001" tradePrice="60.37" />'''
    at = run_app(make_dataset([
        ('fills.xml', make_xml(body='<Trades>' + fill * 3 + '</Trades>')),
    ]), nav='kap_inv')
    assert_no_exception(at, 'F3b identische Trade-Fills')
    report = at.session_state['snapshot']['payload']['merged']
    assert len(report['trade_details']) == 3
    assert '355,98' in all_markdown(at)
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert round(final['etf_net_taxable'], 2) == -355.98

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, 'F3b korrigierte Exporte')
    exports = at.session_state['export_cache']
    assert '355,98' in exports['txt']
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    z26 = next(row for row in wb['Zusammenfassung'].values
               if isinstance(row[1], str) and row[1].startswith('Zeile 26'))
    assert round(z26[2], 2) == -355.98
    assert exports['n_details'] == 3


def make_usd_xml(account, with_account_info):
    """USD-Konto; ohne AccountInformation nur aus den BaseCurrency-Buchungen
    als USD erkennbar."""
    body = f"""
      <Trades>
        <Trade accountId="{account}" assetCategory="STK" subCategory="COMMON" symbol="AAPL" description="APPLE" conid="1" isin="US0378331005" tradeID="t{account}" transactionID="t{account}" reportDate="2025-03-10" dateTime="2025-03-10 10:00:00" buySell="SELL" openCloseIndicator="C" quantity="-10" tradePrice="200" closePrice="200" proceeds="2000" cost="-1800" fifoPnlRealized="200" fxRateToBase="1" ibCommission="-1" currency="USD" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
      </Trades>
      <StmtFunds>
        <StatementOfFundsLine accountId="{account}" currency="USD" fxRateToBase="1" assetCategory="STK" symbol="AAPL" isin="US0378331005" reportDate="2025-05-15" date="2025-05-15" activityCode="DIV" activityDescription="AAPL Cash Dividend" amount="100" transactionID="f{account}" levelOfDetail="BaseCurrency" />
      </StmtFunds>
"""
    xml = make_xml(body=body, account=account)
    info = f'<AccountInformation accountId="{account}" name="Synthetic" currency="EUR" />'
    replacement = info.replace('currency="EUR"', 'currency="USD"') if with_account_info else ''
    return xml.replace(info, replacement)


def test_base_currency_check_derives_missing_account_information():
    """Konto B hat keine AccountInformation; die Extraktion leitet USD aus
    den Buchungen ab. Die Upload-Prüfung muss dieselbe Währung sehen,
    sonst meldet sie zwei USD-Konten als Währungskonflikt."""
    at = run_app(make_dataset([
        ("a.xml", make_usd_xml("U1", with_account_info=True)),
        ("b.xml", make_usd_xml("U2", with_account_info=False)),
    ]))
    assert_no_exception(at, "zwei USD-Konten")
    rendered = all_markdown(at)
    assert "Unterschiedliche Basiswährungen" not in rendered
    assert 'snapshot' in at.session_state
    assert "2 Konten" in rendered


def test_base_currency_conflict_is_found_without_account_information():
    """Umgekehrt: Ein EUR-Konto und ein USD-Konto ohne AccountInformation
    sind ein Konflikt, kein stiller EUR-Default."""
    at = run_app(make_dataset([
        ("eur.xml", make_xml(account="U1")),
        ("usd.xml", make_usd_xml("U2", with_account_info=False)),
    ]))
    assert_no_exception(at, "EUR + abgeleitetes USD")
    rendered = all_markdown(at)
    assert "Unterschiedliche Basiswährungen erkannt: EUR, USD" in rendered
    assert 'snapshot' not in at.session_state


TRANSFERRED_STOCK_BODY = """
      <Trades>
        <Trade accountId="U902" assetCategory="STK" subCategory="COMMON" symbol="XSTK" description="X STOCK" conid="555" isin="US0000005550" tradeID="t9" transactionID="e9" reportDate="2025-10-01" tradeDate="2025-10-01" dateTime="2025-10-01 10:00:00" buySell="SELL" openCloseIndicator="C" quantity="-10" tradePrice="100" closePrice="100" proceeds="1000" cost="-900" fifoPnlRealized="100" fxRateToBase="0.85" ibCommission="0" currency="USD" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U902" assetCategory="STK" subCategory="COMMON" symbol="XSTK" description="X STOCK" conid="555" isin="US0000005550" tradeID="" transactionID="l9" reportDate="2025-10-01" tradeDate="2025-10-01" dateTime="2025-10-01 10:00:00" openDateTime="2024-07-01 10:00:00" buySell="SELL" quantity="10" cost="900" fifoPnlRealized="100" fxRateToBase="0.85" currency="USD" multiplier="1" levelOfDetail="CLOSED_LOT" />
      </Trades>
      <ConversionRates>
        <ConversionRate reportDate="2025-08-01" fromCurrency="USD" toCurrency="EUR" rate="0.88" />
        <ConversionRate reportDate="2025-10-01" fromCurrency="USD" toCurrency="EUR" rate="0.85" />
      </ConversionRates>
"""


def _rates_only_xml(account, rates, currency="EUR"):
    body = "<ConversionRates>" + "".join(
        f'<ConversionRate reportDate="{day}" fromCurrency="USD" '
        f'toCurrency="EUR" rate="{rate}" />' for day, rate in rates
    ) + "</ConversionRates>"
    return make_xml(body=body, from_date="2024-01-01", to_date="2024-12-31",
                    account=account).replace(
        'currency="EUR"', f'currency="{currency}"')


def test_transferred_stock_uses_purchase_day_rate_of_other_account():
    """Eine per Depotübertrag gekommene Aktie behält ihren Kauftag. Dessen
    Tageskurs hat nur der Export des abgebenden Kontos; die Kontoberechnung
    nimmt ihn von dort, auch wenn dieses Konto außerhalb des Steuerjahres
    liegt. Ein Konto mit anderer Basiswährung liefert keine Kurse."""
    import io
    from openpyxl import load_workbook

    receiving = ("empfang_2025.xml",
                 make_xml(body=TRANSFERRED_STOCK_BODY, account="U902"))

    def lot_and_final(files):
        at = run_app(make_dataset(files))
        assert_no_exception(at, "übertragene Aktie")
        payload = at.session_state['snapshot']['payload']
        lot, = payload['reports'][0]['fx_correction_details']
        final = ui_model.build_final_values(payload['merged'],
                                            ui_model.default_toggles())
        notices = {n['id'] for n in ui_model.collect_notices(payload['merged'])}
        at.session_state['nav'] = 'export'
        at.run()
        assert_no_exception(at, "übertragene Aktie im Export")
        wb = load_workbook(io.BytesIO(at.session_state['export_cache']['xlsx']))
        ecb_note = any('EZB-Referenzkurs vom 2024-07-01' in str(value)
                       for sheet in wb
                       for row in sheet.iter_rows(values_only=True)
                       for value in row)
        assert ecb_note == bool(lot['fx_open_ecb_date']), lot
        return lot, final, notices

    # Allein: EZB-Referenzkurs des Kauftags (1,0745 USD je EUR), kein Prüffall.
    lot, final, notices = lot_and_final([receiving])
    assert lot['fx_open_ecb_date'] == '2024-07-01', lot
    assert abs(final['zeile_19'] - (1000 * .85 - 900 / 1.0745)) < 1e-6, final['zeile_19']
    assert 'tageskurs_kaufkurs_ezb' in notices
    assert 'tageskurs_kaufkurs_ersatz' not in notices

    # Mit dem Export des abgebenden Kontos (2024) und einem USD-Konto, dessen
    # abweichender Kurs am Kauftag nicht übernommen werden darf.
    lot, final, notices = lot_and_final([
        ("usd_2024.xml", _rates_only_xml("U903", [("2024-07-01", "0.5")], "USD")),
        ("abgabe_2024.xml", _rates_only_xml("U901", [("2024-07-01", "0.93"),
                                                     ("2025-10-01", "0.99")])),
        receiving,
    ])
    assert lot['fx_open_substitute_date'] == lot['fx_open_ecb_date'] == '', lot
    assert lot['fx_open'] == 0.93 and lot['fx_close'] == 0.85, lot
    # 1.000 USD × 0,85 − 900 USD × 0,93; der eigene Kurs des Verkaufstags gilt.
    assert abs(final['zeile_19'] - (1000 * .85 - 900 * .93)) < 1e-6, final['zeile_19']
    assert not notices & {'tageskurs_kaufkurs_ersatz', 'tageskurs_kaufkurs_ezb'}


def test_unknown_premium_is_not_shown_as_zero():
    """Short aus einer Vorjahres-Call-Andienung, Prämie nicht ablesbar (Split
    ohne Kapitalmaßnahmen): Tabelle und TXT nennen den Betrag unbekannt."""
    from tests.test_cross_year_call_short import (
        PREMIUM, RATES, STRIKE, cover, prior, statement)
    main = statement(cover(price=24, qty=200, basis=(STRIKE + PREMIUM) / 200),
                     rates=RATES)
    at = run_app(make_dataset([("2026.xml", main), ("2025.xml", prior())]),
                 nav='rechenwege')
    assert_no_exception(at, "unbekannte Prämie")
    dropped, = at.session_state['snapshot']['payload']['merged']['audit'][
        'stillhalter_corrections_dropped']
    assert dropped['leftover_raw'] is None, dropped
    assert '| 200 | unbekannt |' in all_markdown(at)
    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "unbekannte Prämie im Export")
    assert 'Betrag roh unbekannt' in at.session_state['export_cache']['txt']


def test_transferred_assigned_stock_is_a_review_case():
    """Aktien aus einer Put-Andienung in einem anderen Konto (hier nur mit
    Vorjahres-Export hochgeladen), nach dem Übertrag verkauft: Die Prämie
    steckt noch einmal im Ergebnis. Prüffall mit Betrag, Werte unverändert."""
    receiving = ("empfang_2025.xml",
                 make_xml(body=TRANSFERRED_STOCK_BODY, account="U902"))
    rates = _rates_only_xml("U901", [("2024-07-01", "0.93")])
    # Strike 95 x 10 Stück, fortgeführte Basis 900: 50 USD Prämie.
    assigned = rates.replace("<ConversionRates>", """<Trades>
        <Trade accountId="U901" assetCategory="STK" symbol="XSTK" conid="555" transactionType="BookTrade" notes="A" buySell="BUY" openCloseIndicator="O" quantity="10" tradePrice="95" cost="950" proceeds="-950" fifoPnlRealized="0" fxRateToBase="0.93" currency="USD" levelOfDetail="EXECUTION" tradeID="a1" transactionID="l9" dateTime="2024-07-01 10:00:00" tradeDate="2024-07-01" reportDate="2024-07-01" />
      </Trades><ConversionRates>""")
    finals = []
    for xml, expected in ((rates, False), (assigned, True)):
        at = run_app(make_dataset([("abgabe_2024.xml", xml), receiving]),
                     nav='prueffaelle')
        assert_no_exception(at, "übertragene angediente Aktie")
        merged = at.session_state['snapshot']['payload']['merged']
        finals.append(ui_model.build_final_values(
            merged, ui_model.default_toggles()))
        found = [n for n in ui_model.collect_notices(merged)
                 if n['id'] == 'transferred_assigned_stock']
        assert bool(found) is expected, found
        if expected:
            assert 'zusammen rund 50,00 USD' in found[0]['body']
            assert ('im Konto U902 stammen aus einer Put-Andienung im Konto '
                    'U901') in all_markdown(at)
    assert finals[0] == finals[1]


def test_partnership_trade_is_included_in_topf2_with_notice_and_export():
    uso_xml = make_xml().replace(
        'symbol="FAKE" description="FAKE ETF" conid="2" '
        'isin="XX0000000001"',
        'symbol="USO" description="United States Oil Fund LP" conid="2" '
        'isin="US91232N2071"',
    )
    dataset = make_dataset([("uso.xml", uso_xml)])
    at = run_app(dataset, nav='prueffaelle')
    assert_no_exception(at, "Personengesellschaft in Prüffälle")
    rendered_pruef = all_markdown(at)
    assert "US-Personengesellschaften in Topf 2 enthalten" in rendered_pruef
    assert "USO" in rendered_pruef
    assert "US91232N2071" in rendered_pruef
    assert "45,00" in rendered_pruef
    assert "Verlust (Z. 22)" in rendered_pruef
    expander_labels = [e.label for e in at.expander]
    assert any("US-Personengesellschaften (LP/PTP)" in lbl for lbl in expander_labels), expander_labels

    report = at.session_state['snapshot']['payload']['merged']
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    # Topf 2 = AAPL-Dividende 100 EUR + USO-Trade 45 EUR = 145 EUR; Topf 1 = 180 EUR
    assert abs(final['options_gain'] - 45.0) < 1e-6
    assert abs(final['topf_2'] - 145.0) < 1e-6
    assert abs(final['zeile_19'] - 325.0) < 1e-6

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Personengesellschaft im Export")
    rendered = all_markdown(at)
    assert "Detailabstimmung: 2 Trades, 2 Wertpapiere" in rendered
    assert "Details Topf 2: 45,00 EUR" in rendered
    txt = at.session_state['export_cache']['txt']
    assert "PERSONENGESELLSCHAFTEN (PRÜFHINWEIS · IN TOPF 2 ENTHALTEN)" in txt
    assert "Summe in Topf 2 (Z. 19) 45,00 EUR, davon Verlust (Z. 22) 0,00 EUR" in txt
    assert "QSt beobachtet (nicht in Z. 41)" in txt


FUTURE_OPTION_BODY = """
      <Trades>
        <Trade accountId="U123" assetCategory="FOP" symbol="FUTP P100" description="FUTP JUN25 100 P" conid="5001" underlyingConid="7001" underlyingSymbol="FUTP" tradeID="s1" transactionID="s1" reportDate="2025-06-01" dateTime="2025-06-01 10:00:00" buySell="SELL" openCloseIndicator="O" quantity="-1" tradePrice="2" closePrice="2" proceeds="200" cost="-197.53" fifoPnlRealized="0" fxRateToBase="1" ibCommission="-2.47" currency="EUR" strike="100" expiry="2025-06-20" putCall="P" multiplier="100" levelOfDetail="EXECUTION" transactionType="ExchTrade" />
        <Trade accountId="U123" assetCategory="FOP" symbol="FUTP P100" description="FUTP JUN25 100 P" conid="5001" underlyingConid="7001" underlyingSymbol="FUTP" tradeID="a1" transactionID="a1" reportDate="2025-06-20" dateTime="2025-06-20 16:20:00" buySell="BUY" openCloseIndicator="C" quantity="1" tradePrice="0" closePrice="0" proceeds="0" cost="197.53" fifoPnlRealized="0" fxRateToBase="1" ibCommission="-2.47" currency="EUR" strike="100" expiry="2025-06-20" putCall="P" multiplier="100" notes="A" levelOfDetail="EXECUTION" transactionType="BookTrade" />
        <Trade accountId="U123" assetCategory="FUT" symbol="FUTP" description="FUTP SEP25" conid="7001" tradeID="d1" transactionID="d1" reportDate="2025-06-20" dateTime="2025-06-20 16:20:00" buySell="BUY" openCloseIndicator="O" quantity="1" tradePrice="100" closePrice="100" proceeds="-10000" cost="10000" fifoPnlRealized="0" fxRateToBase="1" ibCommission="0" currency="EUR" multiplier="100" notes="A" levelOfDetail="EXECUTION" transactionType="BookTrade" />
        <Trade accountId="U123" assetCategory="FUT" symbol="FUTP" description="FUTP SEP25" conid="7001" tradeID="c1" transactionID="c1" reportDate="2025-08-01" dateTime="2025-08-01 10:00:00" buySell="SELL" openCloseIndicator="C" quantity="-1" tradePrice="98.5" closePrice="98.5" proceeds="9850" cost="-9804.94" fifoPnlRealized="45.06" fxRateToBase="1" ibCommission="0" currency="EUR" multiplier="100" levelOfDetail="EXECUTION" transactionType="ExchTrade" />
        <Trade accountId="U123" assetCategory="FUT" symbol="FUTP" description="FUTP SEP25" conid="7001" tradeID="" transactionID="d1" reportDate="2025-08-01" dateTime="2025-08-01 10:00:00" openDateTime="2025-06-20 16:20:00" buySell="SELL" quantity="1" cost="9804.94" fifoPnlRealized="45.06" fxRateToBase="1" currency="EUR" multiplier="100" levelOfDetail="CLOSED_LOT" />
      </Trades>
"""


def test_future_option_assignment_is_transparent_in_ui():
    """FOP-Andienung end-to-end: IBKR-Basis = Strike - Netto-Praemie + Gebuehr.
    Erwartung: Praemie 197,53 separat in Topf 2, FUT-PnL 45,06 -> -152,47
    (Basis Strike + Gebuehr), Notice + Rechenwege-Expander + Textbericht +
    Excel zeigen die Korrektur, kein Prueffall."""
    import io
    from openpyxl import load_workbook

    dataset = make_dataset([("fop.xml", make_xml(body=FUTURE_OPTION_BODY))])
    at = run_app(dataset, nav='rechenwege')
    assert_no_exception(at, "FOP-Andienung in Rechenwege")
    report = at.session_state['snapshot']['payload']['merged']
    corrections = report['audit']['future_assignment_corrections']
    assert len(corrections) == 1, corrections
    assert abs(corrections[0]['amount_eur'] - 197.53) < 1e-6
    assert abs(corrections[0]['assignment_commission_raw'] + 2.47) < 1e-6
    assert not report['audit']['stillhalter_corrections_dropped']
    assert not report['audit']['stillhalter_unmatched']
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    # Topf 2 = Cash-Effekt: +200 -2.47 -2.47 -10000 +9850 = 45.06
    assert abs(final['zeile_19'] - 45.06) < 1e-6, final['zeile_19']
    assert abs(final['options_gain'] - 197.53) < 1e-6
    assert abs(final['options_loss'] + 152.47) < 1e-6

    rendered = all_markdown(at)
    assert "Future-Optionen: Prämie aus Future-Ergebnis herausgerechnet" in rendered
    assert "Andienungsgebühren bleiben Anschaffungsnebenkosten" in rendered
    assert "späterer Close (CLOSED_LOT)" in rendered
    assert "197,53" in rendered
    # Nutzersichtbare Doku nennt den Fall im Report
    assert "davon 1 Future-Option(en) mit 197,53 EUR" in rendered
    expander_labels = [expander.label for expander in at.expander]
    assert any(label.startswith("Future-Optionen · 1 Andienungskorrektur")
               for label in expander_labels), expander_labels
    assert not any(label.startswith("Nicht zuordenbare Stillhalter-Korrekturen")
                   for label in expander_labels)

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "FOP-Andienung im Export")
    exports = at.session_state['export_cache']
    assert "davon Future-Optionen: 1 Andienung(en), 197,53 EUR" in exports['txt']
    assert "Future-Ergebnis bereinigt:" in exports['txt']
    assert "Andienungsgebühren bleiben Anschaffungsnebenkosten" in exports['txt']
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    details = wb['Trade-Details 2025']
    fut_rows = [row for row in details.iter_rows(values_only=True)
                if row and any(isinstance(v, str) and 'Prämie separiert' in v
                               for v in row)]
    assert fut_rows, "FUT-Close-Zeile muss als korrigiert markiert sein"


PRIOR_SHORT_OPEN = """
      <Trades>
        <Trade accountId="U123" assetCategory="OPT" conid="123" underlyingConid="1230" underlyingSymbol="SYN" symbol="SYN 251219P00100000" description="SYN 19DEC25 100 P" strike="100" putCall="P" expiry="2025-12-19" currency="EUR" tradeID="o1" transactionID="o1" reportDate="2024-12-20" tradeDate="2024-12-20" dateTime="2024-12-20 10:00:00" buySell="SELL" openCloseIndicator="O" quantity="-1" tradePrice="2" closePrice="2" proceeds="200" cost="-199" fifoPnlRealized="0" fxRateToBase="1" ibCommission="-1" transactionType="ExchTrade" multiplier="100" levelOfDetail="EXECUTION" />
      </Trades>
"""

PRIOR_SHORT_CLOSE = """
      <Trades>
        <Trade accountId="U123" assetCategory="OPT" conid="123" underlyingConid="1230" underlyingSymbol="SYN" symbol="SYN 251219P00100000" description="SYN 19DEC25 100 P" strike="100" putCall="P" expiry="2025-12-19" currency="EUR" tradeID="c1" transactionID="c1" reportDate="2025-02-10" tradeDate="2025-02-10" dateTime="2025-02-10 10:00:00" buySell="BUY" openCloseIndicator="C" quantity="1" tradePrice="0.5" closePrice="0.5" proceeds="-50" cost="199" fifoPnlRealized="148" fxRateToBase="1" ibCommission="-1" transactionType="ExchTrade" multiplier="100" levelOfDetail="EXECUTION" />
      </Trades>
"""


def test_prior_year_short_without_prior_year_xml():
    """Nur das Steuerjahr hochgeladen: Das Closed Lot belegt den Vorjahres-
    Short (Prämie 199 EUR). Zeile 19 = -51 EUR, ein normaler Prüffall."""
    lot = ('<Trade accountId="U123" assetCategory="OPT" conid="123" '
           'underlyingSymbol="SYN" symbol="SYN 251219P00100000" strike="100" '
           'putCall="P" expiry="2025-12-19" currency="EUR" transactionID="o1" '
           'closingTransactionID="c1" reportDate="2025-02-10" tradeDate="2025-02-10" '
           'dateTime="2025-02-10 10:00:00" openDateTime="2024-11-05 10:00:00" '
           'buySell="BUY" openCloseIndicator="C" quantity="-1" cost="-199" '
           'fifoPnlRealized="148" fxRateToBase="1" multiplier="100" '
           'levelOfDetail="CLOSED_LOT" />')
    dataset = make_dataset([("main_2025.xml", make_xml(
        body=PRIOR_SHORT_CLOSE.replace('</Trades>', lot + '</Trades>')))])
    at = run_app(dataset, nav='prueffaelle')
    assert_no_exception(at, "Vorjahres-Short aus Closed Lot")
    report = at.session_state['snapshot']['payload']['merged']
    values = ui_model.build_final_values(report, ui_model.effective_toggles(
        ui_model.default_toggles(), ui_model.toggle_availability(report)))
    assert abs(values['zeile_19'] + 51) < 1e-9, values['zeile_19']
    text = "\n".join(m.value for m in at.markdown)
    assert 'Vorjahres-Shorts ohne Vorjahres-XML zugeordnet' in text
    assert 'Glattstellung ohne Eröffnungs-Verkauf' not in text

    at = run_app(dataset, nav='rechenwege')
    assert_no_exception(at, "Rechenwege")
    assert '2024 (laut Closed Lot)' in "\n".join(m.value for m in at.markdown)


def test_zufluss_toggle_covers_prior_year_closings():
    """Vorjahres-Short (Prämie 199 EUR) im Steuerjahr zurückgekauft (IBKR-PnL
    148 EUR). An: nur der Rückkauf zählt, Zeile 19 = -51 EUR. Aus: die
    Prämie bleibt im Steuerjahr, Zeile 19 = 148 EUR; Hinweis, Aufschlüsselung
    und Export folgen dem Schalter."""
    import io
    from openpyxl import load_workbook

    dataset = make_dataset([
        ("history_2024.xml", make_xml(body=PRIOR_SHORT_OPEN,
                                      from_date="2024-01-01",
                                      to_date="2024-12-31")),
        ("main_2025.xml", make_xml(body=PRIOR_SHORT_CLOSE)),
    ])
    at = run_app(dataset, nav='kap')
    assert_no_exception(at, "Vorjahres-Glattstellung")
    report = at.session_state['snapshot']['payload']['merged']
    assert abs(report['audit']['prior_zufluss_correction_eur'] - 199) < 1e-9
    assert not [c for c in report['audit'].get('stillhalter_details', [])
                if c.get('is_cross_year')]

    dataset_id = dataset['dataset_id']
    toggle_key = f"_ui_tg_zufluss_{dataset_id[:12]}"
    assert at.checkbox(key=toggle_key).value is True
    availability = ui_model.toggle_availability(report)
    on = ui_model.build_final_values(report, ui_model.effective_toggles(
        ui_model.default_toggles(), availability))
    assert abs(on['zeile_19'] + 51) < 1e-9, on['zeile_19']
    assert "Interner Abstimmungsfehler" not in "\n".join(
        e.value for e in at.error)

    at.checkbox(key=toggle_key).uncheck().run()
    assert_no_exception(at, "Zuflussprinzip aus")
    toggles = at.session_state['domain'][dataset_id]['toggles']
    assert toggles['zufluss'] is False
    off = ui_model.build_final_values(
        report, ui_model.effective_toggles(toggles, availability))
    assert abs(off['zeile_19'] - 148) < 1e-9, off['zeile_19']
    assert abs(off['zeile_19'] - (off['topf_1'] + off['topf_2'])) < 1e-9
    assert "Interner Abstimmungsfehler" not in "\n".join(
        e.value for e in at.error)
    assert "Zufluss-Anpassung" in all_markdown(at)

    at.session_state['nav'] = 'rechenwege'
    at.run()
    assert_no_exception(at, "Rechenwege bei Zuflussprinzip aus")
    rendered = all_markdown(at)
    assert "Zuflussprinzip ausgeschaltet" in rendered
    assert "Glattstellungen nicht korrigiert" in rendered

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Export bei Zuflussprinzip aus")
    exports = at.session_state['export_cache']
    assert "Zuflussprinzip (BMF Rn. 25, 33): DEAKTIVIERT (Vergleichsrechnung)" in exports['txt']
    assert "199,00 EUR Vorjahres-Prämien bleiben im Steuerjahr" in exports['txt']
    assert "Berichtigungspflicht bestehen (§ 153 Abs. 1 AO)" in exports['txt']
    assert ("EINTRAGUNGEN (VERGLEICHSRECHNUNG OHNE ZUFLUSSPRINZIP)"
            in exports['txt'])
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    details = wb['Trade-Details 2025']
    assert not [row for row in details.iter_rows(values_only=True)
                if row and any(isinstance(v, str)
                               and 'Vorjahres-Zufluss-Korrektur' in v
                               for v in row)]
    summary_text = [v for row in wb['Zusammenfassung'].iter_rows(values_only=True)
                    for v in row if isinstance(v, str)]
    assert any(v.startswith("Zuflussprinzip ausgeschaltet (Vergleichsrechnung, "
                            "kein Wahlrecht; BMF Rn. 25, 33): 199,00 EUR")
               for v in summary_text), summary_text[:20]

    at.checkbox(key=toggle_key).check().run()
    at.session_state['nav'] = 'export'
    at.run()
    exports = at.session_state['export_cache']
    assert "Zuflussprinzip (BMF Rn. 25, 33): AKTIV" in exports['txt']
    assert "VERGLEICHSRECHNUNG OHNE ZUFLUSSPRINZIP" not in exports['txt']
    wb = load_workbook(io.BytesIO(exports['xlsx']))
    assert [row for row in wb['Trade-Details 2025'].iter_rows(values_only=True)
            if row and any(isinstance(v, str)
                           and 'Vorjahres-Zufluss-Korrektur' in v
                           for v in row)]
    assert not any(
        isinstance(v, str) and v.startswith("Zuflussprinzip ausgeschaltet")
        for row in wb['Zusammenfassung'].iter_rows(values_only=True)
        for v in row)


def _french_ftt_body(described_quantity=170):
    """Realmuster: Tages-FTT ueber zwei Kauf-Fills derselben
    Sekunde, Verkauf am Folgetag in zwei Fills derselben Sekunde, drei Lots."""
    return f"""
      <Trades>
        <Trade accountId="U123" assetCategory="STK" subCategory="COMMON" symbol="HO" description="THALES" conid="917799" isin="FR0000121329" tradeID="8100001" transactionID="9100001" reportDate="2025-06-19" tradeDate="2025-06-19" dateTime="2025-06-19 09:18:02" buySell="BUY" openCloseIndicator="O" quantity="73" tradePrice="154.85" closePrice="154.85" proceeds="-11304.05" cost="11309.702025" fifoPnlRealized="0" fxRateToBase="1" ibCommission="-5.652025" taxes="0" currency="EUR" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U123" assetCategory="STK" subCategory="COMMON" symbol="HO" description="THALES" conid="917799" isin="FR0000121329" tradeID="8100002" transactionID="9100002" reportDate="2025-06-19" tradeDate="2025-06-19" dateTime="2025-06-19 09:18:02" buySell="BUY" openCloseIndicator="O" quantity="97" tradePrice="154.8" closePrice="154.8" proceeds="-15015.6" cost="15023.1078" fifoPnlRealized="0" fxRateToBase="1" ibCommission="-7.5078" taxes="0" currency="EUR" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U123" assetCategory="STK" subCategory="COMMON" symbol="HO" description="THALES" conid="917799" isin="FR0000121329" tradeID="8100003" transactionID="9100003" reportDate="2025-06-20" tradeDate="2025-06-20" dateTime="2025-06-20 10:00:13" buySell="SELL" openCloseIndicator="C" quantity="-100" tradePrice="157.35" closePrice="157.35" proceeds="15735" cost="-15491.391825" fifoPnlRealized="235.740675" fxRateToBase="1" ibCommission="-7.8675" taxes="0" currency="EUR" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U123" assetCategory="STK" subCategory="COMMON" symbol="HO" description="THALES" conid="917799" isin="FR0000121329" tradeID="8100004" transactionID="9100004" reportDate="2025-06-20" tradeDate="2025-06-20" dateTime="2025-06-20 10:00:13" buySell="SELL" openCloseIndicator="C" quantity="-70" tradePrice="157.35" closePrice="157.35" proceeds="11014.5" cost="-10841.418" fifoPnlRealized="167.57475" fxRateToBase="1" ibCommission="-5.50725" taxes="0" currency="EUR" levelOfDetail="EXECUTION" transactionType="ExchTrade" multiplier="1" />
        <Trade accountId="U123" assetCategory="STK" symbol="HO" conid="917799" isin="FR0000121329" tradeID="" transactionID="9100001" reportDate="2025-06-20" dateTime="2025-06-20 10:00:13" openDateTime="2025-06-19 09:18:02" buySell="SELL" quantity="73" cost="11309.702025" fifoPnlRealized="171.1047" fxRateToBase="1" currency="EUR" multiplier="1" levelOfDetail="CLOSED_LOT" />
        <Trade accountId="U123" assetCategory="STK" symbol="HO" conid="917799" isin="FR0000121329" tradeID="" transactionID="9100002" reportDate="2025-06-20" dateTime="2025-06-20 10:00:13" openDateTime="2025-06-19 09:18:02" buySell="SELL" quantity="27" cost="4181.6898" fifoPnlRealized="64.635975" fxRateToBase="1" currency="EUR" multiplier="1" levelOfDetail="CLOSED_LOT" />
        <Trade accountId="U123" assetCategory="STK" symbol="HO" conid="917799" isin="FR0000121329" tradeID="" transactionID="9100002" reportDate="2025-06-20" dateTime="2025-06-20 10:00:13" openDateTime="2025-06-19 09:18:02" buySell="SELL" quantity="70" cost="10841.418" fifoPnlRealized="167.57475" fxRateToBase="1" currency="EUR" multiplier="1" levelOfDetail="CLOSED_LOT" />
      </Trades>
      <StmtFunds>
        <StatementOfFundsLine accountId="U123" currency="EUR" fxRateToBase="1" assetCategory="STK" symbol="HO" conid="917799" isin="FR0000121329" reportDate="2025-06-19" date="2025-06-19" settleDate="2025-06-19" activityCode="TTAX" activityDescription="French Daily Trade Charge Tax HO {described_quantity}" amount="-78.96" tradeID="9100005" transactionID="9100005" levelOfDetail="BaseCurrency" />
      </StmtFunds>
"""


def test_transaction_tax_daily_aggregate_is_transparent_in_ui():
    """Issue #89 end-to-end: Tages-FTT wird verteilt und im Ergebnis, in der
    Notice, im Rechenwege-Expander und im Textbericht sichtbar; bei
    abweichender Stueckzahl nennt der Prueffall den Grund."""
    at = run_app(make_dataset([("ftt.xml", make_xml(body=_french_ftt_body()))]),
                 nav='rechenwege')
    assert_no_exception(at, "Tages-FTT in Rechenwege")
    report = at.session_state['snapshot']['payload']['merged']
    audit = report['audit']['transaction_tax']
    assert audit['applied_count'] == 1 and audit['distributed_count'] == 1
    assert audit['unmatched_count'] == 0
    assert abs(audit['applied_eur'] - 78.96) < 1e-6
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert abs(final['zeile_20'] - (235.740675 + 167.57475 - 78.96)) < 1e-6
    rendered = all_markdown(at)
    assert "Transaktionssteuer berücksichtigt" in rendered
    assert "1 Tagesbuchung(en) wurden auf mehrere Teilausführungen" in rendered
    assert "Kaufsteuer über CLOSED_LOT im realisierten Ergebnis berücksichtigt" in rendered
    expander_labels = [expander.label for expander in at.expander]
    assert any(label.startswith("Transaktionssteuer (TTAX) · 1 Buchung(en), 78,96 EUR")
               for label in expander_labels), expander_labels

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Tages-FTT im Export")
    txt = at.session_state['export_cache']['txt']
    assert "TRANSAKTIONSSTEUER (TTAX, §20 Abs. 4 EStG)" in txt
    assert "auf 2 Teilausführungen verteilt" in txt

    # Stueckzahl im Buchungstext passt nicht: Prueffall mit lesbarem Grund.
    at = run_app(make_dataset([("ftt-mismatch.xml",
                                make_xml(body=_french_ftt_body(described_quantity=160)))]),
                 nav='prueffaelle')
    assert_no_exception(at, "Tages-FTT mit abweichender Stueckzahl")
    report = at.session_state['snapshot']['payload']['merged']
    assert report['audit']['transaction_tax']['unmatched_count'] == 1
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert abs(final['zeile_20'] - (235.740675 + 167.57475)) < 1e-6
    rendered = all_markdown(at)
    assert "Cash-Buchungen ohne automatische Zuordnung" in rendered
    assert "TTAX-Gründe: 1× Stückzahl im Buchungstext passt nicht" in rendered


def test_guidance_copy_and_rechenwege_grouping():
    dataset = make_dataset([("synthetic_2025.xml", make_xml())])

    at = run_app(dataset, nav='rechenwege')
    assert_no_exception(at, "gegliederte Rechenwege")
    tab_labels = [tab.label for tab in at.tabs]
    assert tab_labels == [
        "Methoden im Report",
        "Produktzuordnungen",
        "Berechnung & Diagnose",
        "Steuerlogik",
        "XML & Verarbeitung",
        "Diagnose",
        "Rechtliches",
    ]
    captions = "\n".join(c.value for c in at.caption)
    assert "Die konkrete Wirkung steht jeweils direkt darunter" in captions
    assert "meldet Fondswerte auf Anlage KAP-INV" in captions
    rendered = all_markdown(at)
    assert "Methoden im aktuellen Report" not in rendered
    assert "Aktive Methoden im Report" in rendered
    assert "Produkte aus dem Upload · inklusive Vorjahreshistorie" in rendered
    assert "Eigenverantwortliche Nutzung" in rendered
    assert "in der Browser-Fassung im Browser" in rendered
    assert "Die Angaben zum Anbieter stehen im [Impressum](https://konvexinvestment.de/impressum/)" in rendered
    assert "Zwei-Töpfe-Struktur" in rendered
    assert "Schritt 1: XML-Extraktion" in rendered
    expander_labels = [expander.label for expander in at.expander]
    assert "InvStG-Klassifizierung · Fondsarten und betroffene Produkte" not in expander_labels
    assert "Produkte aus dem Upload · inklusive Vorjahreshistorie" not in expander_labels
    assert any(label.startswith("Gesamtkatalog ·") for label in expander_labels)
    assert "Haftung, Datenschutz und Rechtsstand" not in expander_labels
    assert "Regeln anzeigen - So kommen die Ergebnisse zustande" not in expander_labels
    assert "Berechnungsdetails - So werden die XML-Daten verarbeitet" not in expander_labels

    kap_body = SYNTHETIC_BODY.replace(
        'assetCategory="STK" subCategory="COMMON" symbol="AAPL"',
        'assetCategory="OPT" subCategory="" underlyingSymbol="AAPL" '
        'underlyingConid="10" '
        'symbol="AAPL  250620C00200000"',
        1,
    )
    kap_at = run_app(
        make_dataset([("synthetic_kap_2025.xml", make_xml(body=kap_body))]),
        nav='kap',
    )
    assert_no_exception(kap_at, "direkte Topf-2-Aufschlüsselung")
    rendered = all_markdown(kap_at)
    expander_labels = [expander.label for expander in kap_at.expander]
    assert "Aufschlüsselung Topf 2" in rendered
    assert "Aufschlüsselung Topf 2" not in expander_labels

    at.session_state['nav'] = 'kap_inv'
    at.run()
    assert_no_exception(at, "KAP-INV-Hierarchie")
    rendered = all_markdown(at)
    assert "Formularwerte" in rendered
    assert "Noch zu prüfen" in rendered
    assert "Quellensteuer" in rendered

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Export-Erklärung")
    rendered = all_markdown(at)
    captions = "\n".join(c.value for c in at.caption)
    assert "Formularwerte und Detailwerte sind zwei verschiedene Ebenen" in rendered
    assert "Kontrollnachweis und kein zweiter Satz Formularwerte" in captions


def _split_history_bodies(split_text):
    """Issue #98: Put-Andienung und Split 3:1 im Vorjahr, Verkauf im
    Steuerjahr. Prämie 150 EUR steckt in der IBKR-Basis 5.850 statt 6.000."""
    def trade(**fields):
        base = {"accountId": "U123", "levelOfDetail": "EXECUTION",
                "currency": "EUR", "fxRateToBase": "1", "ibCommission": "0"}
        base.update(fields)
        return "<Trade " + " ".join(
            f'{key}="{value}"' for key, value in base.items()) + " />"

    option = dict(assetCategory="OPT", putCall="P", strike="60",
                  expiry="2024-06-21", underlyingSymbol="HXY",
                  symbol="HXY 240621P60", conid="990", underlyingConid="901",
                  multiplier="100")
    history = f"""<Trades>
{trade(tradeID="h1", transactionID="h1", transactionType="ExchTrade",
       buySell="SELL", openCloseIndicator="O", quantity="-1", tradePrice="1.5",
       dateTime="2024-05-01 10:00:00", tradeDate="2024-05-01",
       reportDate="2024-05-01", fifoPnlRealized="0", **option)}
{trade(tradeID="h2", transactionID="h2", transactionType="BookTrade",
       buySell="BUY", openCloseIndicator="C", quantity="1", tradePrice="0",
       cost="150", dateTime="2024-06-21 16:20:00", tradeDate="2024-06-21",
       reportDate="2024-06-21", fifoPnlRealized="0", **option)}
{trade(tradeID="h3", transactionID="h3", assetCategory="STK", symbol="HXY",
       conid="901", transactionType="BookTrade", buySell="BUY",
       openCloseIndicator="O", quantity="100", tradePrice="60", cost="5850",
       proceeds="-6000", dateTime="2024-06-21 16:20:00",
       tradeDate="2024-06-21", reportDate="2024-06-21", fifoPnlRealized="0")}
</Trades>
<CorporateActions>
<CorporateAction accountId="U123" assetCategory="STK" levelOfDetail="DETAIL" type="FS"
  actionID="A9" transactionID="T1" conid="901" symbol="HXY.OLD"
  quantity="-100" dateTime="2024-09-03 20:25:00" reportDate="2024-09-04"
  description="{split_text}" />
<CorporateAction accountId="U123" assetCategory="STK" levelOfDetail="DETAIL" type="FS"
  actionID="A9" transactionID="T2" conid="902" symbol="HXY"
  quantity="300" dateTime="2024-09-03 20:25:00" reportDate="2024-09-04"
  description="{split_text}" />
</CorporateActions>"""
    main = f"""<Trades>
{trade(tradeID="m1", transactionID="m1", assetCategory="STK", symbol="HXY",
       conid="902", transactionType="ExchTrade", buySell="SELL",
       openCloseIndicator="C", quantity="-300", tradePrice="25",
       cost="-5850", proceeds="7500", dateTime="2025-04-10 10:00:00",
       tradeDate="2025-04-10", reportDate="2025-04-10",
       fifoPnlRealized="1650")}
<Lot accountId="U123" levelOfDetail="CLOSED_LOT" assetCategory="STK" symbol="HXY"
  conid="902" transactionID="h3" currency="EUR" fxRateToBase="1"
  quantity="300" buySell="SELL"
  cost="5850" fifoPnlRealized="1650" openDateTime="2024-06-21 16:20:00"
  dateTime="2025-04-10 10:00:00" tradeDate="2025-04-10"
  reportDate="2025-04-10" />
</Trades>"""
    return [
        ("hxy_2024.xml", make_xml(body=history, from_date="2024-01-01",
                                  to_date="2024-12-31")),
        ("hxy_2025.xml", make_xml(body=main)),
    ]


def test_stock_split_assignment_is_transparent_in_ui():
    """Issue #98 end-to-end über den Upload zweier Jahres-XMLs: Der Split steht
    nur im Vorjahres-Export. Rechenwege und Textbericht nennen die
    Umrechnung, auch ohne Andienung im Steuerjahr; ohne belegtes Verhältnis
    erscheint der Fall als Prüffall in Rechenwege und Textbericht."""
    text = ("HXY(US0000000901) SPLIT 3 FOR 1 "
            "(HXY, HXY CORP, US0000000902)")
    at = run_app(make_dataset(_split_history_bodies(text)), nav='rechenwege')
    assert_no_exception(at, "Aktiensplit in Rechenwege")
    report = at.session_state['snapshot']['payload']['merged']
    adjustments = report['audit']['stock_split_adjustments']
    assert len(adjustments) == 1, adjustments
    assert adjustments[0]['status'] == 'umgerechnet'
    assert not report['audit']['stillhalter_corrections_dropped']
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    assert abs(final['zeile_20'] - 1500) < 1e-6, final['zeile_20']
    labels = [expander.label for expander in at.expander]
    assert any(label.startswith("Aktiensplits · 1 umgerechnete")
               for label in labels), labels

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Aktiensplit im Export")
    txt = at.session_state['export_cache']['txt']
    assert "STILLHALTERPRÄMIEN" in txt
    assert "Aktiensplit: HXY Andienung 2024-06-21" in txt
    assert "100 Stück der Andienung = 300 Stück im Lot" in txt

    unknown = "HXY(US0000000901) SPLIT (HXY, HXY CORP, US0000000902)"
    at = run_app(make_dataset(_split_history_bodies(unknown)), nav='rechenwege')
    assert_no_exception(at, "Unbelegter Split in Rechenwege")
    report = at.session_state['snapshot']['payload']['merged']
    dropped = report['audit']['stillhalter_corrections_dropped']
    assert [item['reason'] for item in dropped] == [
        'stock_split_ratio_unknown'], dropped
    assert dropped[0]['assignment_date'] == '2024-06-21'
    labels = [expander.label for expander in at.expander]
    assert any(label.startswith("Nicht zuordenbare Stillhalter-Korrekturen · 1")
               for label in labels), labels
    at.session_state['nav'] = 'export'
    at.run()
    txt = at.session_state['export_cache']['txt']
    assert "PRÜFFALL: 1 Stillhalter-Korrektur(en) nicht zuordenbar" in txt
    assert "HXY 2024-06-21" in txt
    # Alle Prüffälle der Oberfläche stehen auch im TXT-Export.
    assert "PRÜFFALL: Stillhalter-Korrektur nicht zuordenbar" in txt


def test_manual_no_invstg_assignment_moves_unknown_etp_to_topf2():
    """Kundenmeldung 12/2026: ein als ETF gefuehrtes ETC liess sich nur ueber
    den InvStG-Schalter aus KAP-INV holen und landete dann bei den Aktien.
    Die manuelle Zuordnung muss es nach Topf 2 bringen, nicht nach Z. 20."""
    dataset = make_dataset([("synthetic_2025.xml", make_xml())])
    dataset_id = dataset['dataset_id']
    isin = 'XX0000000001'
    nv_key = f"_ui_nv_overrides_{dataset_id[:12]}"
    so_key = f"_ui_so_overrides_{dataset_id[:12]}"

    at = run_app(dataset, nav='prueffaelle')
    assert_no_exception(at, "Prüffälle vor Zuordnung")
    gen_before = at.session_state['compute_generation']
    picker = at.multiselect(key=nv_key)
    assert any(isin in str(option) for option in picker.options), \
        picker.options
    report_before = at.session_state['snapshot']['payload']['merged']
    assert isin in report_before['kap_inv']['etf_unknown_isins']

    picker.select(isin)
    at.run()
    assert_no_exception(at, "Prüffälle nach Zuordnung")
    domain = at.session_state['domain'][dataset_id]
    assert domain['no_invstg_overrides'] == [isin]
    assert at.session_state['compute_generation'] == gen_before + 1

    report = at.session_state['snapshot']['payload']['merged']
    assert report['no_invstg_overrides_applied'] == [isin]
    assert report['kap_inv']['etf_unknown_isins'] == []
    assert isin not in report['kap_inv'].get('etf_by_isin', {})
    final = ui_model.build_final_values(report, ui_model.default_toggles())
    # FAKE: 50 USD x 0,9 = 45 EUR in Topf 2; Z. 20 bleibt bei AAPL (180 EUR).
    assert abs(final['options_gain'] - 45.0) < 1e-6
    assert abs(final['topf_2'] - 145.0) < 1e-6
    assert abs(final['zeile_20'] - 180.0) < 1e-6
    assert abs(final['zeile_19'] - 325.0) < 1e-6

    rendered = all_markdown(at)
    assert "Manuell als Kein Investmentfonds zugeordnet" in rendered
    assert "FAKE (XX0000000001)" in rendered
    # Gegenseitiger Ausschluss: in Anlage SO nicht mehr waehlbar (ohne
    # weitere Kandidaten wird die SO-Auswahl gar nicht gerendert).
    so_pickers = [w for w in at.multiselect if w.key == so_key]
    so_options = [str(o) for w in so_pickers for o in w.options]
    assert not any(isin in option for option in so_options), so_options

    at.session_state['nav'] = 'export'
    at.run()
    assert_no_exception(at, "Export nach Zuordnung")
    txt = at.session_state['export_cache']['txt']
    assert "Manuell als Kein Investmentfonds zugeordnet" in txt


# ── Farbschema (dunkel/hell) ────────────────────────────────────────────────

CONFIG_PATH = os.path.join(os.path.dirname(APP_PATH), ".streamlit", "config.toml")
DESIGN_TOGGLE_KEY = "_ui_design_toggle"


def _app_constant(name):
    with open(APP_PATH, encoding='utf-8') as handle:
        tree = ast.parse(handle.read())
    for node in tree.body:
        if (isinstance(node, ast.Assign)
                and any(getattr(t, 'id', None) == name for t in node.targets)):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} fehlt in app.py")


THEME_OPTION_NAMES = ('base', 'primaryColor', 'backgroundColor',
                      'secondaryBackgroundColor', 'textColor')


def _native_theme_options():
    return {name: st_config.get_option(f"theme.{name}")
            for name in THEME_OPTION_NAMES}


def _set_native_theme_options(options):
    for name, value in options.items():
        st_config.set_option(f"theme.{name}", value)


def native_theme_snapshot():
    """Die theme.*-Optionen gelten prozessweit; jeder AppTest stellt Wert und
    Herkunft danach wieder her (siehe setup_function)."""
    return {name: (st_config.get_option(f"theme.{name}"),
                   st_config.get_where_defined(f"theme.{name}"))
            for name in THEME_OPTION_NAMES}


def restore_native_theme(snapshot):
    for name, (value, where_defined) in snapshot.items():
        st_config.set_option(f"theme.{name}", value, where_defined)


_THEME_BEFORE_TEST = []


def setup_function():
    """Ruft der Testlaeufer vor jedem Test auf: theme.*-Optionen sichern."""
    _THEME_BEFORE_TEST.append(native_theme_snapshot())


def teardown_function():
    if _THEME_BEFORE_TEST:
        restore_native_theme(_THEME_BEFORE_TEST.pop())


def test_dark_design_matches_streamlit_config_and_stlite_bundle():
    themes = _app_constant('NATIVE_THEMES')
    palettes = _app_constant('DESIGN_PALETTES')
    dark = themes['dunkel']

    # Das Theme des ersten Laufs kommt aus config.toml (lokal) und index.html
    # (stlite); beide muessen der dunklen Fassung in app.py entsprechen.
    with open(CONFIG_PATH, encoding='utf-8') as handle:
        config_text = handle.read()
    theme_section = config_text.split("[theme]", 1)[1].split("\n[", 1)[0]
    from_config = dict(re.findall(r'^(\w+)\s*=\s*"([^"]*)"', theme_section,
                                  flags=re.M))
    assert from_config == dark, from_config
    with open(INDEX_PATH, encoding='utf-8') as handle:
        index_html = handle.read()
    from_index = dict(re.findall(r'"theme\.(\w+)":\s*"([^"]*)"', index_html))
    assert from_index == dark, from_index

    assert set(themes) == set(palettes) == {'dunkel', 'hell'}
    assert set(palettes['dunkel']) == set(palettes['hell'])
    assert themes['hell']['base'] == 'light'
    for design, palette in palettes.items():
        native = themes[design]
        assert palette['bg'] == native['backgroundColor'], design
        assert palette['ink'] == native['textColor'], design
        assert palette['accent'] == native['primaryColor'], design


def _toggle_glyph(at):
    """Sichtbares Zielsymbol des Schalters (aus _design_toggle_glyph_css)."""
    found = re.findall(r'stIconMaterial"\]::before \{ content: "(\w+)"; \}',
                       all_markdown(at))
    assert len(found) == 1, found
    return found[0]


def _toggle_identity(at):
    """Was stlite (Streamlit 1.45) in die Widget-ID des Schalters rechnet."""
    toggle = at.button(key=DESIGN_TOGGLE_KEY)
    return toggle.label, toggle.help, toggle.proto.icon


def test_design_switch_on_start_screen():
    saved = native_theme_snapshot()
    themes = _app_constant('NATIVE_THEMES')
    palettes = _app_constant('DESIGN_PALETTES')
    try:
        _set_native_theme_options(themes['dunkel'])
        at = run_app()
        assert_no_exception(at, "Start-Screen dunkel")
        toggle = at.button(key=DESIGN_TOGGLE_KEY)
        assert _toggle_glyph(at) == 'light_mode'
        identity = _toggle_identity(at)
        assert identity[0] and identity[1] and identity[2], identity
        assert f"--bg: {palettes['dunkel']['bg']};" in all_markdown(at)

        # Start-Screen endet mit st.stop(): der Wechsel muss trotzdem
        # Streamlits Theme umstellen und im Folgelauf das helle CSS zeigen.
        toggle.click()
        at.run()
        assert_no_exception(at, "Start-Screen hell")
        assert at.session_state['ui_design'] == 'hell'
        assert _native_theme_options() == themes['hell']
        rendered = all_markdown(at)
        assert f"--bg: {palettes['hell']['bg']};" in rendered
        assert f"--bg: {palettes['dunkel']['bg']};" not in rendered
        assert 'start-title' in rendered
        assert _toggle_glyph(at) == 'dark_mode'
        # Gleiche Beschriftung, Tooltip und Symbol: unter stlite bleibt die
        # Widget-ID und damit der Tastaturfokus auf dem Schalter erhalten.
        assert _toggle_identity(at) == identity
    finally:
        restore_native_theme(saved)


def test_design_switch_keeps_report_state_and_restores_dark():
    saved = native_theme_snapshot()
    themes = _app_constant('NATIVE_THEMES')
    palettes = _app_constant('DESIGN_PALETTES')
    try:
        _set_native_theme_options(themes['dunkel'])
        dataset = make_dataset([("synthetic_2025.xml", make_xml())])
        at = run_app(dataset, nav='kap')
        assert_no_exception(at, "Bericht dunkel")
        generation = at.session_state['compute_generation']
        snapshot_key = at.session_state['snapshot']['input_key']

        at.button(key=DESIGN_TOGGLE_KEY).click()
        at.run()
        assert_no_exception(at, "Bericht hell")
        assert _native_theme_options() == themes['hell']
        assert f"--bg: {palettes['hell']['bg']};" in all_markdown(at)
        # Das Farbschema ist reine Darstellung: Bereich und Berechnung bleiben.
        assert at.session_state['nav'] == 'kap'
        assert at.session_state['compute_generation'] == generation
        assert at.session_state['snapshot']['input_key'] == snapshot_key

        # Navigation im hellen Design loest keinen weiteren Wechsel aus.
        at.session_state['nav'] = 'overview'
        at.run()
        assert_no_exception(at, "Navigation hell")
        assert _native_theme_options() == themes['hell']
        assert _toggle_glyph(at) == 'dark_mode'

        # "Alle Daten entfernen" setzt das Farbschema nicht zurueck.
        at.button(key="_ui_reset_all").click()
        at.run()
        assert_no_exception(at, "Reset hell")
        assert at.session_state['ui_design'] == 'hell'
        assert 'start-title' in all_markdown(at)

        at.button(key=DESIGN_TOGGLE_KEY).click()
        at.run()
        assert_no_exception(at, "zurueck dunkel")
        assert at.session_state['ui_design'] == 'dunkel'
        assert _native_theme_options() == themes['dunkel']
        assert f"--bg: {palettes['dunkel']['bg']};" in all_markdown(at)
    finally:
        restore_native_theme(saved)


def test_unknown_design_value_falls_back_to_dark():
    saved = native_theme_snapshot()
    themes = _app_constant('NATIVE_THEMES')
    try:
        _set_native_theme_options(themes['dunkel'])
        at = run_app(session={'ui_design': '<b>neon</b>'})
        assert_no_exception(at, "unbekanntes Farbschema")
        assert _native_theme_options() == themes['dunkel']
        assert _toggle_glyph(at) == 'light_mode'
    finally:
        restore_native_theme(saved)


def test_design_followup_reruns_are_capped():
    """Lokal kann ein zweiter Tab das prozessweite Theme sofort wieder
    umstellen. Simuliert wird das, indem theme.*-Optionen nie wirksam werden:
    der Wechsel bleibt offen, die Folgelaeufe muessen trotzdem enden."""
    saved = native_theme_snapshot()
    themes = _app_constant('NATIVE_THEMES')
    original_set_option = st_config.set_option
    theme_writes = []

    def overwritten_by_other_tab(key, value, *args, **kwargs):
        if key.startswith('theme.'):
            theme_writes.append(key)
            return None
        return original_set_option(key, value, *args, **kwargs)

    try:
        _set_native_theme_options(themes['dunkel'])
        st_config.set_option = overwritten_by_other_tab
        at = run_app(session={'ui_design': 'hell'})
        assert_no_exception(at, "begrenzte Folgelaeufe")
        # Nutzerlauf plus zwei Folgelaeufe, je fuenf theme.*-Optionen.
        assert len(theme_writes) == 3 * len(THEME_OPTION_NAMES), theme_writes
        assert '_design_followup' not in at.session_state
        # Der naechste Nutzerlauf darf es erneut versuchen.
        at.run()
        assert len(theme_writes) == 6 * len(THEME_OPTION_NAMES)
    finally:
        st_config.set_option = original_set_option
        restore_native_theme(saved)


def _rgba(color):
    color = color.strip()
    if color.startswith('#'):
        return tuple(int(color[i:i + 2], 16) for i in (1, 3, 5)) + (1.0,)
    parts = [float(x) for x in re.findall(r'[\d.]+', color)]
    return tuple(parts[:3]) + ((parts[3],) if len(parts) > 3 else (1.0,))


def _over(top, bottom):
    alpha = top[3]
    return tuple(t * alpha + b * (1 - alpha) for t, b in zip(top[:3], bottom[:3])) + (1.0,)


def _contrast(fg, bg):
    def lum(rgb):
        def channel(v):
            v /= 255
            return v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4
        r, g, b = (channel(v) for v in rgb[:3])
        return 0.2126 * r + 0.7152 * g + 0.0722 * b
    bg = _rgba(bg) if isinstance(bg, str) else bg
    fg = _rgba(fg) if isinstance(fg, str) else fg
    fg = _over(fg, bg) if fg[3] < 1 else fg
    hi, lo = sorted((lum(fg), lum(bg)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def test_palettes_meet_wcag_aa_contrast():
    """WCAG 2.2 AA fuer beide Schemata: Text 4,5:1 (1.4.3), Feldgrenzen und
    Bedienelemente 3:1 (1.4.11). Geprueft auf allen Flaechen der Palette und
    auf den getoenten Hinweisflaechen."""
    failures = []
    for design in ('hell', 'dunkel'):
        failures.extend((design,) + failure
                        for failure in _palette_contrast_failures(design))
    assert not failures, failures

    # Streamlit zeichnet Captions mit 60 % Deckkraft; _WCAG_CSS muss sie auf
    # volle Deckkraft in --ink-3 setzen, und Auswahlfelder behalten im Fokus
    # einen Akzentrahmen.
    wcag_css = _app_constant('_WCAG_CSS')
    with open(APP_PATH, encoding='utf-8') as handle:
        assert '+ _WCAG_CSS' in handle.read()
    caption_rule = wcag_css[wcag_css.index('[data-testid="stCaptionContainer"]'):]
    caption_rule = caption_rule[:caption_rule.index('}')]
    assert 'opacity: 1' in caption_rule and 'var(--ink-3)' in caption_rule
    assert '[data-baseweb="select"] > div:focus-within' in wcag_css
    # Fokusringe deckend in der Akzentfarbe statt Streamlits 50 %-Ring, und
    # Uploader-Dateigroessen ohne Streamlits 60 %-Textfarbe.
    focus_rule = wcag_css[wcag_css.index('button:focus-visible'):]
    focus_rule = focus_rule[:focus_rule.index('}')]
    assert 'outline: 2px solid var(--accent)' in focus_rule
    assert '[data-testid="stNumberInputContainer"]:focus-within' in wcag_css
    assert '[data-testid="stFileUploaderFile"] small' in wcag_css


def _palette_contrast_failures(design):
    pal = _app_constant('DESIGN_PALETTES')[design]
    native = _app_constant('NATIVE_THEMES')[design]
    plain = [_rgba(pal[name]) for name in ('bg', 'bg-raised', 'card')]
    plain.append(_rgba(native['secondaryBackgroundColor']))
    tinted = [_over(_rgba(pal[tint]), base) for tint in
              ('card-soft', 'accent-dim', 'ok-dim', 'warn-dim', 'crit-dim')
              for base in plain[:3]]
    failures = []
    for text in ('ink', 'ink-2', 'ink-3', 'accent', 'ok', 'warn', 'crit'):
        for surface in plain + tinted:
            ratio = _contrast(pal[text], surface)
            if ratio < 4.5:
                failures.append((text, surface, round(ratio, 2)))
    for surface in plain + [_over(_rgba(pal['accent-dim']), plain[0])]:
        ratio = _contrast(pal['control-border'], surface)
        if ratio < 3:
            failures.append(('control-border', surface, round(ratio, 2)))
    for surface in (native['secondaryBackgroundColor'], pal['card']):
        ratio = _contrast(pal['placeholder'], surface)
        if ratio < 4.5:
            failures.append(('placeholder', surface, round(ratio, 2)))
    # Streamlit leitet Platzhalter in Auswahlfeldern aus textColor mit 60 %
    # Deckkraft ab; die Felder haben die Kartenfarbe (var(--card)).
    faded = _rgba(native['textColor'])[:3] + (0.6,)
    if _contrast(faded, pal['card']) < 4.5:
        failures.append(('textColor 60 %', pal['card'], round(_contrast(faded, pal['card']), 2)))
    if _contrast(pal['on-accent'], pal['accent']) < 4.5:
        failures.append(('on-accent', pal['accent'], round(_contrast(pal['on-accent'], pal['accent']), 2)))
    return failures
