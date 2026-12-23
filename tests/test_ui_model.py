"""Unit-Tests fuer ui_model.py — die pure View-Model-Schicht.

Deckt ab (PLAN.md Revision 6):
- Upload-Identitaet: Digests, dataset_id (dedupliziert), raw_upload_id,
  Duplikat-Verwerfung, Ueberlappungs-Erkennung
- Cache-Protokoll: input_key (jeder rechenwirksame Parameter), view_key
  (jede Domain-Eingabe), Commit-Guard, snapshot_is_current
- Toggle-Inventar: Verfuegbarkeit (inkl. Tageskurs-Netto-Null-Fall und
  Variante-B aus der Pre-Override-Zeile-7), effektive Toggles
- build_final_values: Zufluss, InvStG-Reintegration, Tageskurs,
  Variante-B-Invariante, WHT-Override
- apply_etf_overrides / recalc_wht_per_account (kontoweise Summierung)
- Immutabilitaets-Guard: kein Builder/Collector mutiert seine Eingaben
- collect_notices: Registry-Vollstaendigkeit (kein Warnpfad verschwindet)
- Navigation: visible_pages / normalize_nav
"""

import copy
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ui_model  # noqa: E402
import calculate_tax_report  # noqa: E402


# ── Fixtures ─────────────────────────────────────────────────────────────────

def make_report(**overrides):
    report = {
        'tax_year': 2025,
        'base_currency': 'EUR',
        'stocks_gain_eur': 1000.0,
        'stocks_loss_eur': -200.0,
        'dividends_eur': 100.0,
        'interest_eur': 10.0,
        'options_gain_eur': 500.0,
        'options_loss_eur': -100.0,
        'topf_1_aktien_netto': 800.0,
        'topf_2_sonstiges_netto': 510.0,
        'zeile_19_netto_eur': 1310.0,
        'zeile_20_stock_gains_eur': 1000.0,
        'zeile_22_other_losses_eur': 100.0,
        'zeile_23_stock_losses_eur': 200.0,
        'zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur': 0.0,
        'zeile_37_kapitalertragsteuer_eur': 0.0,
        'zeile_38_solidaritaetszuschlag_eur': 0.0,
        'zeile_41_withholding_tax_eur': 15.0,
        'withholding_tax_eur': 15.0,
        'fx_correction_total': 0.0,
        'fx_correction_by_topf': {},
        'fx_corr_gain_adj': {},
        'fx_corr_loss_adj': {},
        'fx_results': {},
        'kap_inv': {},
        'anlage_so': {},
        'audit': {'stillhalter_details': [], 'cross_year_premium_eur': 0.0},
    }
    report.update(overrides)
    return report


def all_toggles_off():
    return {key: False for key in ui_model.default_toggles()}


def test_fx_unresolved_is_explicit_in_finals_and_notice_inventory():
    issue = {
        'account_id': 'SYNTHETIC', 'base_currency': 'EUR',
        'functional_currency': 'USD', 'fx_currencies': ['EUR', 'GBP'],
        'tax_year': 2025, 'first_report_date': '2025-01-10',
        'row_count': 3, 'excluded_row_count': 4,
    }
    report = make_report(fx_unresolved=[issue], xml_has_fx_data=False)
    original = copy.deepcopy(report)
    for toggles in (all_toggles_off(), ui_model.default_toggles()):
        final = ui_model.build_final_values(report, toggles)
        assert final['fx_incomplete'] is True
        assert final['zeile_19'] == 1310
        assert not ui_model.build_final_values(make_report(), toggles)['fx_incomplete']
    notices = ui_model.collect_notices(report)
    notice, = [n for n in notices if n['id'] == 'fx_currency_unresolved']
    assert notice['severity'] == 'kritisch'
    assert notice['target'] == 'kap'
    assert 'Nicht ermittelt bedeutet nicht null' in notice['body']
    assert 'Konto SYNTHETIC' in notice['body']
    assert 'Statement of Funds' in notice['body']
    assert 'missing_fx_transactions' not in {n['id'] for n in notices}
    assert report == original


# ── Upload-Identitaet ────────────────────────────────────────────────────────

def test_dataset_id_order_independent_and_deduplicated():
    a = {'name': 'a.xml', 'digest': 'd1', 'kind': 'xml'}
    b = {'name': 'b.xml', 'digest': 'd2', 'kind': 'xml'}
    assert (ui_model.build_dataset_id([a, b])
            == ui_model.build_dataset_id([b, a]))
    assert (ui_model.build_dataset_id([a])
            != ui_model.build_dataset_id([a, b]))
    # Dateityp ist Teil der Identitaet
    a_csv = dict(a, kind='csv')
    assert (ui_model.build_dataset_id([a])
            != ui_model.build_dataset_id([a_csv]))


def test_validate_uploads_drops_identical_digests():
    result = ui_model.validate_uploads([
        {'name': 'q1.xml', 'digest': 'x', 'kind': 'xml'},
        {'name': 'q1_copy.xml', 'digest': 'x', 'kind': 'xml'},
        {'name': 'q2.xml', 'digest': 'y', 'kind': 'xml'},
    ])
    assert [f['name'] for f in result['files']] == ['q1.xml', 'q2.xml']
    assert result['dropped_duplicates'] == ['q1_copy.xml']
    # dataset_id aus der deduplizierten Liste == Identitaet ohne Duplikat
    dedup_id = ui_model.build_dataset_id(result['files'])
    clean_id = ui_model.build_dataset_id([
        {'name': 'q1.xml', 'digest': 'x', 'kind': 'xml'},
        {'name': 'q2.xml', 'digest': 'y', 'kind': 'xml'},
    ])
    assert dedup_id == clean_id
    # Multiplizitaet lebt nur in der raw_upload_id — identisch dedupliziert,
    # verschieden roh waere hier gleich, weil raw ueber sortierte Tokens geht;
    # entscheidend: raw_id unterscheidet sich von der dataset_id-Definition
    # nicht strukturell, sondern durch die Eingabemenge.
    raw_with_dup = ui_model.build_raw_upload_id([
        {'name': 'q1.xml', 'digest': 'x', 'kind': 'xml'},
        {'name': 'q1_copy.xml', 'digest': 'x', 'kind': 'xml'},
    ])
    raw_without = ui_model.build_raw_upload_id([
        {'name': 'q1.xml', 'digest': 'x', 'kind': 'xml'},
    ])
    assert raw_with_dup != raw_without


def test_upload_dataset_updates_xml_and_csv_independently():
    xml_data = b'<FlexQueryResponse />'
    xml_entry = {
        'name': 'steuerjahr.xml',
        'digest': ui_model.file_digest(xml_data),
        'kind': 'xml',
        'data': xml_data,
    }
    csv_data = b'Statement,Header\n'
    csv_entry = {
        'name': 'kontrollbericht.csv',
        'digest': ui_model.file_digest(csv_data),
        'kind': 'csv',
        'data': csv_data,
    }

    # XML zuerst, CSV spaeter: der CSV-Callback darf das XML nicht verlieren.
    xml_only = ui_model.update_upload_dataset({}, xml_entries=[xml_entry])
    with_csv = ui_model.update_upload_dataset(xml_only, csv_entry=csv_entry)
    assert with_csv['files'] == [xml_entry]
    assert with_csv['dataset_id'] == xml_only['dataset_id']
    assert with_csv['csv'] == csv_entry

    # CSV zuerst, XML spaeter: der XML-Callback muss die CSV erhalten.
    csv_only = ui_model.update_upload_dataset({}, csv_entry=csv_entry)
    complete = ui_model.update_upload_dataset(
        csv_only, xml_entries=[xml_entry])
    assert complete['files'] == [xml_entry]
    assert complete['csv'] == csv_entry

    # Nur eine ausdruecklich leere Auswahl entfernt den jeweiligen Datentyp.
    no_xml = ui_model.update_upload_dataset(complete, xml_entries=[])
    assert no_xml['files'] == []
    assert no_xml['csv'] == csv_entry
    no_csv = ui_model.update_upload_dataset(complete, csv_entry=None)
    assert no_csv['files'] == [xml_entry]
    assert no_csv['csv'] is None


def test_upload_dataset_deduplicates_xml_without_mutating_input():
    payload = b'<FlexQueryResponse />'
    entries = [
        {'name': 'a.xml', 'digest': ui_model.file_digest(payload),
         'kind': 'xml', 'data': payload},
        {'name': 'copy.xml', 'digest': ui_model.file_digest(payload),
         'kind': 'xml', 'data': payload},
    ]
    before = copy.deepcopy(entries)
    result = ui_model.update_upload_dataset({}, xml_entries=entries)
    assert [entry['name'] for entry in result['files']] == ['a.xml']
    assert result['dropped_duplicates'] == ['copy.xml']
    assert entries == before


def test_append_xml_uploads_preserves_existing_dataset_and_csv():
    current_data = b'<FlexQueryResponse id="current" />'
    history_data = b'<FlexQueryResponse id="history" />'
    current_entry = {
        'name': 'steuerjahr.xml',
        'digest': ui_model.file_digest(current_data),
        'kind': 'xml',
        'data': current_data,
    }
    history_entry = {
        'name': 'vorjahr.xml',
        'digest': ui_model.file_digest(history_data),
        'kind': 'xml',
        'data': history_data,
    }
    csv_entry = {
        'name': 'kontrollbericht.csv',
        'digest': ui_model.file_digest(b'csv'),
        'kind': 'csv',
        'data': b'csv',
    }
    existing = ui_model.update_upload_dataset(
        {}, xml_entries=[current_entry], csv_entry=csv_entry)
    before = copy.deepcopy(existing)

    appended = ui_model.append_xml_uploads(existing, [history_entry])
    assert [entry['name'] for entry in appended['files']] == [
        'steuerjahr.xml', 'vorjahr.xml']
    assert appended['csv'] == csv_entry
    assert appended['dataset_id'] != existing['dataset_id']
    assert existing == before, "Der vorhandene Upload-Snapshot wurde mutiert"

    # Ein noch gemounteter Sidebar-Eintrag darf weder dupliziert noch als
    # erneuter Duplikat-Prueffall gemeldet werden.
    repeated = ui_model.append_xml_uploads(appended, [history_entry])
    assert repeated['files'] == appended['files']
    assert repeated['dataset_id'] == appended['dataset_id']
    assert repeated['dropped_duplicates'] == []


def test_find_period_overlaps():
    def acct(*ranges):
        return {'U1': [
            {'from_date': f, 'to_date': t, 'name': f"x{i}.xml"}
            for i, (f, t) in enumerate(ranges)
        ]}

    # Disjunkte Quartale: ok
    assert ui_model.find_period_overlaps(acct(
        ('2025-01-01', '2025-03-31'), ('2025-04-01', '2025-06-30'),
    )) == []
    # Ueberlappung im selben Jahr: Fehler
    overlaps = ui_model.find_period_overlaps(acct(
        ('2025-01-01', '2025-06-30'), ('2025-04-01', '2025-12-31'),
    ))
    assert len(overlaps) == 1 and overlaps[0]['account_id'] == 'U1'
    assert ui_model.find_period_overlaps(acct(
        ('2024-12-01', '2025-02-01'), ('2025-01-01', '2025-05-01'),
    ))
    # Verschiedene Jahre (History-Modus): nie ein Fehler
    assert ui_model.find_period_overlaps(acct(
        ('2024-01-01', '2024-12-31'), ('2025-01-01', '2025-12-31'),
    )) == []
    # Bericht ab 31.12. des Vorjahres (dort nur Anfangssalden) neben dem
    # Vorjahresbericht: zählt ab 1. Januar, kein Fehler.
    assert ui_model.find_period_overlaps(acct(
        ('2024-01-01', '2024-12-31'), ('2024-12-31', '2025-12-31'),
    )) == []


# ── Cache-Protokoll ──────────────────────────────────────────────────────────

def test_input_key_changes_with_every_compute_parameter():
    base = ui_model.build_input_key('d1', 'c1', True, False, ['A'])
    assert base == ui_model.build_input_key('d1', 'c1', True, False, ['A'])
    assert base != ui_model.build_input_key('d2', 'c1', True, False, ['A'])
    assert base != ui_model.build_input_key('d1', 'c2', True, False, ['A'])
    assert base != ui_model.build_input_key('d1', 'c1', False, False, ['A'])
    assert base != ui_model.build_input_key('d1', 'c1', True, True, ['A'])
    assert base != ui_model.build_input_key('d1', 'c1', True, False, [])
    # Reihenfolge der SO-Overrides ist kanonisch
    assert (ui_model.build_input_key('d1', 'c1', True, False, ['B', 'A'])
            == ui_model.build_input_key('d1', 'c1', True, False, ['A', 'B']))
    # Manuelle Zuordnung "Kein Investmentfonds" ist ein Compute-Parameter;
    # sie darf nicht mit derselben ISIN als SO-Override verwechselt werden.
    assert base == ui_model.build_input_key('d1', 'c1', True, False, ['A'], [])
    assert base != ui_model.build_input_key('d1', 'c1', True, False, ['A'], ['N'])
    assert (ui_model.build_input_key('d1', 'c1', True, False, [], ['A'])
            != ui_model.build_input_key('d1', 'c1', True, False, ['A'], []))
    assert (ui_model.build_input_key('d1', 'c1', True, False, [], ['B', 'A'])
            == ui_model.build_input_key('d1', 'c1', True, False, [], ['A', 'B']))


def test_view_key_changes_with_every_domain_input():
    toggles = ui_model.default_toggles()
    base = ui_model.build_view_key('ik', toggles, {}, [])
    assert base == ui_model.build_view_key('ik', dict(toggles), {}, [])
    assert base != ui_model.build_view_key('ik2', toggles, {}, [])
    for view_toggle in ('zufluss', 'invstg', 'tageskurs', 'variante_b'):
        flipped = dict(toggles)
        flipped[view_toggle] = not flipped[view_toggle]
        assert base != ui_model.build_view_key('ik', flipped, {}, []), \
            f"View-Toggle {view_toggle} muss den view_key aendern"
    # Fondsbestaetigung aendert den Key (Export-Cache-Schutz)
    assert base != ui_model.build_view_key(
        'ik', toggles, {'XX0000000001': 0.30}, ['XX0000000001'])
    # Kanonische Reihenfolge der Overrides
    two = {'A': 0.30, 'B': 0.15}
    assert (ui_model.build_view_key('ik', toggles, two, ['A', 'B'])
            == ui_model.build_view_key('ik', toggles,
                                       dict(reversed(list(two.items()))),
                                       ['B', 'A']))


def test_commit_guard_and_snapshot_currency():
    ok = ui_model.should_commit_snapshot('k1', 3, 'k1', 3)
    assert ok is True
    assert ui_model.should_commit_snapshot('k1', 4, 'k1', 3) is False
    assert ui_model.should_commit_snapshot('k2', 3, 'k1', 3) is False
    assert ui_model.should_commit_snapshot(
        'k1', 3, 'k1', 3, schema_version=ui_model.SCHEMA_VERSION + 1) is False

    snap = {'status': 'ok', 'schema_version': ui_model.SCHEMA_VERSION,
            'input_key': 'k1'}
    assert ui_model.snapshot_is_current(snap, 'k1') is True
    assert ui_model.snapshot_is_current(snap, 'k2') is False
    assert ui_model.snapshot_is_current(dict(snap, status='error'), 'k1') is False
    assert ui_model.snapshot_is_current(
        dict(snap, schema_version=0), 'k1') is False
    assert ui_model.snapshot_is_current(None, 'k1') is False


# ── Toggle-Verfuegbarkeit ────────────────────────────────────────────────────

def test_tageskurs_availability_keeps_netto_null_case_inactive():
    # Netto null, aber gegenlaeufige Topf-Korrekturen: Sichtbarkeitsbedingung
    # bleibt |fx_correction_total| > 0.01 — sonst wuerden Z20/22/23 erstmals
    # veraendert (separater fachlicher Beschluss, siehe PLAN.md).
    report = make_report(
        fx_correction_total=0.005,
        fx_correction_by_topf={'Topf1': 100.0, 'Topf2': -100.0},
        fx_corr_gain_adj={'Topf1': 100.0},
        fx_corr_loss_adj={'Topf2': -100.0},
    )
    availability = ui_model.toggle_availability(report)
    assert availability['tageskurs'] is False
    toggles = ui_model.effective_toggles(ui_model.default_toggles(),
                                         availability)
    assert toggles['tageskurs'] is False
    final = ui_model.build_final_values(report, toggles)
    assert abs(final['zeile_20'] - 1000.0) < 1e-9
    assert abs(final['zeile_22'] - 100.0) < 1e-9
    assert abs(final['zeile_23'] - 200.0) < 1e-9


def test_variante_b_availability_from_pre_override_zeile_7():
    report = make_report(
        zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur=100.0,
        zeile_37_kapitalertragsteuer_eur=25.0,
        zeile_38_solidaritaetszuschlag_eur=1.375,
    )
    availability = ui_model.toggle_availability(report)
    assert availability['variante_b'] is True
    # Aktivierte Variante B nullt zeile_7 im final-Dict — die Verfuegbarkeit
    # muss trotzdem True bleiben (sie kommt aus dem Compute-Snapshot).
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), variante_b=True), availability)
    final = ui_model.build_final_values(report, toggles)
    assert final['zeile_7'] == 0
    assert ui_model.toggle_availability(report)['variante_b'] is True


# ── build_final_values ───────────────────────────────────────────────────────

def test_final_values_raw_when_all_toggles_off():
    report = make_report()
    final = ui_model.build_final_values(report, all_toggles_off())
    assert abs(final['zeile_19'] - 1310.0) < 1e-9
    assert abs(final['zeile_20'] - 1000.0) < 1e-9
    assert abs(final['topf_1'] - 800.0) < 1e-9
    assert abs(final['topf_2'] - 510.0) < 1e-9


def test_final_values_zufluss_subtracts_cross_year_premium():
    report = make_report(audit={
        'stillhalter_details': [{'is_cross_year': True, 'premium_eur': 40.0}],
        'cross_year_premium_eur': 40.0,
    })
    toggles = ui_model.effective_toggles(
        ui_model.default_toggles(), ui_model.toggle_availability(report))
    assert toggles['zufluss'] is True
    final = ui_model.build_final_values(report, toggles)
    assert abs(final['zeile_19'] - (1310.0 - 40.0)) < 1e-9
    assert abs(final['topf_2'] - (510.0 - 40.0)) < 1e-9
    assert abs(final['options_gain'] - (500.0 - 40.0)) < 1e-9


def _prior_close_report(**audit):
    """Core-Rohwerte: Die Prämie des glattgestellten Vorjahres-Shorts (25 EUR)
    ist schon von options_gain, Topf 2 und Zeile 19 abgezogen."""
    base = {
        'stillhalter_details': [],
        'cross_year_premium_eur': 0.0,
        'prior_zufluss_details': [
            {'symbol': 'XYZ 250117P00100000', 'sell_year': 2024,
             'quantity': 1, 'premium_eur': 25.0}],
        'prior_zufluss_correction_eur': 25.0,
    }
    base.update(audit)
    return make_report(audit=base)


def test_zufluss_toggle_available_with_prior_closings_only():
    # Ohne Vorjahres-Andienung muss der Schalter trotzdem erscheinen: Ein
    # nicht verfügbarer Toggle wirkt als aus und gäbe die Prämie zurück.
    report = _prior_close_report()
    availability = ui_model.toggle_availability(report)
    assert availability['zufluss'] is True
    toggles = ui_model.effective_toggles(
        ui_model.default_toggles(), availability)
    assert toggles['zufluss'] is True
    final = ui_model.build_final_values(report, toggles)
    assert abs(final['zeile_19'] - 1310.0) < 1e-9
    assert abs(final['topf_2'] - 510.0) < 1e-9
    assert abs(final['options_gain'] - 500.0) < 1e-9
    assert final['adj_prior_close'] == 0
    assert ui_model.toggle_availability(make_report())['zufluss'] is False


def test_final_values_zufluss_off_restores_prior_close_premium():
    report = _prior_close_report()
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), zufluss=False),
        ui_model.toggle_availability(report))
    final = ui_model.build_final_values(report, toggles)
    assert abs(final['zeile_19'] - (1310.0 + 25.0)) < 1e-9
    assert abs(final['topf_2'] - (510.0 + 25.0)) < 1e-9
    assert abs(final['options_gain'] - (500.0 + 25.0)) < 1e-9
    assert abs(final['zeile_22'] - 100.0) < 1e-9
    assert abs(final['zeile_19'] - (final['topf_1'] + final['topf_2'])) < 1e-9
    assert final['adj_prior_close'] == 25.0
    assert final['adj_cross'] == 0


def test_final_values_zufluss_switches_both_sources_together():
    report = _prior_close_report(
        stillhalter_details=[{'is_cross_year': True, 'premium_eur': 40.0}],
        cross_year_premium_eur=40.0,
    )
    availability = ui_model.toggle_availability(report)
    on = ui_model.build_final_values(report, ui_model.effective_toggles(
        ui_model.default_toggles(), availability))
    off = ui_model.build_final_values(report, ui_model.effective_toggles(
        dict(ui_model.default_toggles(), zufluss=False), availability))
    # An: Andienungsprämie heraus, Glattstellungsprämie bleibt abgezogen.
    assert abs(on['zeile_19'] - (1310.0 - 40.0)) < 1e-9
    # Aus: beide Vorjahres-Prämien bleiben im Steuerjahr.
    assert abs(off['zeile_19'] - (1310.0 + 25.0)) < 1e-9
    assert abs((off['zeile_19'] - on['zeile_19']) - (40.0 + 25.0)) < 1e-9
    for final in (on, off):
        assert abs(final['zeile_19']
                   - (final['topf_1'] + final['topf_2'])) < 1e-9


def test_zufluss_off_notice_only_when_switched_off():
    report = _prior_close_report()
    ids_on = {n['id'] for n in ui_model.collect_notices(
        report, {'zufluss_on': True})}
    assert 'zufluss_off' not in ids_on
    assert 'zufluss_off' not in {
        n['id'] for n in ui_model.collect_notices(
            make_report(), {'zufluss_on': False})}
    notices = {n['id']: n for n in ui_model.collect_notices(
        report, {'zufluss_on': False})}
    notice = notices['zufluss_off']
    assert notice['class'] == 'transparenz'
    assert '1 Position(en) aus Glattstellungen mit 25,00 EUR' in notice['body']
    assert 'BMF Rn. 25 und 33' in notice['body']
    assert '§ 153 Abs. 1 AO' in notice['body']
    assert '\u2014' not in notice['body']
    assert 'Put-Andienungen' not in notice['body']
    assert 'am Exportende noch offen' not in notice['body']


def test_zufluss_off_notice_names_put_basis_and_open_prior_shorts():
    # Strike-Basis aus Vorjahres-Put-Andienungen hängt nicht am Schalter;
    # ausgeschaltet nennt der Hinweis sie, ebenso noch offene Vorjahres-Shorts.
    report = _prior_close_report(
        cross_year_put_corrections=[
            {'symbol': 'XYZ', 'shares': 100, 'correction_eur': 30.0},
            {'symbol': 'XYZ', 'shares': 50, 'correction_eur': 15.0}],
        open_short_lots=[
            {'date': '2024-11-04', 'premium_eur': 10.0, 'quantity': 1},
            {'date': '2025-03-03', 'premium_eur': 80.0, 'quantity': 1}])
    body = {n['id']: n for n in ui_model.collect_notices(
        report, {'zufluss_on': False})}['zufluss_off']['body']
    assert ('Bei 2 geschlossenen Position(en) aus Andienungen früherer Jahre'
            in body)
    # Kein Betrag und kein Topf: correction_eur trifft auch Fonds und steht
    # vor Tageskurs-Korrektur.
    assert 'Topf 1' not in body and '45.00' not in body
    assert '1 Short-Position(en) aus Vorjahren sind am Exportende noch offen' in body


def test_zufluss_off_topf2_breakdown_cancels_core_loss_entry():
    # Der Core bucht den Abzug als Verlust der Kategorie Stillhalterprämien
    # (IBKR-Gewinn 525 enthält die Vorjahres-Prämie, -25 Korrektur, -100
    # echte Verluste). Ausgeschaltet hebt die Zufluss-Anpassung in derselben
    # Spalte genau diesen Eintrag auf; beide Spalten bleiben additiv.
    report = _prior_close_report()
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), zufluss=False),
        ui_model.toggle_availability(report))
    final = ui_model.build_final_values(report, toggles)
    breakdown = ui_model.calculate_tax_report.build_topf2_breakdown(
        {'Stillhalterprämien': {'gain': 525.0, 'loss': -125.0}},
        final['dividends'], final['interest'],
        zufluss_adjustment=final['adj_prior_close'] - final['adj_cross'],
    )
    row = next(r for r in breakdown['rows'] if r['label'] == 'Zufluss-Anpassung')
    assert row['gain'] == 0.0 and row['loss'] == 25.0
    assert abs(breakdown['net'] - final['topf_2']) < 1e-9
    assert abs(breakdown['total_gain'] - final['dividends'] - final['interest']
               - 525.0) < 1e-9
    assert abs(breakdown['total_loss'] - (-100.0)) < 1e-9


def test_zufluss_off_ignores_non_positive_core_correction():
    # Der Core zieht nur eine positive Summe ab; ausgeschaltet darf die
    # Ansicht dann auch nichts zurückgeben.
    report = _prior_close_report(prior_zufluss_correction_eur=-0.5)
    toggles = ui_model.effective_toggles(
        dict(ui_model.default_toggles(), zufluss=False),
        ui_model.toggle_availability(report))
    final = ui_model.build_final_values(report, toggles)
    assert final['adj_prior_close'] == 0
    assert final['zufluss_prior_premium_kept'] == 0
    assert abs(final['zeile_19'] - 1310.0) < 1e-9


def test_zufluss_preview_caution_needs_visible_toggle():
    # Ohne Vorjahres-Andienung oder -Glattstellung ist der Schalter nicht
    # verfügbar und wirkt als aus, ohne final zu ändern: kein Vorbehalt.
    context = {'preview': {'pending': [], 'groups': []}}
    report = make_report(audit={
        'stillhalter_details': [], 'prior_zufluss_details': [],
        'open_short_lots': [{'date': '2024-11-04', 'premium_eur': 0.0,
                             'quantity': 1}]})
    assert ui_model.toggle_availability(report)['zufluss'] is False
    vm = ui_model.build_view_model(report, [], {}, context)
    assert ui_model.ZUFLUSS_OFF_PREVIEW_CAUTION not in vm['preview']['cautions']


def test_zufluss_off_preview_cautions_prior_year_open_shorts():
    context = {'preview': {'pending': [], 'groups': []}}
    lots = [
        {'date': '2024-11-04', 'premium_eur': 0.0, 'quantity': 1},
        {'date': '2025-03-03', 'premium_eur': 80.0, 'quantity': 1},
    ]
    report = _prior_close_report(open_short_lots=lots)
    off = {'toggles': dict(ui_model.default_toggles(), zufluss=False)}
    vm = ui_model.build_view_model(report, [], off, context)
    assert ui_model.ZUFLUSS_OFF_PREVIEW_CAUTION in vm['preview']['cautions']
    vm_on = ui_model.build_view_model(report, [], {}, context)
    assert ui_model.ZUFLUSS_OFF_PREVIEW_CAUTION not in vm_on['preview']['cautions']
    # Nur Lots des Steuerjahres oder übertragene Shorts: kein Vorbehalt.
    own_year = _prior_close_report(open_short_lots=[
        lots[1], dict(lots[0], transferred=True)])
    vm_own = ui_model.build_view_model(own_year, [], off, context)
    assert ui_model.ZUFLUSS_OFF_PREVIEW_CAUTION not in vm_own['preview']['cautions']


def test_final_values_invstg_off_reintegrates_etf():
    report = make_report(kap_inv={
        'etf_by_isin': {'XX1': {'gain': 300.0}},
        'etf_gain_raw_eur': 300.0,
        'etf_loss_raw_eur': -50.0,
        'etf_dividends_raw_eur': 30.0,
        'etf_net_taxable_eur': 175.0,
        'etf_wht_eur': 4.5,
    })
    toggles = dict(all_toggles_off())
    final = ui_model.build_final_values(report, toggles)
    # Reintegration: Topf 1 + ETF-Netto, Z20/Z23 brutto, Dividenden in Topf 2
    assert abs(final['topf_1'] - (800.0 + 250.0)) < 1e-9
    assert abs(final['zeile_20'] - (1000.0 + 300.0)) < 1e-9
    assert abs(final['zeile_23'] - (200.0 + 50.0)) < 1e-9
    assert abs(final['dividends'] - (100.0 + 30.0)) < 1e-9
    assert abs(final['zeile_19'] - (1310.0 + 250.0 + 30.0)) < 1e-9
    assert final['etf_net_taxable'] == 0
    assert final['etf_wht'] == 0


def test_final_values_variante_b_keeps_invariant():
    report = make_report(
        zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur=100.0,
        zeile_37_kapitalertragsteuer_eur=25.0,
        zeile_38_solidaritaetszuschlag_eur=1.375,
    )
    toggles = dict(all_toggles_off(), variante_b=True)
    final = ui_model.build_final_values(report, toggles)
    assert final['zeile_7'] == 0
    assert final['zeile_37'] == 0
    assert final['zeile_38'] == 0
    assert abs(final['zeile_19'] - (1310.0 + 100.0)) < 1e-9
    assert abs(final['quellensteuer'] - (15.0 + 26.375)) < 1e-9
    # Hero-Invariante bleibt: zeile_19 = topf_1 + topf_2
    assert abs(final['zeile_19'] - (final['topf_1'] + final['topf_2'])) < 1e-6


def test_final_values_wht_override_adjusts_zeile_41():
    report = make_report(kap_inv={
        'etf_by_isin': {'XX1': {'gain': 0.0}},
        'etf_net_taxable_eur': 0.0,
        'etf_wht_eur': 10.0,
        'etf_wht_anrechenbar_eur': 7.0,
    })
    toggles = ui_model.effective_toggles(
        ui_model.default_toggles(), ui_model.toggle_availability(report))
    base = ui_model.build_final_values(report, toggles)
    overridden = ui_model.build_final_values(
        report, toggles, etf_wht_override=9.0)
    assert abs(overridden['etf_wht'] - 9.0) < 1e-9
    assert abs(
        (overridden['quellensteuer'] - base['quellensteuer']) - (9.0 - 7.0)
    ) < 1e-9


# ── ETF-Overrides und kontoweise WHT ─────────────────────────────────────────

def make_kap_inv_with_unknown():
    return {
        'etf_by_isin': {
            'XX0000000001': {
                'ticker': 'FAKE', 'gain': 100.0, 'loss': -50.0, 'div': 20.0,
                # Unbestätigt: Der Core setzt Satz 0.0 und zählt nichts mit.
                'gain_taxable': 0.0, 'loss_taxable': 0.0,
                'div_taxable': 0.0, 'tfs_rate': 0.0, 'wht': 3.0,
            },
        },
        'etf_unknown_isins': ['XX0000000001'],
        'etf_net_taxable_eur': 0.0,
        'etf_wht_eur': 3.0,
    }


def test_apply_etf_overrides_math_and_unconfirmed():
    kap_inv = make_kap_inv_with_unknown()
    fx_by_isin = {'XX0000000001': {'raw_delta': 10.0, 'taxable_delta': 0.0}}
    # Rohwerte 100 - 50 + 20 = 70, Tageskurs 10. Vorher zählt nichts mit,
    # nach der Bestätigung der steuerpflichtige Anteil, auch bei 0 %.
    for tfs, net, tageskurs in ((0.30, 56.0, 7.0), (0.0, 80.0, 10.0)):
        confirmed = ui_model.apply_etf_overrides(
            kap_inv, fx_by_isin, {'XX0000000001': tfs}, tageskurs_active=True)
        assert abs(confirmed['net_taxable_delta'] - net) < 1e-9, tfs
        assert abs(confirmed['tageskurs_taxable_delta'] - tageskurs) < 1e-9
    result = ui_model.apply_etf_overrides(
        kap_inv, fx_by_isin, {'XX0000000001': 0.30}, tageskurs_active=True)
    assert result['unconfirmed_unknown_isins'] == []
    entry = result['kap_inv']['etf_by_isin']['XX0000000001']
    assert entry['classification'] == 'aktienfonds'
    assert abs(entry['gain_taxable'] - 70.0) < 1e-9
    # Ohne Bestaetigung bleibt die ISIN offen
    result2 = ui_model.apply_etf_overrides(kap_inv, fx_by_isin, {}, True)
    assert result2['unconfirmed_unknown_isins'] == ['XX0000000001']


def test_confirmed_zero_rate_fund_in_final_and_form():
    # Gewinn 100, Verlust -50, Ausschüttung 20, Tageskurs 10. Bestätigt mit
    # 0 % zählt alles genau einmal und steht in den Zeilen sonstiger Fonds.
    isin = 'XX0000000001'
    report = make_report(
        kap_inv=make_kap_inv_with_unknown(),
        fx_correction_total=10.0,
        fx_correction_by_topf={'KAP-INV': 10.0},
        fx_correction_kap_inv_taxable=0.0,
        fx_correction_kap_inv_by_isin={
            isin: {'raw_delta': 10.0, 'taxable_delta': 0.0}},
    )
    results = {}
    for name, overrides in (('offen', {}), ('bestätigt', {isin: 0.0})):
        vm = ui_model.build_view_model(report, [], {
            'toggles': ui_model.default_toggles(),
            'etf_overrides': overrides, 'dba_beta_enabled': False,
        }, {})
        results[name] = (
            vm['final']['etf_net_taxable'],
            vm['final']['tageskurs_kapinv_corr'],
            {line['line']: line['amount_raw_eur'] for line in vm['kap_inv_form']['lines']},
        )
    assert results['offen'] == (0, 0, {}), results
    assert results['bestätigt'] == (80.0, 10.0, {8: 20.0, 26: 60.0}), results


def test_recalc_wht_per_account_sums_per_pool():
    pool_a = {'XA': {'wht': 10.0, 'tfs_rate': 0.30, 'wht_events': []}}
    pool_b = {'XB': {'wht': 4.0, 'tfs_rate': 0.0, 'wht_events': []}}
    merged = {}
    merged.update(copy.deepcopy(pool_a))
    merged.update(copy.deepcopy(pool_b))
    result = ui_model.recalc_wht_per_account([pool_a, pool_b], merged, False)
    individual = sum(
        calculate_tax_report.calculate_kap_inv_wht_for_mode(
            copy.deepcopy(p), dba_wht_beta_enabled=False,
        )['creditable_tax_eur']
        for p in (pool_a, pool_b)
    )
    assert abs(result['creditable_tax_eur'] - individual) < 1e-9
    # Overrides aus dem gemergten Pool werden auf die Konto-Kopien gespiegelt
    # (Vorzeichenkonvention: Legacy liefert signed-cash, wht +10/TFS 30% -> -7;
    # ohne TFS -> -10).
    merged_override = copy.deepcopy(merged)
    merged_override['XA']['tfs_rate'] = 0.0
    result_override = ui_model.recalc_wht_per_account(
        [pool_a, pool_b], merged_override, False)
    assert abs(result_override['creditable_tax_eur'] - (-14.0)) < 1e-9
    assert abs(result['creditable_tax_eur'] - (-11.0)) < 1e-9


# ── Immutabilitaets-Guard ────────────────────────────────────────────────────

def full_trigger_report():
    return make_report(
        has_trade_price=False,
        xml_has_fx_data=False,
        fx_source='none',
        partnership_tax_items={'XP': {'ticker': 'USO'}},
        classification_review_items=[{'isin': 'XR', 'ticker': 'GLD'}],
        anlage_so={'by_isin': {'XS': {'total': 1.0}}, 'unknown_gain': 5.0,
                   'unknown_loss': 0.0},
        anlage_so_overrides_applied=[],
        no_invstg_overrides_applied=['XN'],
        fx_option_a_meta={'open_rows_with_pnl': [{'date': '2025-01-02'}]},
        kap_inv=make_kap_inv_with_unknown(),
        fx_correction_kap_inv_by_isin={},
        fx_correction_details=[
            {'symbol': '912797RZ2', 'isin': 'US912797RZ29',
             'fx_open_date': '2024-11-14',
             'fx_open_substitute_date': '2025-01-02', 'topf': 'Topf2'},
            {'symbol': 'XYZ', 'isin': 'US0000000077', 'assetCategory': 'STK',
             'fx_open_date': '2024-11-14', 'fx_open_ecb_date': '2024-11-14',
             'topf': 'Topf1'}],
        audit={
            'stillhalter_details': [
                {'is_cross_year': True, 'premium_eur': 40.0}],
            'cross_year_premium_eur': 40.0,
            'prior_zufluss_details': [
                {'symbol': 'III', 'sell_year': 2024, 'quantity': 1,
                 'premium_eur': 25.0}],
            'prior_zufluss_correction_eur': 25.0,
            'stillhalter_unmatched': [
                {'symbol': 'AAA', 'expiry': '2025-01-17'},
                {'symbol': 'BBB', 'type': 'cross_year'},
            ],
            'zufluss_unmatched': [{'symbol': 'CCC'}],
            'prior_openings_from_lots': [
                {'open_date': '2023-05-02', 'premium_eur': 1234.5,
                 'fx_source': 'substitute', 'fx_day': '2025-01-02'}],
            'option_close_open_unresolved': [
                {'symbol': 'RUTW 260227P02470000', 'date': '2025-12-26'}],
            'unrouted_asset_categories': [
                {'category': 'IOPT', 'count': 1, 'pnl_eur': 5.0,
                 'symbols': ['X']}],
            'unhandled_activity_codes': [
                {'code': 'TTAX', 'count': 1, 'amount_eur': -3.0,
                 'descriptions': []}],
            'transaction_tax': {
                'applied_count': 2, 'applied_eur': 0.05,
                'deferred_count': 1, 'deferred_eur': 0.02,
                'already_in_trade_count': 1, 'net_aggregate_count': 1,
                'details': [],
            },
            'closed_lot_coverage': {'lot_rows': 0, 'closing_trades': 3,
                                    'closing_trades_without_lots': 3,
                                    'lots_without_closing_execution': 2},
            'corporate_actions_coverage': {
                'section_missing': 1, 'stock_assignments_without_section': 2},
            'fx_ledger': [
                {'account_id': 'U2', 'currency': 'USD', 'booked': True,
                 'net_eur': -500.0, 'gain_eur': 100.0, 'loss_eur': -600.0,
                 'openings': [{'date': '2025-01-01', 'quantity': 9000.0,
                               'rate': 0.9, 'value_eur': 8100.0}],
                 'gaps': [{'date': '2025-12-31', 'quantity': 400.0,
                           'rate': 0.9, 'value_eur': 360.0}],
                 'estimated_quantity': 9000.0,
                 'estimated_result_eur': -450.0, 'credit_interest': False}],
            'funds_gaps': [
                {'account_id': 'U2', 'from_date': '2025-01-01',
                 'to_date': '2025-12-31', 'currency': 'USD',
                 'cash_report': 'complete', 'dividends': 1200.5,
                 'interest': 30.0, 'withholding_tax': -150.0,
                 'transaction_tax': 0.0, 'cfd_charges': 0.0}],
            'fx_rate_parse_failures': {'funds': 1, 'trades': 0},
            'occ_rename_matches': [{'sell_symbol': 'MMM', 'sell_date': 'x',
                                    'close_symbol': 'MMM1', 'close_date': 'y',
                                    'quantity': 1}],
            'underlying_symbol_aliases': {'CON': ['CONd']},
            'stock_split_adjustments': [
                {'underlying': 'TLRY', 'symbol': 'TLRY', 'putCall': 'P',
                 'assignment_date': '2025-01-10', 'split_factor': 0.1,
                 'splits': 'TLRY 1:10 am 2025-12-01',
                 'assignment_shares': 500.0, 'lot_shares': 50.0,
                 'correction_raw': 60.0, 'currency': 'USD',
                 'source': 'same_year', 'status': 'umgerechnet'}],
            'stillhalter_corrections_dropped': [{'symbol': 'DDD'}],
            'stillhalter_open_short': [{'symbol': 'EEE'}],
            'prior_year_withholding': [{'isin': 'US0000000001', 'amount_eur': 5.0, 'fund': True}],
            'withholding_year_unresolved': [{'isin': 'US0000000002', 'symbol': 'FUNDB',
                                             'amount_eur': 2.0, 'fund': False}],
            'future_assignment_corrections': [
                {'assignment_symbol': 'FFF P100', 'future_symbol': 'FFF',
                 'mode': 'deferred_close', 'quantity': 1.0,
                 'amount_eur': 12.5, 'assignment_commission_raw': -2.47}],
            'account_ids': ['U2'],
            'option_transfers_in': [
                {'from_account': 'U1', 'transfer_date': '2025-12-04',
                 'open_date': '2025-10-12', 'side': 'short', 'quantity': 1},
                {'from_account': 'U1', 'transfer_date': '2025-12-04',
                 'open_date': '2025-12-04', 'side': 'long', 'quantity': 1,
                 'open_estimated': True, 'cost_known': True}],
            'transfer_zufluss_details': [
                {'symbol': 'GGG', 'from_account': 'U1', 'premium_eur': 10.0,
                 'transfer_date': '2025-12-04', 'lot_unmatched': True}],
            'option_transfer_assignments': [
                {'symbol': 'HHH', 'from_account': 'U1', 'quantity': 1}],
            'prior_assignments_suspected': [
                {'account_id': 'U1', 'symbol': 'XYZ', 'side': 'long'}],
            'transferred_assignment_sales': [
                {'symbol': 'JJJ', 'from_account': 'U1', 'quantity': 100,
                 'premium_raw': 200.0, 'currency': 'USD'}],
        },
    )


def full_trigger_context():
    return {
        'multi_stmt_files': [{'name': 'multi.xml', 'account_ids': ['U1', 'U2']}],
        'accounts_skipped': ['U9 (nur bis 2023)'],
        'dropped_duplicates': ['dup.xml'],
        'csv_disabled_multi_account': True,
        'plausibility_mismatch': True,
        'kap_inv_form': {
            'warnings': ['Testwarnung'],
            'negative_distribution_details': [
                {'isin': 'XX1', 'paid_distribution_eur': -5.0}],
            'lines': [{'kind': 'sale', 'line': 14}],
        },
        'wht_review_items': [{'status': 'dba_unverified',
                              'creditable_tax_eur': 1.0}],
        'dba_beta_enabled': True,
        'invstg_on': True,
        'zufluss_on': False,
    }


NOTICE_REGISTRY = {
    'stillhalter_unmatched', 'stillhalter_prior_lot_unmatched',
    'zufluss_unmatched', 'prior_openings_from_lots', 'zufluss_off',
    'option_close_open_unresolved',
    'unrouted_asset_categories',
    'unhandled_activity_codes', 'partnership_included_topf2',
    'no_invstg_manual_assignment',
    'transaction_tax_processed',
    'classification_review', 'etf_unknown_classification',
    'kap_inv_form_warning', 'kap_inv_paid_distributions',
    'kap_inv_sale_preliminary', 'dba_wht_review', 'fx_open_rows_with_pnl',
    'missing_trade_price', 'missing_fx_transactions', 'fx_from_csv',
    'fx_rate_parse_failures', 'so_unknown_holding_period',
    'multi_statement_file', 'accounts_skipped', 'duplicate_uploads_dropped',
    'csv_disabled_multi_account', 'plausibility_mismatch',
    'occ_rename_matches', 'underlying_symbol_aliases',
    'stock_split_adjustments',
    'stillhalter_corrections_dropped', 'stillhalter_open_short',
    'future_assignment_corrections', 'closed_lots_missing',
    'closing_execution_unlinked', 'corporate_actions_missing',
    'fx_ledger_computed', 'fx_ledger_opening_estimated', 'fx_ledger_gap',
    'fx_ledger_no_interest',
    'funds_section_missing', 'tageskurs_kaufkurs_ersatz',
    'tageskurs_kaufkurs_ezb', 'prior_assignment_suspected', 'prior_year_withholding', 'withholding_refund_surplus',
    'withholding_year_unresolved',
    'option_transfers', 'option_transfer_source_missing',
    'option_transfer_estimated', 'option_transfer_lot_unmatched',
    'option_transfer_assigned', 'transferred_assigned_stock',
}


def test_collect_notices_registry_is_complete():
    report = full_trigger_report()
    ctx = full_trigger_context()
    ids = {n['id'] for n in ui_model.collect_notices(report, ctx)}
    # fx_from_csv und missing_fx_transactions schliessen sich aus
    expected = NOTICE_REGISTRY - {'fx_from_csv'}
    missing = expected - ids
    unexpected = ids - expected
    assert not missing, f"Notices fehlen (still verschwundene Warnpfade): {missing}"
    assert not unexpected, f"Unbekannte Notice-IDs (Registry ergaenzen): {unexpected}"
    # CSV-Variante
    report_csv = dict(report, fx_source='csv')
    ids_csv = {n['id'] for n in ui_model.collect_notices(report_csv, ctx)}
    assert 'fx_from_csv' in ids_csv
    assert 'missing_fx_transactions' not in ids_csv
    # Jede Notice traegt Klasse/Schweregrad/Ziel
    for n in ui_model.collect_notices(report, ctx):
        assert n['class'] in ui_model.NOTICE_CLASSES
        assert n['severity'] in ('kritisch', 'normal')
        # Beträge in deutscher Schreibweise (ui_model.fmt_de)
        assert not re.search(r'\.\d{2} (EUR|USD)', n['body']), n['body']


def test_builders_do_not_mutate_inputs():
    # Genau hier entstand die fruehere In-place-Mutation (Einzelkonto-Report
    # aus merge_report_data). Single- UND Multi-Account-Formen pruefen.
    report = full_trigger_report()
    ctx = full_trigger_context()
    pools = [
        {'XA': {'wht': 10.0, 'tfs_rate': 0.30, 'wht_events': []}},
        {'XB': {'wht': 4.0, 'tfs_rate': 0.0, 'wht_events': []}},
    ]
    domain = {
        'toggles': ui_model.default_toggles(),
        'etf_overrides': {'XX0000000001': 0.30},
        'dba_beta_enabled': False,
    }
    report_before = copy.deepcopy(report)
    ctx_before = copy.deepcopy(ctx)
    pools_before = copy.deepcopy(pools)
    domain_before = copy.deepcopy(domain)

    availability = ui_model.toggle_availability(report)
    toggles = ui_model.effective_toggles(domain['toggles'], availability)
    ui_model.build_final_values(report, toggles)
    ui_model.apply_etf_overrides(
        report['kap_inv'], report.get('fx_correction_kap_inv_by_isin', {}),
        domain['etf_overrides'], True)
    ui_model.recalc_wht_per_account(pools, pools[0], False)
    ui_model.collect_notices(report, ctx)
    ui_model.build_view_model(report, pools, domain, ctx)

    assert report == report_before, "Compute-Snapshot wurde mutiert"
    assert ctx == ctx_before, "Kontext wurde mutiert"
    assert pools == pools_before, "Per-Account-Pools wurden mutiert"
    assert domain == domain_before, "Domain-State wurde mutiert"


# ── View-Model und Navigation ────────────────────────────────────────────────

def test_view_model_pages_and_notice_counts():
    report = full_trigger_report()
    vm = ui_model.build_view_model(report, [], {
        'toggles': ui_model.default_toggles(),
        'etf_overrides': {},
        'dba_beta_enabled': False,
    }, full_trigger_context())
    assert 'kap_inv' in vm['visible_pages']       # ETF-Daten vorhanden
    assert 'anlage_so' in vm['visible_pages']     # SO-Daten vorhanden
    assert vm['notice_counts']['prueffaelle'] > 0
    assert vm['notice_counts']['kritisch'] > 0
    assert vm['view_key']

    plain = make_report()
    vm2 = ui_model.build_view_model(plain, [], {
        'toggles': ui_model.default_toggles(),
        'etf_overrides': {},
        'dba_beta_enabled': False,
    }, {})
    assert 'kap_inv' not in vm2['visible_pages']
    assert 'anlage_so' not in vm2['visible_pages']
    assert 'prueffaelle' in vm2['visible_pages']  # bleibt immer sichtbar


def test_per_account_finals_include_active_display_corrections():
    corrected = make_report(
        fx_correction_total=15.0,
        fx_correction_by_topf={'Topf1': 10.0, 'Topf2': 5.0},
        fx_corr_gain_adj={'Topf1': 10.0},
        audit={
            'stillhalter_details': [
                {'is_cross_year': True, 'premium_eur': 40.0}],
            'cross_year_premium_eur': 40.0,
        },
    )
    plain = make_report()
    domain = {
        'toggles': ui_model.default_toggles(),
        'etf_overrides': {},
        'dba_beta_enabled': False,
    }
    finals = ui_model.build_per_account_finals(
        [corrected, plain], [{}, {}], domain)

    assert len(finals) == 2
    assert abs(finals[0]['topf_1'] - 810.0) < 1e-9
    assert abs(finals[0]['topf_2'] - 475.0) < 1e-9
    assert abs(finals[0]['zeile_19'] - 1285.0) < 1e-9
    assert abs(finals[1]['zeile_19'] - 1310.0) < 1e-9
    assert corrected['zeile_19_netto_eur'] == 1310.0


def test_per_account_finals_reject_misaligned_wht_pools():
    try:
        ui_model.build_per_account_finals(
            [make_report(), make_report()], [{}],
            {'toggles': ui_model.default_toggles()},
        )
    except ValueError as exc:
        assert 'nicht ausgerichtet' in str(exc)
    else:
        raise AssertionError("Fehlender Pool muss sichtbar fehlschlagen")


def test_normalize_nav_falls_back_to_overview():
    visible = ['overview', 'kap', 'prueffaelle', 'rechenwege', 'export']
    assert ui_model.normalize_nav('kap', visible) == 'kap'
    assert ui_model.normalize_nav('kap_inv', visible) == 'overview'
    assert ui_model.normalize_nav('unbekannt', visible) == 'overview'
    assert ui_model.normalize_nav(None, visible) == 'overview'


def test_toggle_inventory_has_all_six_options():
    keys = {t['key'] for t in ui_model.TOGGLE_INVENTORY}
    assert keys == {'zufluss', 'invstg', 'tageskurs', 'fx_margin',
                    'dba_beta', 'variante_b'}
    scopes = {t['key']: t['scope'] for t in ui_model.TOGGLE_INVENTORY}
    assert scopes['fx_margin'] == 'compute'
    assert scopes['dba_beta'] == 'compute'
    assert scopes['variante_b'] == 'view'


def test_closed_lots_missing_notice_survives_multi_account_merge():
    """Nach dem Merge sind lot_rows/closing_trades Summen: ein Konto mit
    Lots darf die fehlende Lot-Sektion eines anderen nicht verdecken. Die
    kontoweise Kennzahl closing_trades_without_lots entscheidet."""
    merged = make_report(audit={'closed_lot_coverage': {
        'lot_rows': 500, 'closing_trades': 60,
        'closing_trades_without_lots': 12}})
    notices = {n['id']: n for n in ui_model.collect_notices(merged)}
    assert 'closed_lots_missing' in notices
    assert notices['closed_lots_missing']['count'] == 12
    assert 'Closed Lots' in notices['closed_lots_missing']['body']
    clean = make_report(audit={'closed_lot_coverage': {
        'lot_rows': 500, 'closing_trades': 60,
        'closing_trades_without_lots': 0}})
    assert 'closed_lots_missing' not in {
        n['id'] for n in ui_model.collect_notices(clean)}
    # Aeltere Snapshots ohne die Kennzahl: Fallback auf lot_rows == 0.
    legacy = make_report(audit={'closed_lot_coverage': {
        'lot_rows': 0, 'closing_trades': 4}})
    assert 'closed_lots_missing' in {
        n['id'] for n in ui_model.collect_notices(legacy)}


def test_corporate_actions_missing_notice_counts_per_account():
    """Issue #98: Hinweis nur, wenn ein Konto ohne CorporateActions-Sektion
    Aktien-Andienungen hat; nach dem Merge zählt die kontoweise Kennzahl."""
    merged = make_report(audit={'corporate_actions_coverage': {
        'section_missing': 1, 'stock_assignments_without_section': 4}})
    notices = {n['id']: n for n in ui_model.collect_notices(merged)}
    notice = notices['corporate_actions_missing']
    assert notice['count'] == 4 and notice['class'] == 'prueffall'
    assert 'Corporate Actions' in notice['body']
    without_assignments = make_report(audit={'corporate_actions_coverage': {
        'section_missing': 1, 'stock_assignments_without_section': 0}})
    assert 'corporate_actions_missing' not in {
        n['id'] for n in ui_model.collect_notices(without_assignments)}
    assert 'corporate_actions_missing' not in {
        n['id'] for n in ui_model.collect_notices(make_report())}


def test_closing_execution_unlinked_notice_follows_lot_count():
    """Codex-Runde 6: Lots ohne schließende Ausführung, deren Zuordnung die
    Aufteilung der Tageskurs-Korrektur ändert, sind ein Prüffall; die
    kontoweise Zahl überlebt den Multi-Account-Merge als Summe."""
    report = make_report(audit={'closed_lot_coverage': {
        'lot_rows': 10, 'closing_trades': 4, 'closing_trades_without_lots': 0,
        'lots_without_closing_execution': 3}})
    notice = {n['id']: n for n in
              ui_model.collect_notices(report)}['closing_execution_unlinked']
    assert notice['count'] == 3 and notice['class'] == 'prueffall'
    assert 'Transaction ID' in notice['body']
    assert 'closed_lots_missing' not in {
        n['id'] for n in ui_model.collect_notices(report)}
    clean = make_report(audit={'closed_lot_coverage': {
        'lot_rows': 10, 'closing_trades': 4, 'closing_trades_without_lots': 0,
        'lots_without_closing_execution': 0}})
    assert 'closing_execution_unlinked' not in {
        n['id'] for n in ui_model.collect_notices(clean)}


def test_closed_lots_missing_is_critical_with_put_assignments():
    """Ohne Lots bleibt die Put-Praemie im Veraeusserungsergebnis und zaehlt
    zusaetzlich als Stillhalterpraemie (echter Export ohne Lots: KAP-INV
    etwa dreimal so hoch). Mit Put-Andienungen ist der Hinweis
    deshalb kritisch und nennt den betroffenen Praemienbetrag."""
    coverage = {'lot_rows': 0, 'closing_trades': 5,
                'closing_trades_without_lots': 5}
    with_puts = make_report(audit={
        'closed_lot_coverage': coverage,
        'stillhalter_details': [{'putCall': 'P'}, {'putCall': 'C'}],
        'put_nosell_premium_eur': 1234.5,
    })
    notice = {n['id']: n for n in
              ui_model.collect_notices(with_puts)}['closed_lots_missing']
    assert notice['severity'] == 'kritisch'
    assert '1 Put-Andienung' in notice['body']
    assert '1.234,50 EUR' in notice['body']
    calls_only = make_report(audit={
        'closed_lot_coverage': coverage,
        'stillhalter_details': [{'putCall': 'C'}],
    })
    notice = {n['id']: n for n in
              ui_model.collect_notices(calls_only)}['closed_lots_missing']
    assert notice['severity'] == 'normal'
    assert 'Put-Andienung' not in notice['body']



def test_withholding_refund_surplus_is_flagged():
    """Erstattungsueberhang im Jahr mindert still andere Anrechnungen;
    negatives Zeile 41 ist nicht eintragbar und daher kritisch."""
    def notice(report):
        return {n['id']: n for n in
                ui_model.collect_notices(report)}.get('withholding_refund_surplus')
    assert notice(make_report()) is None
    fund_surplus = make_report(kap_inv={'etf_by_isin': {
        'US0000000011': {'ticker': 'FUNDA', 'wht': 2.0}}})
    assert notice(fund_surplus)['severity'] == 'normal'
    assert 'FUNDA' in notice(fund_surplus)['body']
    negative = make_report(withholding_tax_eur=-5.0,
                           zeile_41_withholding_tax_eur=-5.0)
    assert notice(negative)['severity'] == 'kritisch'
    assert 'nicht eintragbar' in notice(negative)['body']


def test_withholding_year_unresolved_is_flagged():
    """Netto-Erstattung ohne Ausschuettung und ohne Vorjahresdatum: bleibt
    im Jahr, die Notice nennt Wertpapier und Betrag und erklaert beide
    moeglichen Jahre."""
    def notice(report):
        return {n['id']: n for n in
                ui_model.collect_notices(report)}.get('withholding_year_unresolved')
    assert notice(make_report()) is None
    items = [{'symbol': 'FUNDB', 'amount_eur': 4.0, 'fund': True,
              'coverage_from': '2025-04-01'},
             {'symbol': 'FUNDB', 'amount_eur': -3.0, 'fund': True,
              'coverage_from': '2025-04-01'}]
    found = notice(make_report(audit={'withholding_year_unresolved': items}))
    assert found['class'] == 'prueffall' and found['severity'] == 'normal'
    assert found['count'] == 2
    assert 'FUNDB: +1,00 EUR' in found['body']
    assert 'Zeile 41 dieses Jahres verrechnet' in found['body']
    assert 'erst ab 01.04.2025 lückenlos ab' in found['body']
    assert 'nicht bekannt' not in found['body']
    unknown = [dict(i, coverage_from='') for i in items]
    found = notice(make_report(audit={'withholding_year_unresolved': unknown}))
    assert 'Für diese Daten ist der Exportzeitraum nicht bekannt' in found['body']
    assert 'XML neu einlesen' in found['body']
    mixed = [items[0], dict(items[1], symbol='FUNDE', coverage_from='')]
    found = notice(make_report(audit={'withholding_year_unresolved': mixed}))
    assert 'erst ab 01.04.2025' in found['body']
    assert 'Für ein Konto ist der Exportzeitraum nicht bekannt' in found['body']


def test_prior_year_withholding_without_dated_year_reads_before_tax_year():
    """Ohne Vorjahresdatum ist nur belegt, dass die Ausschuettung vor dem
    Steuerjahr lag; die Notice nennt nie das Steuerjahr selbst."""
    report = make_report(audit={'prior_year_withholding': [
        {'symbol': 'FUNDC', 'amount_eur': 1.26, 'fund': True,
         'distribution_year': None},
        {'symbol': 'FUNDD', 'amount_eur': 3.0, 'fund': True,
         'distribution_year': 2024}]})
    body = {n['id']: n for n in ui_model.collect_notices(report)}[
        'prior_year_withholding']['body']
    assert 'FUNDC vor 2025: +1,26 EUR' in body
    assert 'FUNDD 2024: +3,00 EUR' in body


def test_partnership_notice_is_non_blocking_and_summary_respects_tageskurs():
    report = make_report(partnership_tax_items={
        'US9123184098': {
            'ticker': 'UNG',
            'observed_trade_pnl_eur': 60.0,
            'observed_trade_gain_eur': 80.0,
            'observed_trade_loss_eur': -20.0,
            'observed_tageskurs_delta_eur': 12.5,
            'observed_tageskurs_gain_adj_eur': 17.5,
            'observed_tageskurs_loss_adj_eur': -5.0,
            'observed_distributions_eur': 5.0,
            'observed_other_cash_eur': 2.5,
            'observed_withholding_tax_eur': -3.7,
        },
    })
    notices = {n['id']: n for n in ui_model.collect_notices(report)}
    found = notices['partnership_included_topf2']
    assert found['class'] == 'prueffall'
    assert found['severity'] == 'normal'
    assert 'UNG' in found['body']
    assert 'Topf 2' in found['body']
    assert 'K-1/K-3' in found['body']
    assert 'Zeile 41' in found['body']
    item = report['partnership_tax_items']['US9123184098']
    assert abs(ui_model.partnership_included_total(item, False) - 67.5) < 1e-9
    assert abs(ui_model.partnership_included_total(item, True) - 80.0) < 1e-9
    assert abs(ui_model.partnership_included_loss(item, False) - 20.0) < 1e-9
    assert abs(ui_model.partnership_included_loss(item, True) - 25.0) < 1e-9
    summary_on = ui_model.build_partnership_summary(report, True)['US9123184098']
    assert abs(summary_on['included_total'] - 80.0) < 1e-9
    assert abs(summary_on['zeile_22_loss'] - 25.0) < 1e-9
    assert abs(summary_on['wht_reported'] - 3.7) < 1e-9


def test_unresolved_wht_notice_distinguishes_uncredited_partnership_rows():
    lp_only = make_report(audit={'withholding_year_unresolved': [{
        'symbol': 'UNG', 'amount_eur': 4.0, 'fund': False,
        'uncredited_partnership': True, 'coverage_from': '2025-04-01',
    }]})
    lp_body = {n['id']: n for n in ui_model.collect_notices(lp_only)}[
        'withholding_year_unresolved']['body']
    assert 'nicht automatisch auf Zeile 41 angerechnet' in lp_body
    assert 'Die Buchungen sind in Zeile 41 dieses Jahres verrechnet' not in lp_body

    mixed = make_report(audit={'withholding_year_unresolved': [
        {'symbol': 'FUNDB', 'amount_eur': 5.0, 'fund': True,
         'uncredited_partnership': False, 'coverage_from': '2025-04-01'},
        {'symbol': 'UNG', 'amount_eur': 4.0, 'fund': False,
         'uncredited_partnership': True, 'coverage_from': '2025-04-01'},
    ]})
    mixed_body = {n['id']: n for n in ui_model.collect_notices(mixed)}[
        'withholding_year_unresolved']['body']
    assert '1 Buchung(en) (netto +5,00 EUR) sind in Zeile 41' in mixed_body
    assert '1 Buchung(en) auf US-Personengesellschaften (netto +4,00 EUR) wurden' in mixed_body


def test_preview_uses_adjusted_pools_once_and_preserves_export():
    context = {'preview': {'pending': [], 'groups': []}}
    report = make_report()
    before = copy.deepcopy(report)
    vm = ui_model.build_view_model(report, [], {}, context)
    final = vm['final']
    estimate = vm['preview']['booked']
    assert 'preview' in vm['visible_pages']
    assert abs(estimate['taxable'] - (final['topf_1'] + final['topf_2']
               + final['etf_net_taxable'] + final['zeile_7'])) < 1e-8
    settings = {'preview': {'stock_loss': 100000, 'other_loss': 100, 'allowance': 50}}
    adjusted = ui_model.build_view_model(report, [], settings, context)
    assert adjusted['final'] == final
    assert adjusted['view_key'] == vm['view_key']
    assert adjusted['preview']['baseline']['taxable'] == (
        final['topf_2'] + final['zeile_7'] + final['etf_net_taxable'] - 150)
    assert report == before


def test_estimate_loss_restriction_withholding_and_incomplete_fx():
    import tax_preview
    final = ui_model.build_final_values({
        'topf_1_aktien_netto': -2000, 'topf_2_sonstiges_netto': 900,
        'zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur': 100,
        'zeile_37_kapitalertragsteuer_eur': 25,
        'zeile_38_solidaritaetszuschlag_eur': 1.38,
        'zeile_41_withholding_tax_eur': 50,
    }, {})
    assert tax_preview.estimate(final, {})['balance'] == 184.62
    assert tax_preview.estimate(final, {}, -950)['balance'] == -26.38
    final.update(topf_1=1500, topf_2=-600, quellensteuer=0)
    assert tax_preview.estimate(final, {})['taxable'] == 1000
    # An FX gap is a caution next to the estimate, not a reason to hide it.
    final.update(fx_incomplete=True)
    assert tax_preview.estimate(final, {})['taxable'] == 1000


def test_preview_withholding_invariant_to_variante_b_and_split_by_funds():
    import tax_preview
    report = make_report(
        zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur=100.0,
        zeile_37_kapitalertragsteuer_eur=25.0,
        zeile_38_solidaritaetszuschlag_eur=1.375,
        zeile_41_withholding_tax_eur=5.0,  # e.g. after a refund booked separately
    )
    report['audit'] = {'preview_distributions': [dict(
        isin='US0378331005', gross=100.0, withheld=15.0, refunded=0.0,
        unidentified_payments=1)]}
    off = all_toggles_off()
    plain = tax_preview.withholding_for_estimate(
        ui_model.build_final_values(report, off), report, {})
    moved = tax_preview.withholding_for_estimate(
        ui_model.build_final_values(report, dict(off, variante_b=True)), report, {})
    # Variante B moves German KESt into Zeile 41 on the form. It stays a
    # prepayment in the estimate and never becomes a foreign tax credit.
    assert plain['quellensteuer'] == moved['quellensteuer'] == 5.0
    assert tax_preview.estimate(plain, {}) == tax_preview.estimate(moved, {})

    # Fund and other credits are capped separately against the form values.
    report['audit']['preview_distributions'] = [
        dict(isin='US78462F1030', gross=100.0, withheld=15.0, refunded=0.0,
             unidentified_payments=1),
        dict(isin='US0378331005', gross=100.0, withheld=0.0, refunded=0.0,
             unidentified_payments=1),
    ]
    final = dict(ui_model.build_final_values(report, off), quellensteuer=15.0,
                 etf_wht=5.0)
    funds = {'US78462F1030': {'tfs_rate': 0.3}}
    assert tax_preview.withholding_for_estimate(final, report, funds)['quellensteuer'] == 5.0

    # A refund surplus reduces only its own part: Zeile 41 = 35 (fund) - 10.
    report['audit']['preview_distributions'] = [
        dict(isin='US78462F1030', gross=1000.0, withheld=35.0, refunded=0.0,
             unidentified_payments=1),
        dict(isin='US0378331005', gross=0.0, withheld=0.0, refunded=10.0,
             unidentified_payments=1),
    ]
    final = dict(final, quellensteuer=25.0, etf_wht=35.0)
    assert tax_preview.withholding_for_estimate(final, report, funds)['quellensteuer'] == 25.0

    # An unconfirmed fund gets no credit on the form, nor in the estimate.
    report['audit']['preview_distributions'] = [
        dict(isin='US78462F1030', gross=1000.0, withheld=300.0, refunded=0.0,
             unidentified_payments=1),
        dict(isin='XX0000000001', gross=400.0, withheld=60.0, refunded=0.0,
             unidentified_payments=1),
    ]
    final = dict(final, quellensteuer=210.0, etf_wht=210.0)
    alone = tax_preview.withholding_for_estimate(
        final, dict(report, audit={'preview_distributions':
                                   report['audit']['preview_distributions'][:1]}), funds)
    unconfirmed = dict(funds, XX0000000001={'tfs_rate': 0, 'classification': None})
    both = tax_preview.withholding_for_estimate(final, report, unconfirmed)
    assert both['quellensteuer'] == alone['quellensteuer'] < 210.0
    assert both['unverified_credit'] == alone['unverified_credit']


def test_manual_no_invstg_notice_names_symbol_and_target():
    report = make_report(
        no_invstg_overrides_applied=['XN0000000001'],
        trade_details=[{'isin': 'XN0000000001', 'symbol': 'BRNX',
                        'assetCategory': 'STK', 'topf': 'Topf2'}],
    )
    notices = {n['id']: n for n in ui_model.collect_notices(report)}
    notice = notices['no_invstg_manual_assignment']
    assert notice['class'] == 'prueffall'
    assert notice['target'] == 'prueffaelle'
    assert notice['count'] == 1
    assert 'BRNX (XN0000000001)' in notice['body']
    assert 'Topf 2' in notice['body']
    assert 'Zeile 22' in notice['body']
    assert '\u2014' not in notice['body']
    assert 'no_invstg_manual_assignment' not in {
        n['id'] for n in ui_model.collect_notices(make_report())}


def test_unknown_fund_notice_points_to_manual_no_invstg_assignment():
    report = make_report(kap_inv=make_kap_inv_with_unknown())
    notices = {n['id']: n for n in ui_model.collect_notices(report)}
    body = notices['etf_unknown_classification']['body']
    assert 'Kein Investmentfonds' in body
    assert 'Prüffälle' in body


if __name__ == '__main__':
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith('test_') and callable(fn):
            try:
                fn()
                print(f"  {name}: OK")
            except AssertionError as exc:
                failures += 1
                print(f"  {name}: FAIL - {exc}")
    if failures:
        raise SystemExit(1)
    print("OK: ui_model Schicht (Keys, Guard, Builder, Notices, Nav)")
