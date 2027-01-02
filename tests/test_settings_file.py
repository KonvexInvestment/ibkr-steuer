"""Einstellungen als Datei herunterladen und wieder laden. Alle Wertpapiere und
Beträge sind erfunden."""
import os
import sys
from unittest.mock import patch

import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import settings_file  # noqa: E402
import ui_model  # noqa: E402
from etf_classification import (  # noqa: E402
    ETF_CLASSIFICATION, PRODUCT_CLASSIFICATION_EVIDENCE,
)
from test_app_ui import all_markdown, make_dataset, make_xml, run_app  # noqa: E402

UNKNOWN = 'XS0000000009'  # nicht im Katalog, Prüfziffer gültig
OTHER = 'XS0000000017'
CATALOGUED = next(isin for isin, entry in ETF_CLASSIFICATION.items()
                  if entry[2] == 'aktienfonds')


def parse(text):
    return settings_file.parse(text.encode('utf-8'))


def error(data):
    try:
        settings_file.parse(data if isinstance(data, bytes) else data.encode())
    except settings_file.SettingsError as exc:
        return str(exc)
    raise AssertionError('SettingsError erwartet')


def active_lines(text):
    return [line for line in text.splitlines()
            if line and line[0] not in '#[']


# ── Datei ────────────────────────────────────────────────────────────────────

def test_defaults_are_written_as_comments_only():
    text = settings_file.text(ui_model.default_toggles(), {})
    assert active_lines(text) == []
    for toggle in ui_model.TOGGLE_INVENTORY:
        value = 'ja' if toggle['default'] else 'nein'
        assert f"# {toggle['setting']} = {value}" in text


def test_an_old_file_follows_a_changed_default():
    """Ändert sich ein Standard, gilt für unveränderte Schalter der neue; was
    jemand bewusst umgestellt hat, bleibt."""
    text = settings_file.text(
        {**ui_model.default_toggles(), 'tageskurs': False}, {})
    before = ui_model.TOGGLE_INVENTORY
    ui_model.TOGGLE_INVENTORY = tuple(
        {**t, 'default': not t['default']} if t['key'] in ('zufluss', 'dba_beta')
        else t for t in before)
    try:
        toggles = parse(text)['toggles']
        assert toggles['zufluss'] is False and toggles['dba_beta'] is True
        assert toggles['tageskurs'] is False
    finally:
        ui_model.TOGGLE_INVENTORY = before


def test_every_setting_survives_download_and_loading():
    toggles = {t['key']: not t['default'] for t in ui_model.TOGGLE_INVENTORY}
    isins = [UNKNOWN, OTHER, 'XS0000000025', 'XS0000000033', 'XS0000000041',
             'XS0000000058', 'XS0000000066']
    products = dict(zip(isins, settings_file.PRODUCT_KINDS))
    assert len(products) == len(settings_file.PRODUCT_KINDS)
    text = settings_file.text(toggles, products)
    assert len(active_lines(text)) == len(toggles) + len(products)
    assert parse(text) == {'toggles': toggles, 'products': products}


def test_file_from_a_windows_editor_can_be_read():
    data = ('\ufeff[Wertpapiere]\r\n' + f'{UNKNOWN.lower()} = AKTIENFONDS\r\n').encode()
    assert settings_file.parse(data) == {
        'toggles': ui_model.default_toggles(), 'products': {UNKNOWN: 'Aktienfonds'}}


def test_mistakes_are_named_with_their_line():
    for content, line, part in (
            ('[Einstellungen]\nfx_saldo = nein\n', 2, 'fx_saldo'),
            ('[Einstellungen]\ntageskurs_methode = vielleicht\n', 2, 'vielleicht'),
            ('\n[Einstelungen]\n', 2, '[Einstelungen]'),
            ('[Einstellungen] tageskurs_methode = nein\n', 1, 'kein Abschnitt'),
            ('[DEFAULT]\ntageskurs_methode = nein\n', 1, '[DEFAULT]'),
            ('tageskurs_methode = nein\n', 1, '[Einstellungen]'),
            ('[Einstellungen]\ntageskurs_methode = ja\nTageskurs_Methode = nein\n',
             3, 'doppelt'),
            (f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n{UNKNOWN.lower()} = Mischfonds',
             3, 'doppelt'),
            ('[Wertpapiere]\nXS0000000008 = Aktienfonds\n', 2, 'XS0000000008'),
            ('[Wertpapiere]\nXS000000000² = Aktienfonds\n', 2, 'keine gültige ISIN'),
            ('[Wertpapiere]\nXS000000000９ = Aktienfonds\n', 2, 'keine gültige ISIN'),
            ('[Wertpapiere]\n000000000000 = Aktienfonds\n', 2, 'keine gültige ISIN'),
            (f'[Wertpapiere]\n{UNKNOWN} = Aktie\n', 2, 'Aktie'),
            (f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n  Mischfonds\n', 3,
             'Mischfonds')):
        message = error(content)
        assert message.startswith(f'Zeile {line}: ') and part in message, message
    for content, part in (
            ('<html></html>', '[Einstellungen]'),
            ('', 'keine Einstellungen'), ('# nur Text\n', 'keine Einstellungen'),
            (b'\xff\xfe\x00', 'UTF-8'),
            (b'#' * (settings_file.MAX_BYTES + 1), 'zu groß')):
        assert part in error(content), content[:20]


def test_the_file_can_be_edited_as_it_says():
    """Nur das # löschen lässt ein Leerzeichen stehen; das darf nicht stören."""
    text = settings_file.text({**ui_model.default_toggles(), 'zufluss': False}, {})
    edited = text.replace('# fx_saldo_korrektur = ja', ' fx_saldo_korrektur = nein')
    edited = edited.replace('[Wertpapiere]', '   \n  [Wertpapiere]\n  # Notiz')
    edited += f'  {UNKNOWN} = Aktienfonds\n'
    assert edited.count('fx_saldo_korrektur = nein') == 1
    for content in (edited, edited.replace('\n', '\r'), edited.replace('\n', '\r\n')):
        assert parse(content) == {
            'toggles': {**ui_model.default_toggles(), 'zufluss': False,
                        'fx_margin': False},
            'products': {UNKNOWN: 'Aktienfonds'}}


def test_messages_quote_the_file_in_one_short_line():
    """Eine Leerzeile beendete den HTML-Block der Meldung; Markdown aus der
    Datei könnte dann ein fremdes Bild laden."""
    for gap in ('\r\r', '\n\n', '\x0b\x0b', '\u2028\u2028'):
        message = error(f'[Einstellungen]\ntageskurs_methode = x{gap}'
                        '![a](http://example.org/a.png)')
        assert len(message.splitlines()) == 1 and 'example' not in message
    assert len(error('[Einstellungen]\n' + 'x' * 9000 + ' = ja')) < 400


# ── Zuordnung im Bericht ─────────────────────────────────────────────────────

def test_reasons_follow_the_limits_of_the_app():
    """Jeder Grund nennt, was wirklich im Weg steht."""
    note = next(isin for isin, entry in ETF_CLASSIFICATION.items()
                if entry[2] == 'no_invstg'
                and isin not in PRODUCT_CLASSIFICATION_EVIDENCE)
    proven = next(isin for isin in PRODUCT_CLASSIFICATION_EVIDENCE
                  if ETF_CLASSIFICATION[isin][2] == 'no_invstg')
    bought = 'XS0000000025'  # im Steuerjahr nur gekauft
    report = {'all_traded_etf_isins': [UNKNOWN, note, proven, CATALOGUED, bought],
              'kap_inv': {'etf_unknown_isins': [UNKNOWN]}}
    for isin, kind, part in (
            (UNKNOWN, 'Mischfonds', None), (UNKNOWN, 'Anlage SO', None),
            (UNKNOWN, 'kein Investmentfonds', None),
            (note, 'Anlage SO', None), (note, 'Aktienfonds', 'Katalog'),
            (proven, 'Anlage SO', 'Katalog'),
            (CATALOGUED, 'Mischfonds', 'Katalog'),
            (CATALOGUED, 'Anlage SO', 'Katalog'),
            (bought, 'Aktienfonds', 'ohne Verkauf und Ertrag'),
            (bought, 'kein Investmentfonds', None), (bought, 'Anlage SO', None),
            (OTHER, 'Mischfonds', 'nicht als Fonds vor')):
        reason = settings_file.no_effect_reason(isin, kind, report)
        assert (reason is None) == (part is None), (isin, kind, reason)
        assert part is None or part in reason, (isin, kind, reason)
    absent = {'all_traded_etf_isins': [], 'kap_inv': {'etf_unknown_isins': []}}
    assert 'nicht als Fonds vor' in settings_file.no_effect_reason(
        note, 'Anlage SO', absent)


def test_only_the_effective_assignment_is_written():
    domain = {'etf_overrides': {UNKNOWN: 0.3, OTHER: 0.0},
              'no_invstg_overrides': [UNKNOWN], 'anlage_so_overrides': []}
    assert settings_file.assigned(domain) == {
        UNKNOWN: 'kein Investmentfonds', OTHER: 'Sonstiger Fonds'}


# ── App ──────────────────────────────────────────────────────────────────────

def fund_xml(isin=UNKNOWN, year=2025, sub_category='ETF'):
    trades = ''.join(
        f'<Trade accountId="U123" assetCategory="STK" subCategory="{sub_category}" '
        f'symbol="FND" description="FUND" conid="7" isin="{isin}" '
        f'tradeID="{year}{n}" transactionID="{year}{n}" '
        f'dateTime="{year}-{month}-03 10:00:00" tradeDate="{year}-{month}-03" '
        f'reportDate="{year}-{month}-03" buySell="{side}" currency="EUR" '
        f'openCloseIndicator="{code}" quantity="{quantity}" multiplier="1" '
        f'tradePrice="10" closePrice="10" proceeds="0" cost="0" '
        f'fifoPnlRealized="{pnl}" fxRateToBase="1" ibCommission="0" '
        'levelOfDetail="EXECUTION" />'
        for n, month, side, code, quantity, pnl in (
            (1, '02', 'BUY', 'O', 10, 0), (2, '06', 'SELL', 'C', -10, 100)))
    return make_xml(body=f'<Trades>{trades}</Trades>',
                    from_date=f'{year}-01-01', to_date=f'{year}-12-31')


def only_bought():
    """Derselbe Fonds ohne den Verkauf."""
    xml = fund_xml()
    sale = xml.index('<Trade ', xml.index('<Trade ') + 1)
    return xml[:sale] + xml[xml.index('</Trades>'):]


class Upload:
    def __init__(self, content, name='einstellungen.ini'):
        self.content, self.name = content, name

    def getvalue(self):
        return self.content.encode('utf-8')


def domain_of(at):
    return at.session_state['domain'][at.session_state['dataset']['dataset_id']]


def load(at, content, name='einstellungen.ini'):
    """Datei über das Feld der Seitenleiste laden. AppTest bedient keine
    Upload-Felder, deshalb steht hier ein Ersatz, der wie Streamlit den
    Callback auslöst und neu startet."""
    pending = [Upload(content, name)]
    original = st.file_uploader

    def uploader(label, **options):
        if options.get('type') != 'ini' or not pending:
            return original(label, **options)
        st.session_state[options['key']] = pending.pop()
        options['on_change'](*options['args'])
        st.rerun()

    with patch.object(st, 'file_uploader', uploader):
        at.run()
    assert not at.exception, at.exception
    assert not pending
    return domain_of(at)


def download(at):
    """Inhalt, den der Knopf „Einstellungen herunterladen“ liefert."""
    saved = []
    original = st.download_button

    def button(label, *args, **options):
        if label == 'Einstellungen herunterladen':
            saved.append((options['file_name'], options['data']))
        return original(label, *args, **options)

    with patch.object(st, 'download_button', button):
        at.run()
    assert not at.exception, at.exception
    name, text = saved[-1]
    assert name == 'einstellungen.ini'
    return text


def final_values(at, domain):
    report = ui_model.confirm_funds(
        at.session_state['snapshot']['payload']['merged'], domain['etf_overrides'])
    return ui_model.build_final_values(report, domain['toggles'])


def test_loaded_assignment_reaches_the_form_and_is_listed():
    for kind, taxable, line_19 in (('Aktienfonds', 70, 0),
                                   ('kein Investmentfonds', 0, 100)):
        at = run_app(make_dataset([('a.xml', fund_xml())]), nav='prueffaelle')
        domain = load(at, f'[Wertpapiere]\n{UNKNOWN} = {kind}\n')
        final = final_values(at, domain)
        assert round(final['etf_net_taxable']) == taxable, kind
        assert round(final['zeile_19']) == line_19, kind
        assert f'{UNKNOWN}: {kind}' in all_markdown(at)
        assert 'einstellungen.ini' in all_markdown(at)
        assert parse(download(at))['products'] == {UNKNOWN: kind}


def test_manual_assignments_are_shown_and_downloaded():
    """Beide Auswahlfelder zeigen nach dem Laden den Stand der Datei, auch wenn
    vorher etwas anderes gewählt war."""
    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='prueffaelle')

    def chosen():
        found = {}
        for field in at.multiselect:
            found['SO' if 'Anlage SO' in field.label else 'KAP'] = field.value
        return found

    domain = load(at, f'[Wertpapiere]\n{UNKNOWN} = kein Investmentfonds\n')
    assert domain['no_invstg_overrides'] == [UNKNOWN]
    assert chosen()['KAP'] == [UNKNOWN] and not chosen().get('SO')

    domain = load(at, f'[Wertpapiere]\n{UNKNOWN} = Anlage SO\n')
    assert domain['anlage_so_overrides'] == [UNKNOWN]
    assert domain['no_invstg_overrides'] == []
    assert chosen()['SO'] == [UNKNOWN] and not chosen().get('KAP')
    final = final_values(at, domain)
    assert round(final['zeile_19']) == 0 and round(final['etf_net_taxable']) == 0
    assert at.session_state['snapshot']['payload']['merged']['anlage_so']['by_isin']
    assert parse(download(at))['products'] == {UNKNOWN: 'Anlage SO'}

    load(at, '[Einstellungen]\n')
    assert not any(chosen().values())


def test_fields_show_the_loaded_state_without_an_extra_run():
    """``load`` startet neu und zeigt deshalb auch veraltete Felder richtig. Im
    Browser folgt auf den Callback nur der normale Lauf, so wie hier."""
    def load_plainly(at, content):
        settings_file.load_into(domain_of(at), Upload(content))
        at.run()
        assert not at.exception, at.exception

    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='kap_inv')
    for kind, label, invstg, beta in (
            ('Aktienfonds', 'Aktienfonds (30% TFS)', True, True),
            ('Mischfonds', 'Mischfonds (15% TFS)', True, False)):
        load_plainly(at, '[Einstellungen]\ndba_quellensteuer_beta = '
                         f"{'ja' if beta else 'nein'}\n"
                         f'[Wertpapiere]\n{UNKNOWN} = {kind}\n')
        assert next(s for s in at.selectbox if UNKNOWN in s.label).value == label
        boxes = {c.label: c.value for c in at.checkbox}
        assert boxes['Fondsart für die Formularzuordnung bestätigen'] is True
        assert boxes['Beta aktivieren'] is beta
    load_plainly(at, '[Einstellungen]\ninvstg_klassifizierung = nein\n')
    assert next(c for c in at.checkbox if c.label.startswith('InvStG')).value is False

    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='prueffaelle')
    for kind, chosen in (('kein Investmentfonds', 'Kein Investmentfonds'),
                         ('Anlage SO', 'Anlage SO'),
                         ('kein Investmentfonds', 'Kein Investmentfonds')):
        load_plainly(at, f'[Wertpapiere]\n{UNKNOWN} = {kind}\n')
        fields = [f.label for f in at.multiselect if f.value == [UNKNOWN]]
        assert len(fields) == 1 and chosen in fields[0], (kind, fields)


def test_a_choice_in_the_app_replaces_the_waiting_entry():
    at = run_app(make_dataset([('a.xml', only_bought())]), nav='prueffaelle')
    load(at, f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    at.multiselect[0].select(UNKNOWN)
    at.run()
    domain = domain_of(at)
    assert domain['no_invstg_overrides'] == [UNKNOWN]
    assert domain['other_products'] == {}
    assert f'{UNKNOWN}: Aktienfonds' not in all_markdown(at)
    at.multiselect[0].unselect(UNKNOWN)
    at.run()
    assert settings_file.products(domain_of(at)) == {}


def test_a_choice_in_the_app_reaches_the_download():
    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='kap_inv')
    assert active_lines(download(at)) == []
    next(s for s in at.selectbox if UNKNOWN in s.label).select(
        'Mischfonds (15% TFS)')
    next(c for c in at.checkbox if c.label.startswith('Fondsart für')).check()
    next(c for c in at.checkbox if c.label.startswith('InvStG')).uncheck()
    at.run()
    assert active_lines(download(at)) == [
        'invstg_klassifizierung = nein', f'{UNKNOWN} = Mischfonds']


def test_switches_without_effect_are_named_as_such():
    at = run_app(make_dataset([('a.xml', fund_xml())]))
    load(at, '[Einstellungen]\ninvstg_klassifizierung = nein\n'
             f'de_kest_variante_b = ja\n[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    invstg = next(c for c in at.checkbox if c.label.startswith('InvStG'))
    assert invstg.value is False
    rendered = all_markdown(at)
    assert 'InvStG/KAP-INV: aus<' in rendered
    assert 'DE-KESt Variante B: an (hier ohne Wirkung)' in rendered
    assert f'{UNKNOWN}: Aktienfonds (ohne Teilfreistellung' in rendered


def test_a_fund_only_bought_waits_for_its_sale():
    """Ohne Verkauf und Ertrag gibt es in der App kein Feld für die Fondsart;
    als zugeordnet darf er deshalb nicht dastehen."""
    at = run_app(make_dataset([('a.xml', only_bought())]))
    domain = load(at, f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    assert domain['etf_overrides'] == {}
    assert 'ohne Verkauf und Ertrag' in all_markdown(at)
    assert parse(download(at))['products'] == {UNKNOWN: 'Aktienfonds'}


def test_settings_can_be_saved_after_a_failed_calculation():
    at = run_app(make_dataset([('a.xml', fund_xml())]))
    load(at, f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    again = make_dataset([('b.xml', fund_xml().replace('FUND', 'FUND 2'))])
    at.session_state['dataset'] = ui_model.append_xml_uploads(
        at.session_state['dataset'], again['files'])
    text = download(at)
    assert 'Überlappende' in all_markdown(at)
    assert parse(text)['products'] == {UNKNOWN: 'Aktienfonds'}


def test_a_file_name_cannot_inject_markup():
    at = run_app(make_dataset([('a.xml', fund_xml())]))
    for content in ('[Einstellungen]\n', 'kaputt'):
        load(at, content, '<b>x</b>\n\n![a](http://example.org/a.png).ini')
        rendered = all_markdown(at)
        assert '<b>x</b>' not in rendered and '&lt;b&gt;x' in rendered
        assert '\n![a]' not in rendered


def test_loading_replaces_switches_and_assignments():
    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='kap_inv')
    load(at, f'[Einstellungen]\ndba_quellensteuer_beta = ja\n'
             f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    beta = next(c for c in at.checkbox if c.label == 'Beta aktivieren')
    assert beta.value is True
    kind = next(s for s in at.selectbox if UNKNOWN in s.label)
    assert kind.value == 'Aktienfonds (30% TFS)'

    domain = load(at, '[Einstellungen]\ntageskurs_methode = nein\n')
    assert domain['toggles'] == {**ui_model.default_toggles(), 'tageskurs': False}
    assert domain['etf_overrides'] == {}
    beta = next(c for c in at.checkbox if c.label == 'Beta aktivieren')
    assert beta.value is False
    assert UNKNOWN not in settings_file.products(domain)


def test_a_broken_file_changes_nothing_and_says_why():
    at = run_app(make_dataset([('a.xml', fund_xml())]))
    before = dict(load(at, f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n'))
    domain = load(at, '[Einstellungen]\n<b>x</b> = nein\n', 'alt.ini')
    for field in ('toggles', 'etf_overrides', 'no_invstg_overrides',
                  'anlage_so_overrides', 'other_products'):
        assert domain[field] == before[field], field
    rendered = all_markdown(at)
    assert '„alt.ini“ wurde nicht geladen' in rendered
    assert '&lt;b&gt;x&lt;/b&gt;' in rendered and '<b>x</b>' not in rendered


def test_products_of_other_reports_are_kept_and_named():
    """Eine Datei für mehrere Jahre: Was hier nicht vorkommt, bleibt in der
    Datei und gilt, sobald der passende Export dazukommt."""
    at = run_app(make_dataset([('a.xml', fund_xml())]))
    domain = load(at, f'[Wertpapiere]\n{OTHER} = Mischfonds\n'
                      f'{CATALOGUED} = Mischfonds\n')
    assert domain['etf_overrides'] == {}
    rendered = all_markdown(at)
    assert f'{OTHER}: Mischfonds' in rendered
    assert 'nicht als Fonds vor' in rendered
    assert f'{CATALOGUED}: Mischfonds' in rendered and 'Katalog' in rendered
    assert settings_file.products(domain) == {
        OTHER: 'Mischfonds', CATALOGUED: 'Mischfonds'}

    first = at.session_state['dataset']
    extra = make_dataset([('b.xml', fund_xml(OTHER).replace('U123', 'U456'))])
    at.session_state['dataset'] = ui_model.append_xml_uploads(first, extra['files'])
    at.run()
    assert not at.exception, at.exception
    domain = domain_of(at)
    assert domain['etf_overrides'] == {OTHER: 0.15}
    assert domain['other_products'] == {CATALOGUED: 'Mischfonds'}


def test_a_removed_assignment_does_not_come_back():
    at = run_app(make_dataset([('a.xml', fund_xml())]), nav='kap_inv')
    load(at, f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n')
    confirm = next(c for c in at.checkbox if c.label.startswith('Fondsart für'))
    assert confirm.value is True
    confirm.uncheck()
    at.run()
    domain = domain_of(at)
    assert domain['etf_overrides'] == {} and settings_file.products(domain) == {}


def test_a_share_is_never_reassigned():
    for kind in ('Aktienfonds', 'kein Investmentfonds', 'Anlage SO'):
        at = run_app(make_dataset([('a.xml', fund_xml(sub_category='COMMON'))]))
        domain = load(at, f'[Wertpapiere]\n{UNKNOWN} = {kind}\n')
        assert round(final_values(at, domain)['zeile_20']) == 100, kind


def test_removing_all_data_resets_the_settings():
    """Sonst gälten sie für das nächste Konto weiter."""
    dataset = make_dataset([('a.xml', fund_xml())])
    at = run_app(dataset)
    load(at, f'[Einstellungen]\ntageskurs_methode = nein\n'
             f'[Wertpapiere]\n{UNKNOWN} = Aktienfonds\n{OTHER} = Mischfonds\n')
    at.button(key='_ui_reset_all').click()
    at.run()
    at.session_state['dataset'] = dataset
    at.run()
    assert not at.exception, at.exception
    domain = at.session_state['domain'][dataset['dataset_id']]
    assert domain['toggles'] == ui_model.default_toggles()
    assert settings_file.products(domain) == {}
    assert 'einstellungen.ini' not in all_markdown(at)


def test_an_assignment_without_a_valid_isin_is_named():
    domain = {'etf_overrides': {'XS0000000008': 0.3}, 'no_invstg_overrides': [],
              'anlage_so_overrides': [], 'other_products': {}}
    assert settings_file.products(domain) == {}
    assert settings_file.unsavable(domain) == ['XS0000000008']
    at = run_app(make_dataset([('a.xml', fund_xml('XS0000000008'))]), nav='kap_inv')
    next(c for c in at.checkbox if c.label.startswith('Fondsart für')).check()
    at.run()
    assert 'Ohne gültige ISIN' in all_markdown(at)
    assert active_lines(download(at)) == []
