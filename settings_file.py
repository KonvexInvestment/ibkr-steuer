"""Einstellungen als Textdatei herunterladen und wieder laden (ohne Streamlit).

Die Datei enthält die Schalter und die zugeordneten Wertpapiere, keine
Kontodaten. Sie wirkt nur beim Laden; gespeichert wird in der App nichts.

Die Eingaben eines Datensatzes (``domain``) führen in ``other_products``, was
aus der Datei stammt und in diesem Bericht nicht gilt: Eine Datei reicht so für
mehrere Jahre und Konten und geht beim nächsten Herunterladen nicht verloren.
"""
import ui_model
from etf_classification import (
    PRODUCT_CLASSIFICATION_EVIDENCE, get_classification, is_valid_isin,
)

FILE_NAME = 'einstellungen.ini'
MAX_BYTES = 100_000
SETTINGS = 'Einstellungen'
PRODUCTS = 'Wertpapiere'
# Name in der Datei: (Eingabe der App, Teilfreistellungssatz)
PRODUCT_KINDS = {
    'Aktienfonds': ('etf_overrides', 0.30),
    'Mischfonds': ('etf_overrides', 0.15),
    'Immobilienfonds': ('etf_overrides', 0.60),
    'Auslands-Immobilienfonds': ('etf_overrides', 0.80),
    'Sonstiger Fonds': ('etf_overrides', 0.0),
    'kein Investmentfonds': ('no_invstg_overrides', None),
    'Anlage SO': ('anlage_so_overrides', None),
}
_VALUES = {'ja': True, 'nein': False}


class SettingsError(Exception):
    """Die Datei ist fehlerhaft; die Meldung nennt die Stelle."""


# ── Lesen ────────────────────────────────────────────────────────────────────

def parse(data):
    """{'toggles': {key: bool}, 'products': {ISIN: Name aus PRODUCT_KINDS}}.

    Nicht genannte Schalter stehen auf Standard. Unbekannte Namen und Werte
    brechen ab: Ein Tippfehler darf nicht unbemerkt mit dem Standard rechnen.
    """
    if len(data) > MAX_BYTES:
        raise SettingsError('Die Datei ist zu groß.')
    try:
        # utf-8-sig: Der Windows-Editor stellt teils eine BOM voran.
        content = data.decode('utf-8-sig')
    except UnicodeDecodeError as exc:
        raise SettingsError('Die Datei muss in UTF-8 gespeichert sein.') from exc
    readers = {SETTINGS: _read_toggle, PRODUCTS: _read_product}
    found = {SETTINGS: {}, PRODUCTS: {}}
    section = None
    for number, line in enumerate(content.splitlines(), 1):
        # Einrückungen zählen nicht: Sie bleiben stehen, wenn jemand das #
        # vor einem Eintrag löscht.
        line = line.strip()
        if not line or line[0] in '#;':
            continue
        try:
            if line[0] == '[':
                section = line[1:-1]
                if line[-1] != ']' or section not in found:
                    raise SettingsError(
                        f'{quote(line)} ist kein Abschnitt, erlaubt sind '
                        f'[{SETTINGS}] und [{PRODUCTS}].')
                continue
            if section is None:
                raise SettingsError(
                    f'Vor dem ersten Eintrag fehlt [{SETTINGS}] oder [{PRODUCTS}].')
            name, separator, value = (part.strip() for part in line.partition('='))
            if not separator:
                raise SettingsError(
                    f'{quote(line)} ist kein Eintrag der Form name = wert.')
            key, setting = readers[section](name, value)
            if key in found[section]:
                raise SettingsError(f'{quote(name)} steht doppelt in der Datei.')
            found[section][key] = setting
        except SettingsError as exc:
            raise SettingsError(f'Zeile {number}: {exc}') from None
    if section is None:
        raise SettingsError('Die Datei enthält keine Einstellungen.')
    return {'toggles': {**ui_model.default_toggles(), **found[SETTINGS]},
            'products': found[PRODUCTS]}


def quote(text):
    """Text aus der Datei für eine Meldung: einzeilig und gekürzt."""
    text = ' '.join(text.split())
    return f'„{text[:60]}{"…" if len(text) > 60 else ""}“'


def _read_toggle(name, value):
    keys = {t['setting']: t['key'] for t in ui_model.TOGGLE_INVENTORY}
    if name.lower() not in keys:
        raise SettingsError(f'{quote(name)} gibt es nicht. Erlaubt: '
                            f'{", ".join(keys)}.')
    if value.lower() not in _VALUES:
        raise SettingsError(f'{quote(value)} ist kein gültiger Wert. Erlaubt: '
                            f'{", ".join(_VALUES)}.')
    return keys[name.lower()], _VALUES[value.lower()]


def _is_isin(text):
    """Die Prüfziffer allein lässt auch reine Zahlen und fremde Ziffern zu."""
    return text.isascii() and text[:2].isalpha() and is_valid_isin(text)


def _read_product(isin, value):
    kinds = {kind.lower(): kind for kind in PRODUCT_KINDS}
    if not _is_isin(isin.upper()):
        raise SettingsError(f'{quote(isin)} ist keine gültige ISIN '
                            '(12 Zeichen mit Prüfziffer).')
    if value.lower() not in kinds:
        raise SettingsError(f'{quote(value)} ist keine bekannte Art. Erlaubt: '
                            f'{", ".join(PRODUCT_KINDS)}.')
    return isin.upper(), kinds[value.lower()]


# ── Schreiben ────────────────────────────────────────────────────────────────

def text(toggles, products):
    """Inhalt der Datei, lesbar für ``parse``.

    Schalter auf Standard stehen nur als Kommentar darin: Ändert sich ein
    Standard, gilt auch mit einer alten Datei der neue.
    """
    lines = ['# Einstellungen für den IBKR-Steuerbericht.',
             '# Zeilen mit # davor gelten nicht, dort zählt der Standard der App.',
             '# Zum Ändern das # entfernen und ja oder nein eintragen.', '',
             f'[{SETTINGS}]']
    for toggle in ui_model.TOGGLE_INVENTORY:
        value = bool(toggles[toggle['key']])
        lines.append(('# ' if value == toggle['default'] else '')
                     + f"{toggle['setting']} = {'ja' if value else 'nein'}")
    lines += ['', f'[{PRODUCTS}]',
              '# Je Zeile ISIN = Art. Erlaubt: ' + ', '.join(PRODUCT_KINDS),
              *(f'{isin} = {kind}' for isin, kind in sorted(products.items()))]
    return '\n'.join(lines) + '\n'


# ── Eingaben eines Datensatzes ───────────────────────────────────────────────

def load_into(domain, upload):
    """Hochgeladene Datei übernehmen. Sie ersetzt die Einstellungen ganz; bei
    einem Fehler bleibt alles, wie es ist."""
    # Neue Widget-Keys: Die Felder zeigen sonst den alten Stand.
    domain['settings_epoch'] = domain.get('settings_epoch', 0) + 1
    try:
        loaded = parse(bytes(upload.getvalue()))
    except SettingsError as exc:
        domain['settings_message'] = {
            'error': f'{quote(upload.name)} wurde nicht geladen. {exc}'}
        return
    domain.update(
        toggles=loaded['toggles'], other_products=loaded['products'],
        etf_overrides={}, no_invstg_overrides=[], anlage_so_overrides=[],
        settings_message={'loaded': ' '.join(upload.name.split())})


def no_effect_reason(isin, kind, report):
    """Warum eine Zuordnung in diesem Bericht nicht gilt, sonst None.

    Dieselben Grenzen wie in der Oberfläche: Der Katalog geht vor, und eine
    Aktie darf hier nicht umziehen.
    """
    known = get_classification(isin)
    if kind == 'Anlage SO':
        allowed = (known in (None, 'no_invstg')
                   and isin not in PRODUCT_CLASSIFICATION_EVIDENCE)
    else:
        allowed = known is None
    if not allowed:
        return 'steht schon im Katalog der App, der Katalog geht vor'
    if isin not in report['all_traded_etf_isins']:
        return 'kommt in diesem Bericht nicht als Fonds vor'
    if (PRODUCT_KINDS[kind][0] == 'etf_overrides'
            and isin not in report['kap_inv']['etf_unknown_isins']):
        return 'in diesem Bericht ohne Verkauf und Ertrag'
    return None


def apply_to_report(domain, report):
    """Was in diesem Bericht gilt, zu den Eingaben nehmen. True, wenn danach
    neu gerechnet werden muss."""
    # Was der Nutzer inzwischen selbst zugeordnet hat, ersetzt die Datei.
    for isin in assigned(domain):
        domain['other_products'].pop(isin, None)
    recompute = False
    for isin, kind in list(domain['other_products'].items()):
        if no_effect_reason(isin, kind, report):
            continue
        del domain['other_products'][isin]
        target, rate = PRODUCT_KINDS[kind]
        if target == 'etf_overrides':
            domain[target][isin] = rate
        else:
            domain[target] = [*domain[target], isin]
            recompute = True
    return recompute


def assigned(domain):
    """{ISIN: Name aus PRODUCT_KINDS}, je ISIN nur die wirksame Zuordnung."""
    kinds = {}
    # Rangfolge der Engine: Der spätere Eintrag gewinnt.
    for wanted in ('etf_overrides', 'no_invstg_overrides', 'anlage_so_overrides'):
        for kind, (target, rate) in PRODUCT_KINDS.items():
            if target == wanted:
                kinds.update({isin: kind for isin in domain[target]
                              if rate is None or domain[target][isin] == rate})
    return kinds


def products(domain):
    """Alle Zuordnungen für die Datei, ohne ungültige ISINs: Daran scheiterte
    beim Laden sonst die ganze Datei."""
    return {isin: kind for isin, kind in
            {**domain['other_products'], **assigned(domain)}.items()
            if _is_isin(isin)}


def unsavable(domain):
    return sorted(isin for isin in assigned(domain) if not _is_isin(isin))


def assigned_lines(domain):
    """Geltende Zuordnungen mit ISIN und Art für die Anzeige."""
    note = ('' if domain['toggles']['invstg']
            else ' (ohne Teilfreistellung, InvStG-Klassifizierung ist aus)')
    return [f'{isin}: {kind}'
            + (note if PRODUCT_KINDS[kind][0] == 'etf_overrides' else '')
            for isin, kind in sorted(assigned(domain).items())]


def idle_lines(domain, report):
    """Einträge der Datei, die in diesem Bericht nicht gelten, mit Grund."""
    return [f'{isin}: {kind} ({no_effect_reason(isin, kind, report)})'
            for isin, kind in sorted(domain['other_products'].items())]


def toggle_lines(toggles, availability):
    """Schalter, die vom Standard abweichen."""
    return [f"{t['label']}: {'an' if toggles[t['key']] else 'aus'}"
            + ('' if availability[t['key']] else ' (hier ohne Wirkung)')
            for t in ui_model.TOGGLE_INVENTORY
            if bool(toggles[t['key']]) != t['default']]
