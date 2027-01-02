"""Zeilennummern der Anlage KAP je Steuerjahr.

Der Vordruck 2026 ist neu nummeriert, und 19 ist dort die Zeile für
Aktienverluste. Derselbe Export, einmal für 2025 und einmal für 2026, muss
deshalb überall dieselben Werte unter den Nummern seines Jahres zeigen.
"""
import io
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from openpyxl import load_workbook  # noqa: E402

from calculate_tax_report import kap_zeilen  # noqa: E402
from tests.test_app_ui import (  # noqa: E402
    all_markdown, assert_no_exception, make_dataset, run_app)
from tests.test_statement_bridge import _income_xml  # noqa: E402

PAGES = ('overview', 'preview', 'kap', 'kap_inv', 'prueffaelle', 'rechenwege',
         'export')
# Sparer-Pauschbetrag (erklärte und nicht erklärte Erträge), inländische
# Erträge ohne Steuerabzug, Saldo, Aktiengewinne, sonstige Verluste,
# Aktienverluste, Kapitalertragsteuer, Solidaritätszuschlag, ausländische
# Quellensteuer laut ELSTER-Hilfe 2026.
LINES_2026 = {16: 13, 17: 14, 18: 15, 19: 16, 20: 17, 22: 18, 23: 19,
              37: 39, 38: 40, 41: 43}
# Die Anlage KAP-INV ist gleich geblieben, auch ihre Zeilen 20 und 23.
FUND_LINES = 'Z. 4–8 und 14/17/20/23/26'
# Eigene Zeilen für Termingeschäfte hat der Vordruck 2026 nicht mehr.
FUTURES_LINES = 'Zeilen 9/14 (Termingeschäfte)'


def _texts(year, end='12-31'):
    """Alle Texte der App und der Exporte, je Bereich."""
    xml = _income_xml().replace('toDate="2025-12-31"', f'toDate="2025-{end}"')
    xml = xml.replace('2025', str(year))
    at = run_app(make_dataset([('konto.xml', xml)]))
    texts = {}
    for page in PAGES:
        at.session_state['nav'] = page
        at.run()
        assert_no_exception(at, f'{page} {year}')
        texts[page] = '\n'.join(
            [all_markdown(at)] + [c.value for c in at.caption]
            + [f'{c.label} {c.help}' for c in at.checkbox])
    exports = at.session_state['export_cache']
    book = load_workbook(io.BytesIO(exports['xlsx']))
    texts['xlsx'] = '\n'.join(str(cell) for sheet in book for row in sheet.values
                              for cell in row if cell is not None)
    return {**texts, 'txt': exports['txt'], 'seite': exports['statement_bridge']}


def _references(text):
    """Genannte Zeilen in Lesereihenfolge, auch aus Aufzählungen."""
    found = re.findall(
        r'(?:(?:Zeilen?|Z\.)\s?|\| \*\*)'
        r'(\d+(?:(?:\s?[/,\-–]\s?| bis | und | oder | bzw\. )\d+)*)',
        text.replace(FUND_LINES, '').replace(FUTURES_LINES, ''))
    return [int(number) for group in found for number in re.findall(r'\d+', group)]


def test_every_text_names_the_lines_of_its_year():
    for end in ('12-31', '11-30'):  # ganzes Jahr und Teiljahr mit Vorschau
        before, after = _texts(2025, end), _texts(2026, end)
        for place, text in before.items():
            assert text.count(FUND_LINES) == after[place].count(FUND_LINES), place
            expected = [LINES_2026.get(number, number)
                        for number in _references(text)]
            assert _references(after[place]) == expected, (end, place)
    assert FUND_LINES in before['rechenwege']
    assert FUTURES_LINES in before['rechenwege']
    assert FUTURES_LINES not in after['rechenwege']
    # Der Export enthält auch eine deutsche Dividende und einen Fonds, aber
    # keine Optionen: Deren Hinweis gibt es nur 2026 (test_entry_notes).
    assert 'Steuervorschau 2026' in after['preview']
    assert {4, 7, 18, 19, 20, 22, 23, 37, 38, 41} <= set(
        sum(map(_references, before.values()), []))


def test_values_move_with_their_line():
    before, after = _texts(2025)['txt'], _texts(2026)['txt']

    def value(text, line, label):
        return re.search(rf'Zeile {line} \({label}\): +(\S+) EUR', text).group(1)

    for line, label in ((19, 'Netto'), (20, 'Aktiengewinne'),
                        (22, r'Verluste o\. Aktien'), (23, 'Aktienverluste'),
                        (37, 'Kapitalertragsteuer'), (38, 'Solidaritätszuschlag'),
                        (41, r'ausl\. Quellensteuer')):
        assert value(before, line, label) == value(after, LINES_2026[line], label)


def test_lines_by_year():
    for year in (None, 2021, 2024, 2025):
        assert all(old == new for old, new in kap_zeilen(year).items())
    for year in (2026, 2027):
        assert kap_zeilen(year) == LINES_2026


if __name__ == '__main__':
    test_lines_by_year()
    test_every_text_names_the_lines_of_its_year()
    test_values_move_with_their_line()
    print('ALL PASSED')
