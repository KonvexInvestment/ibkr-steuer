"""Hinweise zum Eintragen in ELSTER: welcher Hinweis wann erscheint.

Die Zahlen sind erfunden. Zeilen laut Vordruck 2025 und ELSTER-Hilfe 2026.
"""
import math
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.test_app_ui import (  # noqa: E402
    all_markdown, assert_no_exception, make_dataset, run_app)
from tests.test_statement_bridge import _income_xml  # noqa: E402
from ui_model import build_entry_notes  # noqa: E402

HEADING = 'Beim Eintragen in ELSTER'


ALLOWANCE = 'Sparer-Pauschbetrag angeben, auch wenn er 0 ist'


def _notes(year, zeile_7=0, categories=()):
    report = {'tax_year': year,
              'topf2_by_category': dict.fromkeys(categories, {})}
    return dict(build_entry_notes(report, {'zeile_7': zeile_7}))


def test_allowance_and_full_euros_are_always_named():
    for year, other, declared, tax in ((2024, 17, 16, 41), (2025, 17, 16, 41),
                                       (2026, 14, 13, 43)):
        notes = _notes(year)
        assert list(notes) == ['Volle Euro', ALLOWANCE]
        assert f'Er gehört in Zeile {other}, wenn' in notes[ALLOWANCE]
        assert f'sonst in Zeile {declared}.' in notes[ALLOWANCE]
        assert f'steht in Zeile {other} eine 0.' in notes[ALLOWANCE]
        assert (f'Zeile {other} bleibt dann leer, und der Betrag oder die 0 '
                f'gehört in Zeile {declared}.') in notes[ALLOWANCE]
        assert f'Steuerbeträge in Zeile {tax} mit Cent' in notes['Volle Euro']


def test_line_7_needs_an_application():
    title = 'Zeile 7 braucht einen Antrag'
    notes = _notes(2025, zeile_7=100)
    assert 'Zeile 4, 5 oder 6' in notes[title]
    # Mit Zeile 5 reicht eine der beiden Angaben nicht.
    assert 'Mit Zeile 5 sind Zeile 16 und 17 beide' in notes[title]
    assert 'Mit Zeile 5 sind Zeile 13 und 14 beide' in _notes(
        2026, zeile_7=100)[title]
    assert 'den Zeilen 37, 38 und 41 mit Cent' in notes['Volle Euro']
    assert 'den Zeilen 39, 40 und 43 mit Cent' in _notes(
        2026, zeile_7=100)['Volle Euro']
    # Variante B leert Zeile 7, dann ist kein Antrag nötig.
    assert title not in _notes(2025, zeile_7=0)


def test_outdated_help_lines_only_matter_for_derivatives_in_2026():
    title = 'Optionen, Futures und CFDs nicht in Zeile 21, 24 oder 25'
    for label in ('Stillhalterprämien', 'Optionen', 'Futures', 'CFDs'):
        text = _notes(2026, categories=[label, 'Devisen'])[title]
        assert 'in Zeile 16 enthalten' in text and 'in Zeile 18' in text
        assert title not in _notes(2025, categories=[label])
        assert title not in _notes(2027, categories=[label])
    assert title not in _notes(2026, categories=['Devisen', 'T-Bills', 'Anleihen'])


def test_rounding_as_described_keeps_line_20_within_its_limit():
    """Aktiengewinne dürfen Saldo plus Verluste auch gerundet nicht übersteigen."""
    rng = random.Random(1)
    for _ in range(5000):
        gain, other, loss, stock_loss = (
            round(rng.uniform(0, 50), 2) for _ in range(4))
        total = round(gain + other - loss - stock_loss, 2)
        assert math.floor(gain) <= (
            math.floor(total) + math.ceil(loss) + math.ceil(stock_loss))


def test_notes_reach_overview_and_text_report_but_not_a_partial_year():
    for end, shown in (('12-31', True), ('11-30', False)):
        xml = _income_xml().replace('toDate="2025-12-31"', f'toDate="2025-{end}"')
        at = run_app(make_dataset([('konto.xml', xml)]))
        assert (HEADING in all_markdown(at)) is shown
        assert ('Zeile 7 braucht einen Antrag' in all_markdown(at)) is shown
        at.session_state['nav'] = 'export'
        at.run()
        assert_no_exception(at, f'export {end}')
        text = at.session_state['export_cache']['txt']
        assert (HEADING.upper() in text) is shown


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_'):
            test()
    print('ALL PASSED')
