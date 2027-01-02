"""Regeln für das ganze Repo: keine Em-Dashes und keine festen Zeilennummern der
Anlage KAP in Texten für Nutzer, und die Web-Fassung lädt jedes Modul der App."""
import ast
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EM_DASH = '\u2014'
# Diese Module liefern Texte für Oberfläche und Exporte.
UI_MODULES = ('app.py', 'ui_model.py', 'tax_preview.py', 'statement_bridge.py',
              'settings_file.py')
# Hier erreichen nur die Texte von Ausnahmen die Oberfläche; Konsolenausgaben
# unterdrückt die App.
CORE_MODULES = ('calculate_tax_report.py', 'extract_ibkr_data.py',
                'etf_classification.py', 'ecb_rates.py', 'ibkr_dates.py')


def _parse(name):
    with open(os.path.join(ROOT, name), encoding='utf-8') as handle:
        return ast.parse(handle.read())


def _docstring_ids(tree):
    """ids der Docstring-Knoten; Kommentare kennt der Syntaxbaum nicht."""
    found = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef,
                                 ast.AsyncFunctionDef)):
            continue
        first = node.body[0] if node.body else None
        if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
            found.add(id(first.value))
    return found


def _em_dash_lines(nodes, skip=frozenset()):
    return sorted({
        node.lineno for node in nodes
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        and EM_DASH in node.value and id(node) not in skip
    })


def _violations(name, tree):
    if name in UI_MODULES:
        return _em_dash_lines(ast.walk(tree), _docstring_ids(tree))
    raised = [node for node in ast.walk(tree) if isinstance(node, ast.Raise)]
    return sorted({line for node in raised
                   for line in _em_dash_lines(ast.walk(node))})


def test_no_em_dash_in_user_facing_text():
    problems = [f"{name}:{line}" for name in UI_MODULES + CORE_MODULES
                for line in _violations(name, _parse(name))]
    assert not problems, (
        "Em-Dash in nutzersichtbarem Text (Punkt, Doppelpunkt, Semikolon oder "
        f"Komma verwenden): {problems}")


def test_em_dash_check_detects_violations():
    """Gegenprobe: Die Prüfung schlägt an, Docstrings und print bleiben frei."""
    tree = ast.parse(
        'def f(x):\n'
        f'    """Doku {EM_DASH} erlaubt."""\n'
        f'    print("Konsole {EM_DASH} erlaubt im Kern")\n'
        f'    raise ValueError(f"Fehler {{x}} {EM_DASH} verboten")\n')
    assert _violations('app.py', tree) == [3, 4]
    assert _violations('calculate_tax_report.py', tree) == [4]


# Zeilen der Anlage KAP, deren Nummer vom Steuerjahr abhängt (kap_zeilen).
# Für eingesetzte Werte steht {}, damit auch der Rest einer Aufzählung auffällt.
KAP_LINE = re.compile(
    r'(?:Zeilen?|Z\.)\s?(?:(?:7|\{\})(?:\s?[/,\-–]\s?| bis | und | oder | bzw\. ))*'
    r'(?:1[89]|2[0-3]|3[78]|41)\b'
    # Erste Spalte einer Tabelle
    r'|\|\s*\**(?:1[89]|2[0-3]|3[78]|41)\b', re.IGNORECASE)

# Der Hinweis erscheint nur im Steuerjahr 2026 und meint genau dessen Vordruck.
ONLY_2026 = 'Optionen, Futures und CFDs nicht in Zeile 21, 24 oder 25'


def _fixed_kap_lines(tree):
    skip = _docstring_ids(tree)
    texts = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            texts.append((node.lineno, ''.join(
                part.value if isinstance(part, ast.Constant) else '{}'
                for part in node.values)))
            skip.update(map(id, node.values))
        elif (isinstance(node, ast.Constant) and isinstance(node.value, str)
              and id(node) not in skip):
            texts.append((node.lineno, node.value))
    return sorted({line for line, text in texts
                   if text != ONLY_2026 and KAP_LINE.search(text)})


def test_no_fixed_line_number_of_anlage_kap():
    """Der Vordruck 2026 ist neu nummeriert: 19 ist dort die Zeile für
    Aktienverluste. Texte holen ihre Nummer deshalb aus kap_zeilen."""
    problems = [f"{name}:{line}" for name in UI_MODULES + CORE_MODULES
                for line in _fixed_kap_lines(_parse(name))]
    assert not problems, f"Feste Zeilennummer, kap_zeilen verwenden: {problems}"


def test_line_number_check_detects_violations():
    """Gegenprobe, auch über zusammengesetzte Zeichenketten hinweg."""
    for text in ("'in Zeile 19.'", "'Z. 22'", "'in Zeile '\n'41 enthalten'",
                 "f'Zeile 23: {x}'", "'Zeilen 7, 37 und 38'", "'ZEILE 20'",
                 "f'Z. 7/{kap_zeile[37]}/38.'",
                 "f'Zeile {kap_zeile[19]} bzw. 41'", "'| **19** | Saldo |'"):
        assert _fixed_kap_lines(ast.parse(f"x = 1\ny = ({text})")), text
    for text in ("f'Zeile {kap_zeile[19]}'", "'Zeile 7'", "'Z. 14'"):
        assert not _fixed_kap_lines(ast.parse(f"x = 1\ny = ({text})")), text


def test_web_version_mounts_exactly_the_modules_of_the_app():
    """Fehlt ein Modul in index.html, bricht nur die Web-Fassung."""
    with open(os.path.join(ROOT, 'index.html'), encoding='utf-8') as handle:
        mounts = re.findall(r'"([^"]+)": \{ url: "\./([^"]+)" \}', handle.read())
    assert mounts and all(
        name == url and os.path.exists(os.path.join(ROOT, url))
        for name, url in mounts), mounts
    needed, queue = set(), ['app']
    while queue:
        module = queue.pop()
        if module in needed or not os.path.exists(
                os.path.join(ROOT, f'{module}.py')):
            continue
        needed.add(module)
        for node in ast.walk(_parse(f'{module}.py')):
            if isinstance(node, ast.Import):
                queue += [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                queue.append(node.module)
    assert {f'{module}.py' for module in needed} == {
        name for name, _ in mounts if name.endswith('.py')}
