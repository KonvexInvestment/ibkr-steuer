#!/usr/bin/env python3
"""Regeln für das Repo selbst, die sonst nur als Text in der Doku stünden.

- Jede Testdatei in tests/ steht genau einmal in run_tests.SYNTHETIC_TESTS,
  sonst läuft sie im Gesamtlauf still nicht mit.
- Texte der Oberfläche, der Exporte und der Fehlermeldungen enthalten keine
  Em-Dashes.
"""
import ast
import glob
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import run_tests

EM_DASH = '\u2014'
# Diese Module liefern Texte für Oberfläche und Exporte.
UI_MODULES = ('app.py', 'ui_model.py', 'tax_preview.py')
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


def test_every_test_file_is_registered_once():
    registered = [re.search(r'tests/\S+\.py', command).group(0)
                  for _label, command in run_tests.SYNTHETIC_TESTS]
    files = ['tests/' + os.path.basename(path)
             for path in glob.glob(os.path.join(ROOT, 'tests', 'test_*.py'))]
    missing = sorted(set(files) - set(registered))
    stale = sorted(set(registered) - set(files))
    twice = sorted({name for name in registered if registered.count(name) > 1})
    assert not missing, f"nicht in SYNTHETIC_TESTS registriert: {missing}"
    assert not stale, f"registriert, aber nicht vorhanden: {stale}"
    assert not twice, f"doppelt registriert: {twice}"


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


if __name__ == '__main__':
    for test in (test_every_test_file_is_registered_once,
                 test_no_em_dash_in_user_facing_text,
                 test_em_dash_check_detects_violations):
        test()
        print(f"  {test.__name__}: OK")
