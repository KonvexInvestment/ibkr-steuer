"""Gemeinsame Hilfen der Tests."""
import csv
import os

import extract_ibkr_data


def extract(paths, out):
    """Exporte eines Kontos wie in der App zerlegen: jede Datei lesen, dann
    alle gemeinsam in den Ordner schreiben."""
    os.makedirs(out, exist_ok=True)
    extract_ibkr_data.extract(map(extract_ibkr_data.read_export, paths), out)


def read_csv(folder, name):
    """Zeilen einer extrahierten Datei; eine leere Sektion hat keine Datei."""
    path = os.path.join(folder, name)
    if not os.path.exists(path):
        return []
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))
