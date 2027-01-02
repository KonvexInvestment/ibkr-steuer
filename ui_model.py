"""Pure view-model layer for the Streamlit UI (app.py) and run_tests.py.

This module is the single source of truth for everything the presentation
layer derives from a computed ``report_data`` snapshot:

- canonical identity of uploaded datasets (``file_digest``/``build_dataset_id``)
- upload validation (duplicate files, overlapping periods)
- the compute-cache protocol (``build_input_key``, ``should_commit_snapshot``)
- the toggle inventory (all six tax-relevant options)
- the toggle-adjusted ``final`` values (``build_final_values``)
- manual fund confirmations (``confirm_funds``)
- the complete notice inventory (``collect_notices``)
- the assembled view model (``build_view_model``) and navigation helpers

It must stay importable without Streamlit (stdlib + tax core only) so that
``run_tests.py`` exercises exactly the arithmetic the GUI shows. Renderers
read from the view model; they never derive tax values themselves.

Immutability contract: no function in this module mutates its inputs.
``tests/test_ui_model.py`` guards this with deep-copy comparisons.
"""

import copy
import hashlib
import threading
from collections import Counter

import calculate_tax_report
import tax_preview

# Bump when the snapshot payload layout OR the computed values for the same
# input change; stale session_state snapshots from an older code version are
# then recomputed instead of rendered.
SCHEMA_VERSION = 47  # Fondsart der Defiance-Daily-Target-ETFs.
# Bump when the view-model/export layout changes (part of the view key).
VIEW_SCHEMA_VERSION = 25  # Hinweise zum Eintragen: Pauschbetrag bei Zeile 5.

# Owned here (imported module, exactly one instance in sys.modules) because
# Streamlit creates a fresh __main__ per script run; a lock global in app.py
# would not be shared between parallel runs. Serialises the stdout-redirect
# plus compute block (redirect_stdout mutates process-global sys.stdout).
REDIRECT_LOCK = threading.Lock()


# ── Upload identity and validation ───────────────────────────────────────────

def file_digest(data):
    """Canonical content digest of one uploaded file (SHA-256 hex)."""
    return hashlib.sha256(data).hexdigest()


def validate_uploads(entries):
    """Validate the raw upload list before any parsing.

    ``entries``: list of {'name': str, 'digest': str, 'kind': 'xml'|'csv'}.
    Identical digests are never intentional (same file twice) and are dropped
    with a visible notice. Returns {'files': [...], 'dropped_duplicates': [...]}
    where ``files`` keeps the first occurrence of each digest in input order.
    """
    seen = set()
    files = []
    dropped = []
    for entry in entries:
        key = (entry['kind'], entry['digest'])
        if key in seen:
            dropped.append(entry['name'])
            continue
        seen.add(key)
        files.append(dict(entry))
    return {'files': files, 'dropped_duplicates': dropped}


def build_dataset_id(validated_files):
    """Dataset identity over the deduplicated, validated file list.

    Length-prefixed, sorted sequence of per-file ``kind:digest`` tokens.
    Identical effective datasets get identical ids regardless of upload
    order; raw-upload multiplicity lives only in ``build_raw_upload_id``.
    """
    tokens = sorted(
        f"{entry['kind']}:{entry['digest']}" for entry in validated_files
    )
    h = hashlib.sha256()
    for token in tokens:
        h.update(f"{len(token)}:".encode('ascii'))
        h.update(token.encode('ascii'))
    return h.hexdigest()


def build_raw_upload_id(entries):
    """Diagnostic identity over the raw upload list including duplicates."""
    tokens = sorted(
        f"{entry['kind']}:{entry['digest']}" for entry in entries
    )
    h = hashlib.sha256()
    for token in tokens:
        h.update(f"{len(token)}:".encode('ascii'))
        h.update(token.encode('ascii'))
    return h.hexdigest()


_UPLOAD_UNCHANGED = object()


def update_upload_dataset(existing=None, *, xml_entries=_UPLOAD_UNCHANGED,
                          csv_entry=_UPLOAD_UNCHANGED):
    """Return an updated immutable upload snapshot.

    XML and CSV uploaders are separate controls which can be mounted in
    different parts of the Streamlit page.  A callback from one control must
    therefore never interpret the absent sibling control as an explicit
    deletion.  ``_UPLOAD_UNCHANGED`` distinguishes that case from an empty
    XML list or ``None`` CSV, both of which intentionally remove data.

    ``xml_entries`` contains complete in-memory entries including ``data``;
    duplicate XML contents are collapsed while the first file is retained.
    """
    current = existing or {}

    if xml_entries is _UPLOAD_UNCHANGED:
        files = [dict(entry) for entry in current.get('files', [])]
        dropped = list(current.get('dropped_duplicates', []))
        extends = list(current.get('extends_dataset_ids', []))
        dataset_id = current.get('dataset_id')
        raw_upload_id = current.get('raw_upload_id')
        if dataset_id is None:
            dataset_id = build_dataset_id(files)
        if raw_upload_id is None:
            raw_upload_id = build_raw_upload_id(files)
    else:
        raw_entries = [dict(entry) for entry in (xml_entries or [])]
        metadata = [
            {
                'name': entry['name'],
                'digest': entry['digest'],
                'kind': entry['kind'],
            }
            for entry in raw_entries
        ]
        validated = validate_uploads(metadata)
        kept_keys = {
            (entry['kind'], entry['digest'])
            for entry in validated['files']
        }
        files = []
        seen = set()
        for entry in raw_entries:
            key = (entry['kind'], entry['digest'])
            if key in kept_keys and key not in seen:
                seen.add(key)
                files.append(entry)
        dropped = list(validated['dropped_duplicates'])
        extends = []
        dataset_id = build_dataset_id(files)
        raw_upload_id = build_raw_upload_id(raw_entries)

    if csv_entry is _UPLOAD_UNCHANGED:
        csv_value = current.get('csv')
        csv_value = dict(csv_value) if csv_value is not None else None
    else:
        csv_value = dict(csv_entry) if csv_entry is not None else None

    return {
        'files': files,
        'dropped_duplicates': dropped,
        'dataset_id': dataset_id,
        'raw_upload_id': raw_upload_id,
        'extends_dataset_ids': extends,
        'csv': csv_value,
    }


def append_xml_uploads(existing, xml_entries):
    """Add XML entries without removing files already in the snapshot.

    The persistent sidebar uploader mounts empty after the start uploader has
    created a dataset.  Its selection therefore represents additions, not a
    complete replacement.  Entries already present by kind/digest are ignored
    here so a still-mounted sidebar selection is not reported as a new
    duplicate on every subsequent addition.

    ``extends_dataset_ids`` names the datasets before the addition, so that
    the user's inputs can move on to the new one (``carry_over_inputs``). It is
    a list because several uploads may arrive before the page is built again.
    """
    current = existing or {}
    current_files = [dict(entry) for entry in current.get('files', [])]
    current_keys = {
        (entry.get('kind'), entry.get('digest')) for entry in current_files
    }
    additions = [
        dict(entry) for entry in (xml_entries or [])
        if (entry.get('kind'), entry.get('digest')) not in current_keys
    ]
    if not additions:
        return dict(current)
    return {
        **update_upload_dataset(
            current, xml_entries=current_files + additions,
        ),
        'extends_dataset_ids': [
            *current.get('extends_dataset_ids', []), current.get('dataset_id')],
    }


def carry_over_inputs(domain):
    """Copy of the user's inputs for a dataset which got another XML.

    The chosen groups and legs of the Steuervorschau are positions in lists
    built from the old files; in the new ones they may mean other options.
    """
    carried = copy.deepcopy(domain)
    for field in ('groups', 'legs'):
        carried.get('preview', {}).pop(field, None)
    return carried


# ── Compute cache protocol ───────────────────────────────────────────────────

def build_input_key(dataset_id, csv_digest, fx_margin_correction_enabled,
                    dba_wht_beta_enabled, anlage_so_overrides,
                    no_invstg_overrides=None):
    """Key over every parameter that reaches extraction/calculate_tax()."""
    parts = [
        f"schema={SCHEMA_VERSION}",
        f"dataset={dataset_id}",
        f"csv={csv_digest or ''}",
        f"fx_margin={bool(fx_margin_correction_enabled)}",
        f"dba_beta={bool(dba_wht_beta_enabled)}",
        "so=" + ",".join(sorted(anlage_so_overrides or [])),
        "nv=" + ",".join(sorted(no_invstg_overrides or [])),
    ]
    return hashlib.sha256("|".join(parts).encode('utf-8')).hexdigest()


def should_commit_snapshot(requested_key, requested_generation,
                           computed_key, computed_generation,
                           schema_version=SCHEMA_VERSION):
    """Atomic-commit guard against fast reruns.

    A compute run may only commit its result if the request it served is
    still the current one (same key AND same generation) and the code schema
    has not changed underneath it. A stale run must never overwrite a newer
    request's snapshot.
    """
    if schema_version != SCHEMA_VERSION:
        return False
    if computed_key != requested_key:
        return False
    if computed_generation != requested_generation:
        return False
    return True


def snapshot_is_current(snapshot, requested_key):
    """Whether a stored snapshot may be rendered for the requested key."""
    if not snapshot:
        return False
    if snapshot.get('status') != 'ok':
        return False
    if snapshot.get('schema_version') != SCHEMA_VERSION:
        return False
    return snapshot.get('input_key') == requested_key


# ── Toggle inventory ─────────────────────────────────────────────────────────
# All six tax-relevant options. 'compute' toggles are part of the input_key
# (they change calculate_tax()); 'view' toggles only change the view key.
# 'setting' is the name in the settings file; renaming it breaks files of users.
TOGGLE_INVENTORY = (
    {'key': 'zufluss', 'setting': 'zuflussprinzip',
     'label': 'Zuflussprinzip', 'scope': 'view',
     'default': True,
     'visible_when': 'cross_year_details or prior_zufluss_details'},
    {'key': 'invstg', 'setting': 'invstg_klassifizierung',
     'label': 'InvStG/KAP-INV', 'scope': 'view',
     'default': True, 'visible_when': 'etf_data'},
    {'key': 'tageskurs', 'setting': 'tageskurs_methode',
     'label': 'Tageskurs-Methode', 'scope': 'view',
     'default': True, 'visible_when': 'abs(fx_correction_total) > 0.01'},
    {'key': 'fx_margin', 'setting': 'fx_saldo_korrektur',
     'label': 'FX-Saldo-Korrektur', 'scope': 'compute',
     'default': True, 'visible_when': 'fx_results'},
    {'key': 'dba_beta', 'setting': 'dba_quellensteuer_beta',
     'label': 'DBA-QSt-Beta', 'scope': 'compute',
     'default': False, 'visible_when': 'always (Expander)'},
    {'key': 'variante_b', 'setting': 'de_kest_variante_b',
     'label': 'DE-KESt Variante B', 'scope': 'view',
     'default': False, 'visible_when': 'abs(zeile_7_pre_override) > 0.01'},
)


def default_toggles():
    return {t['key']: t['default'] for t in TOGGLE_INVENTORY}


def build_view_key(input_key, toggles, etf_overrides, confirmed_isins):
    """Key over the full view-relevant domain state.

    Every domain input that changes displayed or exported values must change
    this key: display toggles, Variante B, confirmed fund classifications.
    (Anlage-SO overrides and compute toggles are already in the input_key.)
    Exports are cached against this key so a fund confirmation can never
    serve a stale XLSX/TXT.
    """
    toggle_part = ",".join(
        f"{t['key']}={bool((toggles or {}).get(t['key'], t['default']))}"
        for t in TOGGLE_INVENTORY if t['scope'] == 'view'
    )
    override_part = ",".join(
        f"{isin}={tfs:.4f}" for isin, tfs in sorted((etf_overrides or {}).items())
    )
    confirmed_part = ",".join(sorted(confirmed_isins or []))
    parts = [
        f"view_schema={VIEW_SCHEMA_VERSION}",
        f"input={input_key}",
        toggle_part,
        f"overrides={override_part}",
        f"confirmed={confirmed_part}",
    ]
    return hashlib.sha256("|".join(parts).encode('utf-8')).hexdigest()


# ── Toggle availability (from the raw report, pre-override) ──────────────────

def toggle_availability(report):
    """Which toggles the sidebar shows, derived from the raw compute snapshot.

    Variante-B availability MUST come from the pre-override Zeile 7 — the
    active toggle zeroes Zeile 7 in the final dict, so deriving visibility
    from the view model would hide the enabled toggle.
    """
    audit = report.get('audit', {}) or {}
    details = audit.get('stillhalter_details', []) or []
    kap_inv = report.get('kap_inv', {}) or {}
    return {
        # Vorjahres-Prämien in Andienungen ODER Glattstellungen: Ein nicht
        # verfügbarer Toggle wirkt als aus (effective_toggles), und aus
        # nimmt die Glattstellungs-Korrektur zurück. Ohne die zweite
        # Bedingung änderte sich der Standardwert für jedes Konto, das nur
        # Glattstellungen von Vorjahres-Shorts hat.
        'zufluss': (any(d.get('is_cross_year') for d in details)
                    or bool(audit.get('prior_zufluss_details'))),
        'invstg': bool(kap_inv.get('etf_by_isin')),
        'tageskurs': abs(report.get('fx_correction_total', 0)) > 0.01,
        'fx_margin': bool(report.get('fx_results')),
        'dba_beta': True,
        'variante_b': abs(report.get(
            'zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur', 0
        )) > 0.01,
    }


def effective_toggles(toggles, availability):
    """Toggles as they actually apply: an unavailable toggle acts as its
    neutral state (off), mirroring the old GUI where hidden checkboxes never
    contributed adjustments."""
    toggles = dict(toggles or {})
    result = {}
    for t in TOGGLE_INVENTORY:
        wanted = bool(toggles.get(t['key'], t['default']))
        result[t['key']] = wanted and availability.get(t['key'], True)
    # compute toggles pass through unchanged (they were already applied in
    # calculate_tax); availability only gates their sidebar visibility.
    result['fx_margin'] = bool(toggles.get('fx_margin', True))
    result['dba_beta'] = bool(toggles.get('dba_beta', False))
    return result


# ── ETF classification overrides (pure) ──────────────────────────────────────

TFS_TO_CLASSIFICATION = {
    0.30: 'aktienfonds',
    0.15: 'mischfonds',
    0.60: 'immobilienfonds',
    0.80: 'auslands_immobilienfonds',
    0.0: 'sonstiger_fonds',
}


def confirm_funds(report, etf_overrides):
    """Der Report, als stünden die bestätigten Fonds im Katalog.

    ``etf_overrides``: {isin: Teilfreistellungssatz}, nur Bestätigungen. Je
    Konto VOR dem Zusammenführen anwenden, weil die anrechenbare Quellensteuer
    je Konto begrenzt wird. Der übergebene Report bleibt unverändert.
    """
    unknown = report['kap_inv']['etf_unknown_isins']
    confirmed = {isin: tfs for isin, tfs in etf_overrides.items() if isin in unknown}
    if not confirmed:
        return report
    report = {**report, **copy.deepcopy(
        {key: report[key] for key in ('kap_inv', 'fx_correction_kap_inv_by_isin')})}
    kap_inv = report['kap_inv']
    kap_inv['etf_unknown_isins'] = [i for i in unknown if i not in confirmed]
    for isin, tfs in confirmed.items():
        confirmation = {'tfs_rate': tfs, 'classification_confirmed': True,
                        'classification': TFS_TO_CLASSIFICATION[tfs]}
        fund = kap_inv['etf_by_isin'][isin]
        fund.update(confirmation)
        # Unbestätigt zählt ein Fonds mit null, auch bei 0 % Teilfreistellung.
        for part in ('gain', 'loss', 'div'):
            fund[f'{part}_taxable'] = fund[part] * (1 - tfs)
            kap_inv['etf_net_taxable_eur'] += fund[f'{part}_taxable']
        tageskurs = report['fx_correction_kap_inv_by_isin'].get(isin)
        if tageskurs:
            tageskurs.update(confirmation,
                             taxable_delta=tageskurs['raw_delta'] * (1 - tfs))
            report['fx_correction_kap_inv_taxable'] += tageskurs['taxable_delta']
    wht = calculate_tax_report.calculate_kap_inv_wht_for_mode(
        kap_inv['etf_by_isin'], dba_wht_beta_enabled=report['dba_wht_beta_enabled'])
    kap_inv.update(etf_wht_anrechenbar_eur=wht['creditable_tax_eur'],
                   wht_events=wht['events'], wht_review_items=wht['review_items'])
    report['zeile_41_withholding_tax_eur'] = (
        report['withholding_tax_eur'] + wht['creditable_tax_eur'])
    return report


# ── Final values (toggle-adjusted, Single Source of Truth) ───────────────────

def partnership_included_total(item, include_tageskurs=False):
    """Topf-2-Beitrag (Zeile 19) einer US-Personengesellschaft."""
    return (
        float(item.get('observed_trade_pnl_eur') or 0.0)
        + (float(item.get('observed_tageskurs_delta_eur') or 0.0)
           if include_tageskurs else 0.0)
        + float(item.get('observed_distributions_eur') or 0.0)
        + float(item.get('observed_other_cash_eur') or 0.0)
    )


def partnership_included_loss(item, include_tageskurs=False):
    """Verlustbeitrag (Zeile 22, positiver Betrag) einer US-Personengesellschaft."""
    if 'observed_trade_loss_eur' in item:
        signed_loss = float(item.get('observed_trade_loss_eur') or 0.0)
    else:
        signed_loss = min(0.0, float(item.get('observed_trade_pnl_eur') or 0.0))
    if include_tageskurs:
        signed_loss += float(item.get('observed_tageskurs_loss_adj_eur') or 0.0)
    return abs(min(0.0, signed_loss))


def build_partnership_summary(report, include_tageskurs=False):
    """Single source of truth for partnership display & exports (UI/TXT/XLSX)."""
    items = report.get('partnership_tax_items', {}) or {}
    summary = {}
    for isin, item in sorted(items.items()):
        raw_wht = float(item.get('observed_withholding_tax_eur') or 0.0)
        wht_reported = calculate_tax_report.get_withholding_tax_for_reporting(
            raw_wht
        )
        summary[isin] = {
            'isin': isin,
            'ticker': item.get('ticker', isin),
            'name': item.get('name', ''),
            'trade_pnl': float(item.get('observed_trade_pnl_eur') or 0.0),
            'trade_gain': float(item.get('observed_trade_gain_eur') or 0.0),
            'trade_loss': float(item.get('observed_trade_loss_eur') or 0.0),
            'tageskurs_delta': float(
                item.get('observed_tageskurs_delta_eur') or 0.0
            ),
            'tageskurs_active': bool(include_tageskurs),
            'distributions': float(item.get('observed_distributions_eur') or 0.0),
            'other_cash': float(item.get('observed_other_cash_eur') or 0.0),
            'included_total': partnership_included_total(
                item, include_tageskurs=include_tageskurs
            ),
            'zeile_22_loss': partnership_included_loss(
                item, include_tageskurs=include_tageskurs
            ),
            'wht_observed_raw': raw_wht,
            'wht_reported': wht_reported,
            'observed_transactions': int(item.get('observed_transactions') or 0),
        }
    return summary


def build_final_values(report, toggles):
    """Die angezeigten Endwerte: sechs Bausteine, alle Zeilen daraus abgeleitet.

    ``toggles`` sind die wirksamen Ansichtsschalter (effective_toggles).
    """
    zufluss_on, invstg_on, tageskurs_on = (
        bool(toggles.get(key)) for key in ('zufluss', 'invstg', 'tageskurs'))
    kap_inv, audit = report['kap_inv'], report['audit']

    # Zuflussprinzip (BMF Rn. 25, 33): Vorjahres-Prämien gehören ins
    # Verkaufsjahr. Der Core lässt die Prämie angedienter Vorjahres-Shorts in
    # Topf 2 (hier bei aktivem Toggle abgezogen) und zieht die Prämie im
    # Steuerjahr glattgestellter Vorjahres-Shorts schon ab, wenn sie positiv
    # ist (hier bei inaktivem Toggle zurückgegeben). Aus heißt damit
    # einheitlich: Vorjahres-Prämien bleiben im Steuerjahr.
    zufluss_shift = (
        -audit['cross_year_premium_eur'] if zufluss_on
        else max(audit['prior_zufluss_correction_eur'], 0))

    stocks_gain, stocks_loss = report['stocks_gain_eur'], report['stocks_loss_eur']
    dividends, interest = report['dividends_eur'], report['interest_eur']
    options_gain = report['options_gain_eur'] + zufluss_shift
    options_loss = report['options_loss_eur']
    stock_pools = ['Topf1']
    if not invstg_on:  # Fonds zählen wie Aktien, vor Teilfreistellung.
        stocks_gain += kap_inv['etf_gain_raw_eur']
        stocks_loss += kap_inv['etf_loss_raw_eur']
        dividends += kap_inv['etf_dividends_raw_eur']
        stock_pools.append('KAP-INV')

    # Tageskurs-Korrektur (§20 Abs. 4 S. 1 EStG).
    kapinv_corr_raw = kapinv_corr = 0
    if tageskurs_on:
        gain_adj, loss_adj = report['fx_corr_gain_adj'], report['fx_corr_loss_adj']
        stocks_gain += sum(gain_adj.get(pool, 0) for pool in stock_pools)
        stocks_loss += sum(loss_adj.get(pool, 0) for pool in stock_pools)
        options_gain += gain_adj.get('Topf2', 0)
        options_loss += loss_adj.get('Topf2', 0)
        kapinv_corr_raw = report['fx_correction_by_topf'].get('KAP-INV', 0)
        kapinv_corr = report['fx_correction_kap_inv_taxable']

    zeile_7 = report['zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur']
    zeile_37 = report['zeile_37_kapitalertragsteuer_eur']
    zeile_38 = report['zeile_38_solidaritaetszuschlag_eur']
    # Ohne InvStG gibt es keine Teilfreistellung: volle Fonds-Quellensteuer.
    quellensteuer = (
        report['zeile_41_withholding_tax_eur'] if invstg_on
        else report['withholding_tax_eur'] + kap_inv['etf_wht_eur'])
    if toggles.get('variante_b') and abs(zeile_7) > 0.01:
        # Deutsche Dividenden und KESt in Zeile 19 und 41 statt 7, 37 und 38.
        dividends += zeile_7
        quellensteuer += zeile_37 + zeile_38
        zeile_7 = zeile_37 = zeile_38 = 0

    topf_1 = stocks_gain + stocks_loss
    topf_2 = dividends + interest + options_gain + options_loss

    # Rückkauf und Barausgleich verkaufter Optionen stehen getrennt von der
    # Prämie in Zeile 22 (calculate_tax_report._short_closings). Erst nach dem
    # Saldo: Das Netto bleibt auch in der letzten Stelle gleich.
    short_close_gross = sum(
        closing['gross_tageskurs_eur' if tageskurs_on else 'gross_eur']
        for closing in audit['short_closings'])
    options_gain += short_close_gross
    options_loss -= short_close_gross
    return {
        'stocks_gain': stocks_gain,
        'stocks_loss': stocks_loss,
        'dividends': dividends,
        'interest': interest,
        'options_gain': options_gain,
        'options_loss': options_loss,
        'topf_1': topf_1,
        'topf_2': topf_2,
        'zeile_7': zeile_7,
        'zeile_19': topf_1 + topf_2,
        'zeile_20': stocks_gain,
        'zeile_22': 0 - options_loss,  # nicht -x: Null bliebe sonst -0,00
        'zeile_23': 0 - stocks_loss,
        'zeile_37': zeile_37,
        'zeile_38': zeile_38,
        'quellensteuer': quellensteuer,
        'etf_net_taxable': (
            kap_inv['etf_net_taxable_eur'] + kapinv_corr if invstg_on else 0),
        'etf_wht': kap_inv['etf_wht_anrechenbar_eur'] if invstg_on else 0,
        'tageskurs_kapinv_corr_raw': kapinv_corr_raw,
        'tageskurs_kapinv_corr': kapinv_corr,
        'zufluss_shift': zufluss_shift,
        'short_close_gross': short_close_gross,
        # Bei ausgeschaltetem Zuflussprinzip im Steuerjahr verbleibende
        # Vorjahres-Prämien (Andienungen und Glattstellungen), für Exporte.
        'zufluss_prior_premium_kept': (
            0 if zufluss_on else audit['cross_year_premium_eur'] + zufluss_shift),
        'fx_incomplete': bool(report['fx_unresolved']),
    }


# ── Notices (single inventory for badge, overview, Prüffälle, export) ────────

NOTICE_CLASSES = ('prueffall', 'transparenz', 'fehler')


# Schreibweise aller Beträge in Hinweisen (Definition im Kern, weil auch dessen
# KAP-INV-Warnungen in die Oberfläche laufen).
fmt_de = calculate_tax_report.fmt_de


def _notice(notice_id, cls, severity, title, body, target, count=1,
            data=None):
    return {
        'id': notice_id,
        'class': cls,
        'severity': severity,
        'title': title,
        'body': body,
        'target': target,
        'count': count,
        'data': data if data is not None else [],
    }


ZUFLUSS_OFF_PREVIEW_CAUTION = (
    "Zuflussprinzip ausgeschaltet: Für offene Shorts aus Vorjahren rechnet "
    "der Vergleich beim Schließen nur den Rückkaufpreis. Mit "
    "ausgeschaltetem Zuflussprinzip käme ihre Prämie im Jahr der "
    "Glattstellung hinzu; sie ist im Vergleich nicht enthalten."
)


def _prior_year_open_shorts(report):
    """Am Exportende offene Shorts aus Vorjahres-Verkäufen (eigenes Konto).

    Übertragene Shorts zählen nicht: Ihre Korrektur hängt nicht am
    Zufluss-Schalter.
    """
    year = str(report.get('tax_year') or '')
    lots = (report.get('audit', {}) or {}).get('open_short_lots', []) or []
    return [lot for lot in lots
            if year and not lot.get('transferred') and lot.get('date')
            and str(lot['date'])[:4] < year]


def _zufluss_off_notice(report, ctx):
    """Transparenz, wenn das Zuflussprinzip bewusst ausgeschaltet ist.

    Aus lässt Vorjahres-Prämien angedienter und glattgestellter Shorts im
    Steuerjahr. Das ist eine Vergleichsrechnung für eine Vorjahreserklärung
    ohne diese Prämien, kein Wahlrecht; sonst wären sie doppelt erfasst.
    Nicht erfasst ist die Strike-Basis aus Andienungen früherer Jahre
    (cross_year_put_corrections, Puts und Calls): Sie wirkt zeilenweise auf
    die Schließung (Topf 1 oder KAP-INV) und bleibt deshalb unabhängig vom Schalter; der
    Hinweis nennt ihre Anzahl.
    """
    if ctx.get('zufluss_on', True):
        return None
    audit = report.get('audit', {}) or {}
    cross = [d for d in audit.get('stillhalter_details', []) or []
             if d.get('is_cross_year')]
    prior = audit.get('prior_zufluss_details', []) or []
    if not (cross or prior):
        return None
    parts = []
    if prior:
        parts.append(
            f"{len(prior)} Position(en) aus Glattstellungen mit "
            f"{fmt_de(audit.get('prior_zufluss_correction_eur', 0))} EUR")
    if cross:
        parts.append(
            f"{len(cross)} Andienung(en) mit "
            f"{fmt_de(audit.get('cross_year_premium_eur', 0))} EUR")
    body = (
        "Vergleichsrechnung: Prämien aus Optionsverkäufen früherer Jahre "
        "bleiben im Steuerjahr (" + " und ".join(parts) + "). Nach BMF "
        "Rn. 25 und 33 ist eine Stillhalterprämie bei Vereinnahmung zu "
        "erfassen, also im Jahr des Verkaufs (§ 11 Abs. 1 EStG); die "
        "Einstellung ist kein Wahlrecht bei der Zuordnung. Sie zeigt das "
        "Ergebnis für den Fall, dass diese Prämien in der Erklärung des "
        "Verkaufsjahres nicht angesetzt wurden. Fehlen sie dort, kann eine "
        "Pflicht bestehen, jene Erklärung zu berichtigen (§ 153 Abs. 1 AO); "
        "wurden sie dort angesetzt, sind sie hier doppelt erfasst. Prämien "
        "von Shorts, die im Steuerjahr verkauft wurden, zählen weiter im "
        "Steuerjahr; für das Folgejahr gilt deshalb wieder das "
        "Zuflussprinzip.")
    put_lots = audit.get('cross_year_put_corrections', []) or []
    if put_lots:
        # Nur die Anzahl: correction_eur steht zum Kurs des Aktienverkaufs,
        # vor Tageskurs-Korrektur, und trifft auch Fondsanteile (KAP-INV).
        body += (
            f" Nicht enthalten: Bei {len(put_lots)} geschlossenen Position(en) "
            "aus Andienungen früherer Jahre (Aktien oder Fondsanteile) bleibt "
            "die Kostenbasis auf Strike korrigiert. Wurde diese Prämie "
            "auch im Verkaufsjahr nicht angesetzt, fehlt sie in dieser "
            "Rechnung.")
    still_open = _prior_year_open_shorts(report)
    if still_open:
        body += (
            f" {len(still_open)} Short-Position(en) aus Vorjahren sind am "
            "Exportende noch offen. Ihre Prämie fehlt auch im Folgejahr, wenn "
            "sie dort mit Zuflussprinzip glattgestellt werden.")
    return _notice(
        'zufluss_off', 'transparenz', 'normal',
        'Zuflussprinzip ausgeschaltet', body,
        'rechenwege', len(cross) + len(prior), [*prior, *cross],
    )


def _cash_settlement_notice(report, ctx, kap_zeile):
    """Prüffall: Barausgleich in einem Jahr, dessen Vordruck für Verluste aus
    Termingeschäften eine eigene, nicht abgebildete Zeile hatte."""
    year = report['tax_year']
    settlements = [c for c in report['audit']['short_closings']
                   if c['kind'] == 'barausgleich']
    if not settlements or not (  # Verluste ab 2021: § 20 Abs. 6 S. 5 EStG a. F.
            2021 <= year < calculate_tax_report.SHORT_CLOSE_GROSS_FROM['barausgleich']):
        return None
    field = ('payment_tageskurs_eur' if ctx.get('tageskurs_on', True)
             else 'payment_eur')
    symbols = ', '.join(f"{c['symbol']} ({c['date']})" for c in settlements)
    return _notice(
        'cash_settlement_old_form', 'prueffall', 'normal',
        'Barausgleich: eigene Zeile im Vordruck 2021 bis 2024',
        f"Bei {len(settlements)} Schließung(en) verkaufter Optionen wurde ein "
        f"Barausgleich gezahlt: {symbols}, zusammen "
        f"{fmt_de(sum(c[field] for c in settlements))} EUR. Der Vordruck "
        f"{year} hatte für Verluste aus Termingeschäften die eigene Zeile 24, "
        f"getrennt von Zeile {kap_zeile[19]}. Die App bildet diese Zeile nicht "
        f"ab und zieht den Barausgleich in Zeile {kap_zeile[19]} ab. Dasselbe "
        "gilt für Verluste aus gekauften Optionen und Futures. Bitte die "
        "Aufteilung für dieses Steuerjahr prüfen.",
        'kap', len(settlements), settlements,
    )


def _prior_openings_notice(openings, ctx, kap_zeile):
    """Prüffall: Vorjahres-Shorts nur über die Closed Lots belegt.

    Zuordnung und Prämie in Handelswährung sind belegt. Offen bleibt, ob die
    Prämie im Eröffnungsjahr wirklich erklärt wurde, und bei fehlendem Kurs
    der EUR-Betrag. Sind Tageskurs-Methode und Zuflussprinzip beide an oder
    beide aus, wirkt der Eröffnungskurs nicht auf Zeile 19
    (_reconstruct_prior_openings im Core).
    """
    years = ', '.join(sorted({o['open_date'][:4] for o in openings}))
    total = (f"{fmt_de(sum(o['premium_eur'] for o in openings))} EUR (umgerechnet "
             "zum Kurs des Verkaufstags)")
    zufluss_on = ctx.get('zufluss_on', True)
    body = (
        f"{len(openings)} im Steuerjahr geschlossene Short-Position(en) wurden "
        f"laut Closed Lots schon früher eröffnet ({years}); ihr Verkauf steht "
        "in keinem hochgeladenen XML. ")
    if zufluss_on:
        body += (
            f"Ihre Prämien von zusammen {total} gehören ins Jahr des "
            "Verkaufs (BMF Rn. 25, 33) und sind hier herausgerechnet. Das setzt "
            "voraus, dass sie in der Steuererklärung des Verkaufsjahres "
            "enthalten sind. Bitte prüfen.")
    else:
        body += (
            f"Bei ausgeschaltetem Zuflussprinzip bleiben ihre Prämien von "
            f"zusammen {total} im Steuerjahr.")

    def affects_line_19(opening):
        # Rückkauf und Verfall: Prämienabzug und Tageskurs-Korrektur nutzen
        # denselben Kurs und heben sich auf; sind beide aus, kommt er gar
        # nicht vor. Andienung: Die Prämie steht zu diesem Kurs in Topf 2 und
        # wird mit Zuflussprinzip zum selben Kurs wieder abgezogen.
        if opening.get('assigned'):
            return not zufluss_on
        return zufluss_on != ctx.get('tageskurs_on', True)

    guessed = [o for o in openings if o['fx_source'] == 'substitute']
    if guessed:
        days = sorted({o['fx_day'] for o in guessed})
        date = calculate_tax_report.format_german_date
        body += (
            f" Bei {len(guessed)} Position(en) fehlt der Wechselkurs des "
            "Verkaufstags. Angesetzt ist der nächstliegende verfügbare Kurs ("
            + (date(days[0]) if len(days) == 1
               else f"{date(days[0])} bis {date(days[-1])}")
            + "), der EUR-Betrag ihrer Prämien ist also geschätzt. "
            + (f"Das wirkt auf Zeile {kap_zeile[19]}." if any(map(affects_line_19, guessed)) else
               f"Auf Zeile {kap_zeile[19]} wirkt dieser Kurs bei den gewählten Einstellungen "
               "nicht" + (f", auf Zeile {kap_zeile[22]} kann er sich leicht auswirken."
                          if zufluss_on else ".")))
    elif any(o['fx_source'] == 'ecb' for o in openings):
        body += (" USD-Prämien sind zum EZB-Referenzkurs des Verkaufstags "
                 "umgerechnet, soweit der Export keinen Kurs enthält.")
    body += (
        " Mit dem Vorjahres-XML wird die Rechnung genauer: Nur damit erkennt "
        "der Rechner auch Aktien und Fondsanteile aus Andienungen früherer "
        "Jahre, deren Prämie sonst noch im Verkaufsergebnis steckt.")
    return _notice(
        'prior_openings_from_lots', 'prueffall', 'normal',
        'Vorjahres-Shorts ohne Vorjahres-XML zugeordnet', body,
        'prueffaelle', len(openings), openings,
    )


def _option_transfer_notices(report, audit):
    """Hinweise zu Optionsüberträgen zwischen Konten (Sektion Transfers).

    Gezeigt werden Überträge des Steuerjahres und Glattstellungen
    übertragener Shorts im Steuerjahr. Ein Long-Übertrag aus einem Vorjahr
    ändert nichts: IBKR führt die Kaufkosten fort.
    """
    year = str(report.get('tax_year') or '')
    transfers = [t for t in audit.get('option_transfers_in', []) or []
                 if (t.get('transfer_date') or '')[:4] == year]
    corrections = audit.get('transfer_zufluss_details', []) or []
    assignments = audit.get('option_transfer_assignments', []) or []
    if not (transfers or corrections or assignments):
        return []
    notices = []
    shorts = [t for t in transfers if t.get('side') == 'short']
    if transfers or corrections:
        sources = sorted({t.get('from_account') or '?' for t in transfers}
                         | {c.get('from_account') or '?' for c in corrections})
        parts = []
        if transfers:
            parts.append(
                f"{len(transfers)} Optionsposition(en) im Steuerjahr von "
                f"{', '.join(sources)} übertragen, davon {len(shorts)} Short. "
                "IBKR führt die Kostenbasis fort, bei Long-Positionen bleibt "
                "das Ergebnis damit unverändert.")
        if shorts or corrections:
            parts.append(
                "Bei einem übertragenen Short ist die Prämie beim abgebenden "
                "Konto zugeflossen und im Verkaufsjahr zu versteuern, im "
                "Ergebnis jenes Kontos. Ein Rückkauf hier enthält sie im "
                "Ergebnis noch einmal; der Rechner zieht sie ab, es zählt nur "
                "der Rückkaufpreis. Das setzt voraus, dass beide Konten "
                "derselben steuerpflichtigen Person gehören.")
        if corrections:
            total = sum(float(c.get('premium_eur') or 0) for c in corrections)
            parts.append(f"Im Steuerjahr {len(corrections)} Glattstellung(en) "
                         f"übertragener Shorts, {fmt_de(total)} EUR Prämie "
                         "herausgerechnet.")
        notices.append(_notice(
            'option_transfers', 'transparenz', 'normal',
            'Optionsüberträge zwischen Konten', ' '.join(parts),
            'rechenwege', len(transfers) or len(corrections),
            transfers or corrections,
        ))

    # Prämie im Steuerjahr beim abgebenden Konto zugeflossen, dessen Export
    # aber nicht in der Berechnung: dieser Zufluss fehlt in Zeile 19.
    uploaded = set(audit.get('account_ids', []) or [])
    missing = [t for t in shorts
               if (t.get('from_account') or '') not in uploaded
               and (t.get('open_date') or '')[:4] == year]
    if missing:
        absent = sorted({t.get('from_account') or '?' for t in missing})
        unproven = sum(1 for t in missing if t.get('open_estimated'))
        notices.append(_notice(
            'option_transfer_source_missing', 'prueffall', 'normal',
            'Prämien beim abgebenden Konto nicht berechnet',
            f"{len(missing)} übertragene Short-Position(en) wurden {year} bei "
            f"{', '.join(absent)} eröffnet"
            + (f" (bei {unproven} ist der Eröffnungstag nicht belegt, angesetzt "
               "ist der Übertragstag)" if unproven else "")
            + f". Ihre Prämien sind dort zugeflossen und gehören in die Steuer "
            f"{year}, sind in dieser Berechnung aber nicht enthalten, auch nicht "
            "in der Steuervorschau. Lösung: den Export des abgebenden Kontos mit "
            "hochladen. Liegt das abgebende Depot außerhalb von IBKR, ergeben "
            "sich die Prämien aus dessen Unterlagen.",
            'prueffaelle', len(missing), missing,
        ))

    # Geschätzt heißt: Übertragstag und dessen Kurs statt Eröffnung. Das
    # wirkt nur auf die Kaufkosten eines Longs in der Vorschau; Shorts gehen
    # dort mit Prämie 0 ein, und ihre Korrektur hängt nicht am Eröffnungskurs.
    estimated = [t for t in transfers
                 if t.get('side') == 'long' and t.get('cost_known')
                 and (t.get('open_estimated') or t.get('fx_estimated'))]
    if estimated:
        notices.append(_notice(
            'option_transfer_estimated', 'prueffall', 'normal',
            'Übertrag ohne Lot-Angaben',
            f"Für {len(estimated)} übertragene Long-Option(en) fehlen "
            "Eröffnungstag oder Tageskurs je Lot. Angesetzt sind Übertragstag "
            "und Kurs der Übertragszeile; die Kaufkosten in der Steuervorschau "
            "sind damit nur geschätzt. Lösung: die Flex Query mit der Sektion "
            "Transfers samt Lot-Angaben und Currency Rates neu exportieren.",
            'prueffaelle', len(estimated), estimated,
        ))

    # Abgezogen ist dann die Kostenbasis der Übertragszeile; die Closed-Lot-
    # Zeile bleibt mit ihrer Prämie in der Tageskurs-Korrektur.
    unmatched = [c for c in corrections if c.get('lot_unmatched')]
    if unmatched:
        notices.append(_notice(
            'option_transfer_lot_unmatched', 'prueffall', 'normal',
            'Übertragener Short: Closed Lot nicht zugeordnet',
            f"Bei {len(unmatched)} Glattstellung(en) übertragener Shorts "
            "passt keine Closed-Lot-Zeile zu Eröffnungstag und Kostenbasis "
            "des Übertrags. Abgezogen ist die Kostenbasis aus dem Übertrag. "
            "Hat IBKR einen anderen Lot geschlossen, weichen das Ergebnis und "
            "die Tageskurs-Korrektur der Glattstellung ab. Bitte die Closed "
            "Lots der Glattstellung mit dem Übertrag abgleichen.",
            'prueffaelle', len(unmatched), unmatched,
        ))

    if assignments:
        syms = ", ".join(str(a.get('symbol') or '?') for a in assignments)
        notices.append(_notice(
            'option_transfer_assigned', 'prueffall', 'kritisch',
            'Übertragene Short-Option angedient',
            f"{len(assignments)} Andienung(en) übertragener Short-Optionen: "
            f"{syms}. IBKR bucht die beim abgebenden Konto zugeflossene Prämie "
            "in das Geschäft mit dem Basiswert, beim Put in die "
            "Anschaffungskosten, beim Call in den Veräußerungserlös. Das "
            "Ergebnis des Basiswerts kann sie damit noch einmal enthalten; bei "
            "übertragenen Shorts trennt der Rechner sie nicht verlässlich "
            "heraus. Bitte das Ergebnis des Basiswerts prüfen.",
            'prueffaelle', len(assignments), assignments,
        ))
    return notices


def _transferred_assignment_notice(audit, kap_zeile):
    """Prüffall: verkaufte Aktien aus der Put-Andienung eines anderen Kontos.

    Nur gemeldet, nicht korrigiert (calculate_tax_report.
    _transferred_assignment_sales).
    """
    sales = audit.get('transferred_assignment_sales', []) or []
    if not sales:
        return None

    def listed(field):
        return ", ".join(sorted({str(s.get(field) or '?') for s in sales}))

    premiums = Counter()
    unknown = 0
    for sale in sales:
        if sale.get('premium_raw') is None:
            unknown += 1
        else:
            premiums[sale.get('currency') or '?'] += sale['premium_raw']
    amount = ""
    if premiums:
        amount = ", zusammen rund " + " und ".join(
            f"{fmt_de(value)} {currency}"
            for currency, value in sorted(premiums.items()))
    if unknown:
        amount += (f" (bei {unknown} Position(en) lässt sich der Betrag nicht "
                   "bestimmen)")
    return _notice(
        'transferred_assigned_stock', 'prueffall', 'kritisch',
        'Übertragene Aktien aus Put-Andienung verkauft',
        f"{len(sales)} Verkaufsposition(en) ({listed('symbol')}) im Konto "
        f"{listed('account_id')} stammen aus einer Put-Andienung im Konto "
        f"{listed('from_account')}, offenbar nach einem Depotübertrag. IBKR "
        "führt die Kostenbasis fort, die um die Optionsprämie gemindert ist. "
        "Die Prämie gehört beim abgebenden Konto als Stillhalterprämie in das "
        "Jahr des Optionsverkaufs und steckt im Veräußerungsergebnis noch "
        f"einmal{amount}. Der Rechner korrigiert das nicht automatisch. Bitte "
        "die Andienung mit dem Verkauf abgleichen und das Ergebnis "
        "gegebenenfalls um die Prämie in EUR mindern: mit Tageskurs-Methode zum "
        "Kurs des Andienungstags, sonst zum Kurs des Verkaufs. Bei Aktien "
        f"betrifft das Zeile {kap_zeile[19]} und Zeile {kap_zeile[20]} oder "
        f"{kap_zeile[23]}, bei Fonds die "
        "Veräußerungswerte der Anlage KAP-INV vor Teilfreistellung.",
        'prueffaelle', len(sales), sales,
    )


def fx_review_note(report):
    """Gemeinsame Erklaerung fuer FX-Sektion, Prueffaelle und Exporte."""
    issues = report.get('fx_unresolved') or []
    if not issues:
        return ''
    kap_zeile = calculate_tax_report.kap_zeilen(report.get('tax_year'))
    parts = [
        "Vorläufige Teilberechnung – FX ungeklärt. Die übrigen Bereiche wurden "
        "berechnet. Die gesamte FX-Sektion der unten genannten Konten ist "
        f"nicht in den Summen enthalten. Topf 2, Zeile {kap_zeile[19]} und "
        f"Zeile {kap_zeile[22]} sind "
        "deshalb vorläufig: Vor Übernahme in die Steuererklärung muss das "
        "fehlende FX-Ergebnis gesondert ermittelt und berücksichtigt werden. "
        "Nicht ermittelt bedeutet nicht null. Es kann ein Gewinn oder Verlust "
        "fehlen. FX-Werte anderer Konten bleiben enthalten.",
        '\n'.join(
            f"Konto {item.get('account_id') or '?'}: Kontobasiswährung "
            f"{item['base_currency']}, Steuerjahr {item['tax_year']}"
            + (f"; {item['row_count']} FX-Buchungen von IBKR aus Dollar-Sicht "
               f"(functionalCurrency={item['functional_currency']}, Währungen "
               f"{', '.join(item['fx_currencies']) or '?'}) nicht übernommen"
               if item.get('row_count') else '')
            + f". {_fx_ledger_problem(item)}"
            for item in issues),
        "Warum IBKRs Werte nicht passen: Der Export ist nicht zwingend "
        "fehlerhaft. IBKR misst Währungsgewinne und "
        "-verluste bei diesen Konten in US-Dollar. Für die deutsche Steuer "
        "zählt das Ergebnis auf das Fremdwährungsguthaben in Euro "
        "(BMF-Schreiben vom 14.05.2025, Rn. 131). Eine Umrechnung der "
        "Dollar-Beträge genügt nicht, weil schon Bestände und Anschaffungen "
        "andere sind. Die App ermittelt das Ergebnis deshalb selbst aus den "
        "Kontobewegungen, wenn der Export sie vollständig enthält. Die "
        "Tageskurs-Umrechnung der Wertpapiergeschäfte ist davon getrennt und "
        "läuft weiter.",
        "Was benötigt wird: Eine Flex Query mit der Sektion Statement of Funds "
        "(alle Optionen und Felder, damit auch die Bewegungen je Währung "
        "enthalten sind), der Sektion Cash Report und unter General "
        "Configuration „Include Currency Rates?“ auf Yes. Die Exporte der "
        "Vorjahre liefern zusätzlich die Anschaffungskurse des Guthabens vom "
        "Jahresanfang.",
    ]
    return '\n\n'.join(parts)


def _fx_ledger_problem(item):
    """Ein Satz, woran die eigene Rechnung in Euro scheitert."""
    currency = item.get('problem_currency') or 'eine Währung'
    return {
        'balance': f"Für {currency} nennt der Export keinen Anfangssaldo.",
        'rate': (f"Für {currency} fehlt am {item.get('problem_day') or '?'} "
                 "ein Umrechnungskurs in Euro."),
    }.get(item.get('problem'),
          "Dem Export fehlen die Kontobewegungen je Währung (Statement of Funds).")


def _fx_ledger_notices(entries):
    """Hinweise zum selbst ermittelten Währungsergebnis (audit['fx_ledger'])."""
    if not entries:
        return []
    limit = calculate_tax_report.FX_LEDGER_REVIEW_EUR

    def label(entry):
        return f"{entry['currency']} (Konto {entry.get('account_id') or '?'})"

    notices = []
    booked = [e for e in entries if e['booked']]
    if booked:
        notices.append(_notice(
            'fx_ledger_computed', 'transparenz', 'normal',
            'Währungsergebnis selbst berechnet',
            "IBKR misst Währungsgewinne bei diesem Konto in US-Dollar. Die App "
            "hat das Ergebnis deshalb aus den Kontobewegungen in Euro ermittelt: "
            "Ein Zufluss tilgt zuerst eine Fremdwährungs-Schuld, der Rest ist "
            "eine Anschaffung zum Tageskurs. Jeder Abfluss vom Guthaben ist eine "
            "Veräußerung, auch der Kauf von Wertpapieren (BMF Rn. 131; BFH IX R "
            "11/13 zu § 23 EStG a.F.). Zuerst erworbene Beträge gelten als "
            "zuerst veräußert. Ergebnis: "
            + '; '.join(f"{label(e)} {fmt_de(e['net_eur'], signed=True)} EUR"
                        for e in booked)
            + ". Das ist in Topf 2 enthalten.",
            'kap', len(booked), booked))

    openings = [e for e in entries if e['openings'] and abs(
        e['estimated_quantity']) * e['openings'][0]['rate'] >= limit]
    if openings:
        notices.append(_notice(
            'fx_ledger_opening_estimated', 'prueffall', 'normal',
            'Anfangsbestand in Fremdwährung mit geschätztem Kurs',
            "Für einen Teil des Fremdwährungsguthabens fehlt der Export mit der "
            "Anschaffung. Dieser Teil ist mit dem Kurs am Beginn des "
            "Zeitraums angesetzt, ab dem die Kontobewegungen lückenlos "
            "vorliegen: "
            + '; '.join(
                f"{label(e)} {fmt_de(e['estimated_quantity'])} im Steuerjahr "
                "verwendet, Ergebnis daraus "
                f"{fmt_de(e['estimated_result_eur'], signed=True)} EUR"
                for e in openings)
            + ". Steuerlich zählen die tatsächlichen Anschaffungskurse. Lade "
            "die Exporte der Vorjahre dazu (mit Statement of Funds und "
            "Währungskursen), dann rechnet die App mit den echten Kursen.",
            'prueffaelle', len(openings), openings))

    gaps = [(e, gap) for e in entries for gap in e['gaps']
            if abs(gap['value_eur']) >= limit]
    if gaps:
        notices.append(_notice(
            'fx_ledger_gap', 'prueffall', 'normal',
            'Kontobewegungen und Kontostand weichen ab',
            "Die Bewegungen im Statement of Funds ergeben nicht den Kontostand, "
            "den der Export selbst nennt (Cash Report oder Saldo zu Beginn des "
            "nächsten Exports). Differenz: "
            + '; '.join(f"{label(e)} am {gap['date']} "
                        f"{fmt_de(gap['quantity'], signed=True)}"
                        for e, gap in gaps)
            + ". Vermutlich fehlt eine Bewegung oder steht doppelt im Export; "
            "ihr Währungsergebnis ist nicht enthalten. Für spätere Exporte ist "
            "die Differenz zum Kurs des Tages eingebucht. Bitte den Zeitraum "
            "neu exportieren und vergleichen.",
            'prueffaelle', len(gaps), [e for e, _gap in gaps]))

    quiet = [e for e in entries
             if not e['credit_interest']
             and max(e['gain_eur'], -e['loss_eur']) >= limit]
    if quiet:
        notices.append(_notice(
            'fx_ledger_no_interest', 'prueffall', 'normal',
            'Fremdwährungsguthaben ohne Habenzinsen',
            "Im Steuerjahr gab es keine Habenzinsen auf "
            + ', '.join(label(e) for e in quiet)
            + ". Das Währungsergebnis steht in Topf 2, weil die App das Konto "
            "als verzinslich behandelt. Bei einem unverzinslichen Guthaben "
            "wäre es ein privates Veräußerungsgeschäft (§ 23 EStG, Anlage SO, "
            "Jahresfrist; BMF Rn. 131). Bitte prüfen, welcher Fall vorliegt.",
            'prueffaelle', len(quiet), quiet))
    return notices


def fx_preview_caution(report):
    """Kurzer Vorbehalt neben der Schätzung der Steuervorschau."""
    issues = report.get('fx_unresolved') or []
    if not issues:
        return ''
    accounts = sorted({item.get('account_id') or '?' for item in issues})
    label = 'Konto' if len(accounts) == 1 else 'Konten'
    return (f"FX ungeklärt ({label} {', '.join(accounts)}): Das Fremdwährungsergebnis "
            f"ist nicht ermittelt und fehlt in dieser Schätzung. Es kann die "
            "Reststeuer erhöhen oder senken. Die Formularwerte bleiben vorläufig, "
            "Details im Bereich Prüffälle.")


# Beträge des Cash Reports im Hinweis, in dieser Reihenfolge.
_FUNDS_GAP_LABELS = (
    ('dividends', 'Dividenden und Ersatzzahlungen'),
    ('interest', 'Zinsen (Haben- und Sollzinsen saldiert)'),
    ('withholding_tax', 'Quellensteuer (auch deutsche Kapitalertragsteuer)'),
    ('transaction_tax', 'Transaktionssteuer außerhalb der Trades'),
    ('cfd_charges', 'CFD-Zinsen und -Gebühren'),
)


def _funds_section_notice(gaps, kap_zeile):
    """Prüffall: Exporte ohne Statement of Funds, mit den Summen als Beleg."""
    date = calculate_tax_report.format_german_date
    exports = []
    for gap in gaps:
        amounts = ', '.join(
            f"{name} {fmt_de(gap[key])} {gap['currency']}"
            for key, name in _FUNDS_GAP_LABELS if abs(gap[key]) >= 0.005)
        exports.append(
            f"Konto {gap['account_id'] or '?'}, {date(gap['from_date'])} bis "
            f"{date(gap['to_date'])}, "
            + (f"laut Cash Report: {amounts}" if amounts
               else "Beträge im Export nicht belegt")
            + (" (im Cash Report fehlen Felder)"
               if gap['cash_report'] == 'partial' else ""))
    # Transaktionssteuer mindert das Ergebnis des Geschäfts selbst.
    trade_lines = any(abs(gap['transaction_tax']) >= 0.005
                      or gap['cash_report'] != 'complete' for gap in gaps)
    body = (
        "Dem Export fehlen die Kontobewegungen (Sektion Statement of Funds). "
        "Nur dort stehen Dividenden, Zinsen, Quellensteuer und "
        "Transaktionssteuern einzeln, deshalb sind sie im Ergebnis nicht "
        f"enthalten. Unvollständig sind die Zeilen {kap_zeile[19]} und "
        f"{kap_zeile[41]}, bei Fonds die "
        "Anlage KAP-INV und bei deutschen Dividenden die Zeilen 7, "
        f"{kap_zeile[37]} und {kap_zeile[38]}"
        + (", durch fehlende Transaktionssteuern auch die Zeilen "
           f"{kap_zeile[20]}, {kap_zeile[22]} und {kap_zeile[23]}"
           if trade_lines else "")
        + f". Betroffen: {'; '.join(exports)}. Diese Angaben dienen nur als "
        "Beleg und sind nicht verrechnet. Lösung: in der Flex Query die "
        "Sektion Statement of Funds mit allen Optionen und Feldern aktivieren "
        "und neu exportieren.")
    return {
        **_notice('funds_section_missing', 'prueffall', 'kritisch',
                  'Dividenden, Zinsen und Quellensteuer fehlen im Export', body,
                  'kap', len(gaps), [dict(gap) for gap in gaps]),
        # Fehlende Ausschüttungen betreffen auch die Fondsseite.
        'also_targets': ('kap_inv',),
    }


def _trades_section_notice(gaps):
    """Prüffall: Exporte ohne Trades, mit dem Beleg, dass gehandelt wurde."""
    date = calculate_tax_report.format_german_date
    exports = []
    for gap in gaps:
        evidence = []
        if gap['bookings']:
            evidence.append(
                f"{gap['bookings']} "
                f"{'Handelsbuchung' if gap['bookings'] == 1 else 'Handelsbuchungen'} "
                "im Statement of Funds")
        if gap['instruments']:
            evidence.append(
                f"{gap['instruments']} "
                f"{'Instrument' if gap['instruments'] == 1 else 'Instrumente'} "
                "mit realisiertem Ergebnis in der Performance-Übersicht")
        exports.append(
            f"Konto {gap['account_id'] or '?'}, {date(gap['from_date'])} bis "
            f"{date(gap['to_date'])}: {' und '.join(evidence)}")
    body = (
        "Der Export enthält keine ausgeführten Trades, obwohl im Zeitraum "
        "gehandelt wurde. Stillhalterprämien und Ergebnisse aus Aktien, "
        "Fonds, Anleihen, Optionen und anderen Derivaten können deshalb "
        "fehlen. Was die App ersatzweise aus der Performance-Übersicht "
        "nimmt, ist unvollständig und kann falsch sein. Die Anlagen KAP, "
        "KAP-INV und SO sind nicht belastbar. Betroffen: "
        f"{'; '.join(exports)}. Lösung: in der Flex Query die Sektion Trades "
        "mit allen Feldern und bei Levels of Detail Executions und Closed "
        "Lots aktivieren und neu exportieren.")
    return {
        **_notice('trades_section_missing', 'prueffall', 'kritisch',
                  'Trades fehlen im Export', body,
                  'kap', len(gaps), [dict(gap) for gap in gaps]),
        'also_targets': ('kap_inv', 'anlage_so'),
    }


def notice_affects(notice, page_id):
    """Betrifft der Hinweis diesen Bereich (Hauptziel oder weiteres Ziel)?"""
    return page_id in (notice.get('target'), *notice.get('also_targets', ()))


def collect_notices(report, context=None):
    """The complete notice inventory derived from a compute snapshot.

    ``context`` carries input diagnostics the report does not know about:
    {'accounts_skipped': [...], 'dropped_duplicates': [...],
     'csv_disabled_multi_account': bool,
     'kap_inv_form': {...} or None, 'wht_review_items': [...],
     'dba_beta_enabled': bool, 'invstg_on': bool, 'tageskurs_on': bool,
     'zufluss_on': bool, 'plausibility_mismatch': bool}

    Classes: 'prueffall' (action needed, severity 'kritisch'|'normal'),
    'transparenz' (information only), 'fehler' (hard errors are raised at
    their call sites; this inventory only carries recoverable ones).
    Every legacy warning path of the old UI must appear here —
    tests/test_ui_model.py checks the registry for completeness.
    """
    ctx = context or {}
    audit = report.get('audit', {}) or {}
    kap_zeile = calculate_tax_report.kap_zeilen(report.get('tax_year'))
    notices = []
    fx_note = fx_review_note(report)
    if fx_note:
        notices.append(_notice(
            'fx_currency_unresolved', 'prueffall', 'kritisch',
            'FX ungeklärt – übrige Bereiche berechnet', fx_note,
            'kap', len(report['fx_unresolved']), report['fx_unresolved'],
        ))
    notices.extend(_fx_ledger_notices(audit.get('fx_ledger') or []))
    if audit.get('funds_gaps'):
        notices.append(_funds_section_notice(audit['funds_gaps'], kap_zeile))

    old_form = _cash_settlement_notice(report, ctx, kap_zeile)
    if old_form:
        notices.append(old_form)
    if audit.get('trades_gaps'):
        notices.append(_trades_section_notice(audit['trades_gaps']))

    unmatched = audit.get('stillhalter_unmatched', []) or []
    cy_unmatched = [u for u in unmatched if u.get('type') != 'cross_year']
    prior_unmatched = [u for u in unmatched if u.get('type') == 'cross_year']
    if cy_unmatched:
        syms = ", ".join(
            f"{u.get('symbol', '?')} ({u.get('expiry', '?')})"
            for u in cy_unmatched
        )
        notices.append(_notice(
            'stillhalter_unmatched', 'prueffall', 'kritisch',
            'Stillhalterprämie nicht zuordenbar',
            f"Für {len(cy_unmatched)} Andienung(en) fehlt der ursprüngliche "
            f"Optionsverkauf ganz oder teilweise: {syms}. Die steuerliche Trennung der Prämie vom "
            "Ergebnis des gelieferten Basiswerts ist damit nicht belegbar. "
            "Lösung: bei Trades auch die Closed Lots exportieren oder das "
            "Vorjahres-XML mit dem Optionsverkauf zusätzlich hochladen.",
            'prueffaelle', len(cy_unmatched), cy_unmatched,
        ))
    if prior_unmatched:
        syms = ", ".join(
            f"{u.get('symbol', '?')}" for u in prior_unmatched
        )
        notices.append(_notice(
            'stillhalter_prior_lot_unmatched', 'prueffall', 'kritisch',
            'Vorjahres-Lot ohne Optionsverkauf',
            f"Für {len(prior_unmatched)} frühere Put-Andienung(en), deren "
            f"Aktien-Lot im Steuerjahr veräußert wurde, fehlt der "
            f"ursprüngliche Optionsverkauf ganz oder teilweise: {syms}. Ohne den Original-Trade "
            "kann die damalige Prämie nicht aus dem Aktienergebnis "
            "herausgerechnet werden. Lösung: ältere XML-Historie hochladen.",
            'prueffaelle', len(prior_unmatched), prior_unmatched,
        ))

    zufluss_unmatched = audit.get('zufluss_unmatched', []) or []
    if zufluss_unmatched:
        syms = ", ".join(str(u.get('symbol', '?')) for u in zufluss_unmatched)
        notices.append(_notice(
            'zufluss_unmatched', 'prueffall', 'kritisch',
            'Glattstellung ohne Eröffnungs-Verkauf',
            f"{len(zufluss_unmatched)} Glattstellung(en) ohne Eröffnungs-SELL: "
            f"{syms}. Kein hochgeladenes XML enthält den Verkauf, und über die "
            "Closed Lots ließ er sich keinem früheren Jahr zuordnen. Stammt er "
            "aus einem Vorjahr, wird die Prämie doppelt versteuert (Verkaufsjahr und "
            "Schließungsjahr). Lösung: bei Trades die Levels of Detail "
            "Executions und Closed Lots mit allen Feldern exportieren oder "
            "das Vorjahres-XML hochladen. Kam die Position per Depotübertrag aus "
            "einem anderen Konto, in der Flex Query die Sektion Transfers "
            "aktivieren und den Export des abgebenden Kontos mit hochladen.",
            'prueffaelle', len(zufluss_unmatched), zufluss_unmatched,
        ))

    if audit.get('prior_openings_from_lots'):
        notices.append(_prior_openings_notice(
            audit['prior_openings_from_lots'], ctx, kap_zeile))

    zufluss_off = _zufluss_off_notice(report, ctx)
    if zufluss_off:
        notices.append(zufluss_off)

    notices.extend(_option_transfer_notices(report, audit))

    transferred_assignments = _transferred_assignment_notice(audit, kap_zeile)
    if transferred_assignments:
        notices.append(transferred_assignments)

    # C;O-Verkauf (schließt einen Long und eröffnet zugleich einen Short),
    # dessen Aufteilung weder Lots noch IBKRs cost/fifoPnlRealized belegen.
    close_open = audit.get('option_close_open_unresolved', []) or []
    if close_open:
        syms = ", ".join(
            f"{u.get('symbol', '?')} ({u.get('date', '?')})" for u in close_open)
        notices.append(_notice(
            'option_close_open_unresolved', 'prueffall', 'kritisch',
            'Optionsverkauf schließt und eröffnet zugleich',
            f"{len(close_open)} Optionsverkauf/-verkäufe schließen eine "
            f"Long-Position und eröffnen mit dem Rest einen Short: {syms}. Wie "
            "viele Kontrakte dabei eröffnet wurden, lässt sich weder aus den "
            "Closed Lots noch aus den Beträgen der Ausführung belegen; das "
            "Tool behandelt den Verkauf als reine Schließung. War der Short "
            "zum Jahresende noch offen, fehlt seine Prämie deshalb im Zufluss "
            # Ohne Nummer: Das Verkaufsjahr kann vor dem Steuerjahr liegen.
            "des Verkaufsjahres (ausländische Kapitalerträge der Anlage KAP). "
            "Bitte die Ausführung in der IBKR-Abrechnung prüfen und die Prämie "
            "gegebenenfalls nachtragen.",
            'prueffaelle', len(close_open), close_open,
        ))

    unrouted = audit.get('unrouted_asset_categories', []) or []
    if unrouted:
        total = sum(e.get('pnl_eur', 0) for e in unrouted)
        cats = ", ".join(str(e.get('category', '?')) for e in unrouted)
        notices.append(_notice(
            'unrouted_asset_categories', 'prueffall', 'kritisch',
            'Instrumente ohne Steuertopf',
            f"{len(unrouted)} Instrumentenkategorie(n) ({cats}) mit Saldo "
            f"{fmt_de(total)} EUR sind in keiner Zeile der Anlage KAP enthalten "
            "und müssen manuell nachgetragen werden. Die Trades stehen im "
            "Excel-Export im Block 'Nicht zugeordnet'.",
            'prueffaelle', len(unrouted), unrouted,
        ))

    # Flex Query ohne "Closed Lots": Schliessungen im Steuerjahr, aber keine
    # einzige CLOSED_LOT-Zeile. Betrifft Tageskurs-Korrektur, TTAX-Kaufsteuer
    # und die Haltefrist-Pruefung fuer Anlage SO (Issue #89, Folgefall).
    lot_coverage = audit.get('closed_lot_coverage', {}) or {}
    if 'closing_trades_without_lots' in lot_coverage:
        # Kontoweise gezaehlt und im Multi-Account-Merge summiert.
        closing_without_lots = int(
            lot_coverage.get('closing_trades_without_lots') or 0)
    else:
        closing_without_lots = (
            int(lot_coverage.get('closing_trades') or 0)
            if not lot_coverage.get('lot_rows') else 0
        )
    if closing_without_lots:
        # Put-Andienungen werden ueber CLOSED_LOTs den Aktienverkaeufen
        # zugeordnet. Ohne Lots bleibt die Praemie im Veraeusserungsergebnis
        # stecken und zaehlt zusaetzlich als Stillhalterpraemie (in einem
        # echten Export ohne Lots war KAP-INV dadurch rund dreimal so hoch).
        put_assignments = [
            d for d in audit.get('stillhalter_details', []) or []
            if d.get('putCall') == 'P'
        ]
        body = (
            f"{closing_without_lots} schließende Trade(s) im Steuerjahr "
            "stammen aus einem Export ohne CLOSED_LOT-Zeilen. Ohne sie "
            "entfallen die Tageskurs-Korrektur, die Zuordnung von "
            "Kauf-Transaktionssteuern (TTAX) und die Haltefrist-Prüfung für "
            "Anlage SO."
        )
        if put_assignments:
            put_nosell = float(audit.get('put_nosell_premium_eur') or 0)
            body += (
                f" Außerdem lassen sich die {len(put_assignments)} "
                "Put-Andienung(en) nicht den späteren Aktien- oder "
                "Fondsverkäufen zuordnen: Die Prämie bleibt im "
                "Veräußerungsergebnis enthalten und wird zusätzlich als "
                "Stillhalterprämie versteuert. Betroffen sind bis zu "
                f"{fmt_de(put_nosell)} EUR Prämie; Zeilen {kap_zeile[19]} bis {kap_zeile[23]} "
                "und KAP-INV sind nicht belastbar."
            )
        body += (
            " Lösung: in der Flex Query unter Trades bei Levels of Detail "
            "zusätzlich Closed Lots aktivieren und neu exportieren."
        )
        notices.append(_notice(
            'closed_lots_missing', 'prueffall',
            'kritisch' if put_assignments else 'normal',
            'Keine CLOSED_LOT-Daten im Export',
            body,
            'prueffaelle', closing_without_lots,
            [dict(lot_coverage)],
        ))

    # Export ohne Transaction ID: Lots derselben Sekunde lassen sich keiner
    # von mehreren schliessenden Ausfuehrungen zuordnen, und die Zuordnung
    # aendert die Aufteilung der Tageskurs-Korrektur (Codex-Runde 6).
    unlinked_lots = int(
        lot_coverage.get('lots_without_closing_execution') or 0)
    if unlinked_lots:
        notices.append(_notice(
            'closing_execution_unlinked', 'prueffall', 'normal',
            'Tageskurs-Korrektur ohne Zuordnung zur Ausführung',
            f"{unlinked_lots} Lot(s) lassen sich keiner schließenden "
            "Ausführung zuordnen: Der Export enthält keine Transaction ID, "
            "und mehrere Ausführungen derselben Sekunde schließen dasselbe "
            "Wertpapier. Die Tageskurs-Korrektur stimmt im Saldo, ihre "
            f"Aufteilung auf Gewinne und Verluste (Zeilen {kap_zeile[20]}, "
            f"{kap_zeile[22]} und {kap_zeile[23]}) "
            "kann abweichen. Lösung: in der Flex Query unter Trades das Feld "
            "Transaction ID auswählen und neu exportieren.",
            'prueffaelle', unlinked_lots, [dict(lot_coverage)],
        ))

    # Kauf vor Beginn der Kursreihe (Vorjahres-XML fehlt): Der Kaufkurs ist
    # nur der frueheste verfuegbare Kurs. Aus den Tageskurs-Details
    # abgeleitet, die der Multi-Account-Merge aneinanderhaengt; nur relevant,
    # solange die Tageskurs-Methode aktiv ist.
    substituted = [
        lot for lot in report.get('fx_correction_details', []) or []
        if lot.get('fx_open_substitute_date')
    ]
    if substituted and ctx.get('tageskurs_on', True):
        earliest = min((lot.get('fx_open_date') or '')[:10]
                       for lot in substituted)
        rate_days = sorted({lot['fx_open_substitute_date']
                            for lot in substituted})
        rate_text = (f"vom {rate_days[0]}" if len(rate_days) == 1
                     else f"je nach Position vom {rate_days[0]} bis "
                          f"{rate_days[-1]}")
        notices.append(_notice(
            'tageskurs_kaufkurs_ersatz', 'prueffall', 'normal',
            'Eröffnungskurs nur geschätzt',
            f"Für {len(substituted)} geschlossene oder zurückgezahlte "
            "Position(en) enthalten die hochgeladenen Exporte keinen "
            f"Tageskurs des Eröffnungstags (früheste Eröffnung am "
            f"{earliest}), meist weil das XML des Eröffnungsjahres fehlt. "
            "Die Tageskurs-Methode setzt ersatzweise einen anderen "
            f"verfügbaren Kurs an ({rate_text}). Das kann das Ergebnis "
            "dieser Positionen deutlich verschieben, bei starken "
            "Kursbewegungen bis zum Wechsel von Gewinn zu Verlust. Lösung: "
            "das XML des Jahres der Eröffnung zusätzlich hochladen; kam "
            "die Position per Depotübertrag aus einem anderen Konto, "
            "genügt dessen XML aus diesem Jahr, sofern es dieselbe "
            "Basiswährung hat.",
            'prueffaelle', len(substituted),
            [{'symbol': lot.get('symbol', ''), 'isin': lot.get('isin', ''),
              'eroeffnung': (lot.get('fx_open_date') or '')[:10],
              'ersatzkurs_vom': lot['fx_open_substitute_date'],
              'topf': lot.get('topf', '')} for lot in substituted],
        ))

    # Für USD ersetzt der eingebettete EZB-Kurs des Eröffnungstags den
    # fehlenden Kurs: keine Schätzung, deshalb kein Prüffall.
    ecb_lots = [
        lot for lot in report.get('fx_correction_details', []) or []
        if lot.get('fx_open_ecb_date')
    ]
    if ecb_lots and ctx.get('tageskurs_on', True):
        earliest = min((lot.get('fx_open_date') or '')[:10]
                       for lot in ecb_lots)
        earliest = calculate_tax_report.format_german_date(earliest)
        body = (
            f"Für {len(ecb_lots)} geschlossene oder zurückgezahlte "
            "USD-Position(en) enthalten die hochgeladenen Exporte keinen "
            f"Tageskurs des Eröffnungstags (früheste Eröffnung am "
            f"{earliest}), meist weil das XML des Eröffnungsjahres fehlt. "
            "Die Tageskurs-Methode setzt dafür den EZB-Referenzkurs des "
            "Eröffnungstags an, an Tagen ohne EZB-Kurs den letzten davor. Er "
            "weicht meist nur um Bruchteile eines Prozents von IBKRs "
            "Tageskurs ab.")
        if report.get('base_currency') != 'USD':
            body += (
                " IBKRs Kurs verwendet der Rechner, wenn das XML des "
                "Eröffnungsjahres geladen ist, nach einem Depotübertrag das "
                "des abgebenden Kontos.")
        if any(lot.get('assetCategory') == 'STK' for lot in ecb_lots):
            body += (
                " Nur mit dem XML des Eröffnungsjahres erkennt der Rechner "
                "auch Aktien und Fondsanteile, die aus einer Andienung "
                "stammen und deren Prämie sonst noch im Ergebnis steckt.")
        notices.append(_notice(
            'tageskurs_kaufkurs_ezb', 'transparenz', 'normal',
            'Eröffnungskurs aus EZB-Referenzkursen', body,
            'rechenwege', len(ecb_lots),
            [{'symbol': lot.get('symbol', ''), 'isin': lot.get('isin', ''),
              'eroeffnung': (lot.get('fx_open_date') or '')[:10],
              'ezb_kurs_vom': lot['fx_open_ecb_date'],
              'topf': lot.get('topf', '')} for lot in ecb_lots],
        ))

    suspected = audit.get('prior_assignments_suspected', []) or []
    if suspected:
        symbols = ", ".join(sorted({lot.get('symbol') or lot.get('isin') or '?'
                                    for lot in suspected}))
        body = (
            f"Bei {len(suspected)} geschlossenen Aktien- oder "
            f"Fondsposition(en) ({symbols}) fehlt die Eröffnung in den "
            "Exporten des Kontos. Sie wurde um 16:20 Uhr New Yorker Zeit "
            "gebucht, wie bei IBKR Andienungen und Ausübungen. Kam die "
            "Position aus der Andienung einer verkauften Option, hat IBKR "
            "deren Prämie in die Kostenbasis eingerechnet. Sie steckt dann "
            "noch im Ergebnis dieser Position, obwohl sie ins Jahr des "
            "Optionsverkaufs gehört (BMF Rn. 25, 26, 33). Lösung: zusätzlich "
            "den Export hochladen, der die Eröffnung enthält, meist das XML "
            "des Vorjahres; wurde ein Put noch früher verkauft, auch das XML "
            "jenes Jahres. Der Rechner rechnet die Prämie dann heraus.")
        notices.append(_notice(
            'prior_assignment_suspected', 'prueffall', 'normal',
            'Aktien vermutlich aus einer früheren Andienung', body,
            'prueffaelle', len(suspected), suspected,
        ))

    # Flex Query ohne CorporateActions: Ein Aktiensplit zwischen Andienung
    # und Verkauf ist dann nicht erkennbar (Issue #98). Kontoweise gezaehlt
    # und im Multi-Account-Merge summiert.
    ca_coverage = audit.get('corporate_actions_coverage', {}) or {}
    ca_assignments = int(
        ca_coverage.get('stock_assignments_without_section') or 0)
    if ca_assignments:
        notices.append(_notice(
            'corporate_actions_missing', 'prueffall', 'normal',
            'Keine Kapitalmaßnahmen im Export',
            f"Der Export enthält {ca_assignments} Aktien-Andienung(en), aber "
            "keine Sektion Corporate Actions. Ein Aktiensplit zwischen "
            "Andienung und Verkauf ist dann nicht erkennbar: Die Stückzahlen "
            "von Andienung und Verkauf passen nicht zusammen, und die Prämie "
            "kann im Ergebnis der Aktie doppelt enthalten sein oder zu hoch "
            "herausgerechnet werden. Lösung: in der Flex Query die Sektion "
            "Corporate Actions aktivieren und neu exportieren, bei "
            "Vorjahres-Exporten ebenso.",
            'prueffaelle', ca_assignments, [dict(ca_coverage)],
        ))

    # Quellensteuer-Korrekturen fuer fruehere Ausschuettungen (z.B.
    # Februar-Reklassifizierung von US-Fonds): nicht in Zeile 41 dieses
    # Jahres, sondern Anrechnung des Ausschuettungsjahres.
    prior_wht = audit.get('prior_year_withholding', []) or []
    if prior_wht:
        refunds = sum(i.get('amount_eur', 0) for i in prior_wht
                      if i.get('amount_eur', 0) > 0)
        charges = -sum(i.get('amount_eur', 0) for i in prior_wht
                       if i.get('amount_eur', 0) < 0)
        groups = {}
        for item in prior_wht:
            key = (item.get('symbol') or item.get('isin') or '?',
                   item.get('distribution_year'))
            groups[key] = groups.get(key, 0.0) + item.get('amount_eur', 0)
        ranked = sorted(groups.items(), key=lambda kv: -abs(kv[1]))
        before = f"vor {report.get('tax_year')}" if report.get('tax_year') else '?'
        listed = '; '.join(
            f"{name} {year or before}: {fmt_de(amount, signed=True)} EUR"
            for (name, year), amount in ranked[:6])
        if len(ranked) > 6:
            listed += f"; {len(ranked) - 6} weitere"
        notices.append(_notice(
            'prior_year_withholding', 'prueffall', 'normal',
            'Quellensteuer-Korrekturen für frühere Ausschüttungen',
            f"{len(prior_wht)} Buchung(en) korrigieren die ausländische "
            "Quellensteuer von Ausschüttungen früherer Jahre (Erstattungen "
            f"{fmt_de(refunds)} EUR, Nachbelastungen {fmt_de(charges)} EUR; je "
            f"Wertpapier und Ausschüttungsjahr: {listed}). Angerechnet wird "
            "die Quellensteuer je Kapitalertrag; die Korrekturen gehören "
            "deshalb zur Anrechnung im Jahr der Ausschüttung und sind nicht "
            f"in Zeile {kap_zeile[41]} dieses Jahres enthalten. Eine Erstattung mindert "
            "die dort angerechnete Quellensteuer, bei Fonds nach "
            "Teilfreistellung. Die Beträge sind zum Kurs am Buchungstag "
            "umgerechnet. Ob der Bescheid jenes Jahres geändert werden muss, "
            "bitte mit Finanzamt oder Steuerberatung klären. Umgekehrt "
            "können Ausschüttungen dieses Jahres später noch korrigiert "
            "werden.",
            'prueffaelle', len(prior_wht), prior_wht,
        ))

    interest_wht = audit['interest_withholding']
    if interest_wht:
        # IBKR storniert Einbehalte teils ("CANCEL WITHHOLDING ON ...").
        withheld = -sum(i['amount_eur'] for i in interest_wht
                        if i['amount_eur'] < 0)
        cancelled = sum(i['amount_eur'] for i in interest_wht
                        if i['amount_eur'] > 0)
        cancelled_text = (f" (zurückgebucht: {fmt_de(cancelled)} EUR)"
                          if cancelled else '')
        notices.append(_notice(
            'interest_withholding', 'prueffall', 'normal',
            'Quellensteuer auf Guthabenzinsen nicht anrechenbar',
            f"IBKR hat auf Guthabenzinsen {fmt_de(withheld)} EUR Quellensteuer "
            f"einbehalten{cancelled_text}. IBKR Ireland behält 20 % ein, nach Art. 11 "
            "DBA-Irland darf aber nur Deutschland diese Zinsen besteuern. "
            f"Die Steuer ist deshalb nicht in Zeile {kap_zeile[41]} enthalten (§ 32d Abs. 5 "
            "EStG). Sie lässt sich nur in Irland erstatten oder dort vorab "
            "vermeiden (Befreiungsantrag für Gebietsfremde).",
            'prueffaelle', len(interest_wht), interest_wht,
        ))

    # Korrektur einer Ausschuettung, die nicht im Export steht, bei Abdeckung
    # erst nach dem 1. Januar: das Jahr der Ausschuettung ist nicht belegt
    # (z.B. Quartalsexport). Sie bleibt im Steuerjahr und wird hier sichtbar.
    unresolved_wht = audit.get('withholding_year_unresolved', []) or []
    if unresolved_wht:
        net = sum(i.get('amount_eur', 0) for i in unresolved_wht)
        by_name = {}
        for item in unresolved_wht:
            name = item.get('symbol') or item.get('isin') or '?'
            by_name[name] = by_name.get(name, 0.0) + item.get('amount_eur', 0)
        ranked = sorted(by_name.items(), key=lambda kv: -abs(kv[1]))
        listed = '; '.join(f"{name}: {fmt_de(amount, signed=True)} EUR"
                           for name, amount in ranked[:6])
        if len(ranked) > 6:
            listed += f"; {len(ranked) - 6} weitere"
        starts = sorted({
            calculate_tax_report.format_german_date(i.get('coverage_from'))
            for i in unresolved_wht} - {''})
        unknown = any(not calculate_tax_report.format_german_date(
            i.get('coverage_from')) for i in unresolved_wht)
        coverage = []
        if starts:
            coverage.append(
                "Die hochgeladenen Exporte decken das Jahr erst ab "
                f"{', '.join(starts)} lückenlos ab (späterer Beginn oder "
                "Lücke zwischen zwei Exporten)")
        if unknown:
            coverage.append(
                "Für " + ("ein Konto" if starts else "diese Daten")
                + " ist der Exportzeitraum nicht bekannt (vor diesem Stand "
                "extrahierte Daten; bitte die XML neu einlesen)")
        coverage = '. '.join(coverage)
        credited_items = [
            i for i in unresolved_wht
            if not i.get('uncredited_partnership')
        ]
        uncredited_lp_items = [
            i for i in unresolved_wht
            if i.get('uncredited_partnership')
        ]
        if credited_items and uncredited_lp_items:
            credited_net = sum(i.get('amount_eur', 0) for i in credited_items)
            uncredited_net = sum(
                i.get('amount_eur', 0) for i in uncredited_lp_items
            )
            credit_sentence = (
                f"{len(credited_items)} Buchung(en) (netto {fmt_de(credited_net, signed=True)} EUR) "
                f"sind in Zeile {kap_zeile[41]} dieses Jahres verrechnet, bei Fonds im "
                "Standardmodus nach Teilfreistellung. "
                f"{len(uncredited_lp_items)} Buchung(en) auf "
                f"US-Personengesellschaften (netto {fmt_de(uncredited_net, signed=True)} EUR) "
                f"wurden wegen § 32d Abs. 5 EStG nicht automatisch auf Zeile {kap_zeile[41]} "
                "angerechnet."
            )
        elif uncredited_lp_items:
            credit_sentence = (
                "Die Buchungen betreffen US-Personengesellschaften und wurden "
                f"wegen § 32d Abs. 5 EStG nicht automatisch auf Zeile {kap_zeile[41]} "
                "angerechnet."
            )
        else:
            credit_sentence = (
                f"Die Buchungen sind in Zeile {kap_zeile[41]} dieses Jahres verrechnet, bei "
                "Fonds im Standardmodus nach Teilfreistellung."
            )
        notices.append(_notice(
            'withholding_year_unresolved', 'prueffall', 'normal',
            'Quellensteuer-Korrektur ohne zugehörige Ausschüttung',
            f"{len(unresolved_wht)} Buchung(en) korrigieren die ausländische "
            "Quellensteuer von Ausschüttungen, die nicht im Export stehen "
            f"(netto {fmt_de(net, signed=True)} EUR, positiv = Erstattung; {listed}). "
            f"{coverage}. Die Ausschüttungen können deshalb in diesem Jahr "
            "außerhalb der Exporte gebucht sein, auch eine Ausschüttung vom "
            "Jahresende, die erst im Januar gebucht wurde, oder zu einem "
            f"früheren Jahr gehören. {credit_sentence} "
            "Betreffen sie eine Ausschüttung eines früheren "
            "Jahres, gehören sie zur Anrechnung jenes Jahres. Mit lückenlosen "
            "Exporten ab dem 1. Januar ordnet das Tool sie selbst zu.",
            'prueffaelle', len(unresolved_wht), unresolved_wht,
        ))

    # Erstattungsueberhang im Steuerjahr: eine Netto-Erstattung je Fonds
    # oder bei den Nicht-Fonds mindert still die Anrechnung anderer
    # Ertraege; ein negatives Zeile 41 ist nicht eintragbar.
    surplus_funds = [
        (info.get('ticker') or isin, -float(info.get('wht') or 0))
        for isin, info in (
            (report.get('kap_inv', {}) or {}).get('etf_by_isin', {}) or {}
        ).items()
        if float(info.get('wht') or 0) > 0.005
    ]
    non_fund_wht = float(report.get('withholding_tax_eur') or 0)
    line_41 = report['zeile_41_withholding_tax_eur']
    if surplus_funds or non_fund_wht < -0.005 or line_41 < -0.005:
        parts = [f"{name}: {fmt_de(amount)} EUR" for name, amount in surplus_funds]
        if non_fund_wht < -0.005:
            parts.append(f"Nicht-Fonds gesamt: {fmt_de(non_fund_wht)} EUR")
        notices.append(_notice(
            'withholding_refund_surplus', 'prueffall',
            'kritisch' if line_41 < -0.005 else 'normal',
            'Quellensteuer-Erstattung übersteigt den Einbehalt',
            "Im Steuerjahr wurde mehr ausländische Quellensteuer erstattet "
            f"als einbehalten ({'; '.join(parts)}). Der Überhang mindert "
            "die Anrechnung anderer Erträge"
            + (f"; Zeile {kap_zeile[41]} wäre mit {fmt_de(line_41)} EUR negativ und so "
               "nicht eintragbar" if line_41 < -0.005 else '')
            + ". Vermutlich gehört die Erstattung zu einer Ausschüttung, "
            "die nicht in diesem Export enthalten ist: aus einem früheren "
            "Jahr oder aus diesem Jahr vor Beginn des Exports. Bitte die "
            "Buchungen prüfen.",
            'prueffaelle', max(len(parts), 1), None,
        ))

    transaction_tax = audit.get('transaction_tax', {}) or {}
    unhandled = audit.get('unhandled_activity_codes', []) or []
    if unhandled:
        total = sum(e.get('amount_eur', 0) for e in unhandled)
        codes = ", ".join(str(e.get('code', '?')) for e in unhandled)
        # TTAX-Prueffaelle tragen einen Grund; ohne ihn kann der Nutzer die
        # Meldung nicht einordnen (Issue #89: "mehrere Trades am selben Tag").
        ttax_reasons = Counter(
            item.get('reason') or ''
            for item in transaction_tax.get('details', []) or []
            if item.get('status') == 'unmatched'
        )
        reason_text = ''
        if ttax_reasons:
            reason_text = " TTAX-Gründe: " + "; ".join(
                f"{count}× "
                f"{calculate_tax_report.get_transaction_tax_reason_label(reason)}"
                for reason, count in sorted(
                    ttax_reasons.items(), key=lambda kv: (-kv[1], kv[0]))
            ) + ". Einzelbuchungen im Bereich Rechenwege."
            prior = [item for item in transaction_tax['details']
                     if item.get('prior_year')
                     and item.get('status') == 'unmatched']
            if prior:
                reason_text += (
                    f" {len(prior)} TTAX-Buchung(en) aus einem Vorjahr: "
                    "Kaufsteuer eines im Steuerjahr verkauften Wertpapiers. "
                    "Sie mindert den Gewinn nur, soweit die verkauften Stücke "
                    "aus dem besteuerten Kauf stammen.")
            if any(item['reason'] == 'closed_lot_abdeckung_unvollstaendig'
                   for item in prior):
                reason_text += (
                    " Stammen verkaufte Stücke aus einem Jahr, dessen Export "
                    "fehlt, diese XML mit hochladen.")
            unconverted = [
                calculate_tax_report.transaction_tax_amount_text(item)
                for item in prior if item.get('unconverted_currency')]
            if unconverted:
                reason_text += (
                    " Ohne Wechselkurs und deshalb nicht im Saldo: "
                    f"{'; '.join(unconverted)}.")
        notices.append(_notice(
            'unhandled_activity_codes', 'prueffall', 'normal',
            'Cash-Buchungen ohne automatische Zuordnung',
            f"Buchungsarten ohne sichere automatische Behandlung ({codes}), "
            f"Saldo {fmt_de(total)} EUR. Diese Beträge sind in keiner Zeile "
            "enthalten; anhand der IBKR-Abrechnung manuell zuordnen."
            + reason_text,
            'prueffaelle', len(unhandled), unhandled,
        ))

    ttax_applied = transaction_tax.get('applied_count', 0)
    ttax_deferred = transaction_tax.get('deferred_count', 0)
    ttax_embedded = transaction_tax.get('already_in_trade_count', 0)
    ttax_distributed = transaction_tax.get('distributed_count', 0)
    ttax_net = transaction_tax.get('net_aggregate_count', 0)
    if ttax_applied or ttax_deferred or ttax_embedded:
        parts = []
        if ttax_applied:
            parts.append(
                f"{ttax_applied} Buchung(en) über "
                f"{fmt_de(transaction_tax.get('applied_eur', 0))} EUR wurden "
                "im realisierten Ergebnis berücksichtigt"
            )
        if ttax_deferred:
            parts.append(
                f"{fmt_de(transaction_tax.get('deferred_eur', 0))} EUR entfallen "
                "noch auf offene Positionen"
            )
        if ttax_embedded:
            parts.append(
                f"{ttax_embedded} Buchung(en) waren bereits im Trade enthalten"
            )
        if ttax_distributed:
            parts.append(
                f"{ttax_distributed} Tagesbuchung(en) wurden auf mehrere "
                "Teilausführungen desselben Tages verteilt"
            )
        if ttax_net:
            parts.append(
                f"{ttax_net} Tagesbuchung(en) betreffen den Nettoerwerb "
                "(Käufe abzüglich Verkäufe desselben Tages) und wurden den "
                "Kauf-Fills zugeordnet"
            )
        notices.append(_notice(
            'transaction_tax_processed', 'transparenz', 'normal',
            'Transaktionssteuer berücksichtigt',
            "; ".join(parts) + ". Einzelbuchungen im Bereich Rechenwege.",
            'rechenwege',
            ttax_applied + ttax_deferred + ttax_embedded,
            transaction_tax.get('details', []),
        ))

    partnership = report.get('partnership_tax_items', {}) or {}
    if partnership:
        names = ", ".join(
            f"{item.get('ticker', isin)}"
            for isin, item in sorted(partnership.items())
        )
        has_wht = any(
            abs(float(item.get('observed_withholding_tax_eur') or 0.0)) > 0.005
            for item in partnership.values()
        )
        wht_hint = (
            " Beobachtete US-Quellensteuer wurde wegen § 32d Abs. 5 EStG / "
            f"US-PTP-Einbehalt nicht automatisch auf Zeile {kap_zeile[41]} angerechnet "
            "(bitte manuell prüfen)."
            if has_wht else ""
        )
        notices.append(_notice(
            'partnership_included_topf2', 'prueffall', 'normal',
            'US-Personengesellschaften in Topf 2 enthalten',
            f"Pragmatisch in Anlage KAP (Topf 2) enthalten: {names}. "
            "Katalogisierte US-Limited-Partnerships (derzeit USO/UNG) fallen "
            "nach § 1 Abs. 3 Nr. 2 InvStG nicht unter das InvStG; das Tool "
            "rechnet die realisierten IBKR-Werte vollständig ein. Streng nach "
            "deutschem Recht kann eine Jahresallokation (Schedule K-1/K-3, "
            "z. B. über taxpackagesupport.com) erforderlich sein. "
            f"Einzelbeträge inkl. Verlustanteil (Z. {kap_zeile[22]}) stehen im Bereich "
            f"Prüffälle sowie im Export.{wht_hint}",
            'prueffaelle', len(partnership), sorted(partnership.items()),
        ))

    manual_no_invstg = list(report.get('no_invstg_overrides_applied') or [])
    if manual_no_invstg:
        symbols = {}
        for row in report.get('trade_details', []) or []:
            if row.get('assetCategory') != 'STK':
                continue  # Stillhalter-Zeilen tragen das Optionssymbol
            isin = (row.get('isin') or '').strip()
            if isin in manual_no_invstg and isin not in symbols \
                    and row.get('symbol'):
                symbols[isin] = row['symbol']
        names = ", ".join(
            f"{symbols[isin]} ({isin})" if isin in symbols else isin
            for isin in manual_no_invstg
        )
        notices.append(_notice(
            'no_invstg_manual_assignment', 'prueffall', 'normal',
            'Manuell als Kein Investmentfonds zugeordnet',
            f"Berechnet in Anlage KAP, Topf 2: {names}. Die Zuordnung beruht "
            "auf der manuellen Angabe im Bereich Prüffälle, nicht auf dem "
            "Produktkatalog. Sie passt für ETCs und ETNs, die als "
            "Schuldverschreibung ausgegeben sind und nicht physisch gedeckt "
            "sind oder keinen Lieferanspruch verbriefen: Ergebnis in Zeile "
            f"{kap_zeile[19]}, darin enthaltene Verluste zusätzlich in Zeile "
            f"{kap_zeile[22]}, keine "
            "Teilfreistellung. Bitte anhand der Emissionsbedingungen prüfen. "
            "Nicht gedacht für Fonds (Anlage KAP-INV), für US-"
            "Personengesellschaften (LP) und für ETCs, deren Emittent das "
            "Kapital nahezu vollständig in den hinterlegten Rohstoff anlegt "
            "und nur Lieferung oder Auszahlung des Verkaufserlöses schuldet "
            "(dann ggf. Anlage SO).",
            'prueffaelle', len(manual_no_invstg), manual_no_invstg,
        ))

    review_items = report.get('classification_review_items', []) or []
    if review_items:
        names = ", ".join(
            str(item.get('ticker', item.get('isin', '?')))
            for item in review_items
        )
        notices.append(_notice(
            'classification_review', 'prueffall', 'normal',
            'Produktklassifikation offen',
            f"Für {len(review_items)} Produkt(e) ist die steuerliche "
            f"Klassifikation offen: {names}. Kein Altpfad-Fallback; die "
            "Übernahme bleibt bis zu einem Nachweis blockiert.",
            'prueffaelle', len(review_items), review_items,
        ))

    unknown_isins = report['kap_inv']['etf_unknown_isins']
    if unknown_isins and ctx.get('invstg_on', True):
        notices.append(_notice(
            'etf_unknown_classification', 'prueffall', 'kritisch',
            'Fondsart bestätigen',
            f"{len(unknown_isins)} Fondsprodukt(e) ohne bestätigte Fondsart. "
            "Deren Gewinne, Ausschüttungen und Quellensteuer sind bis zur "
            "Bestätigung in keiner Formularzeile enthalten; ohne Bestätigung "
            "wird zu wenig erklärt. Zuordnung im Bereich Anlage KAP-INV "
            "bestätigen. Ist ein Produkt kein Investmentfonds (z. B. ein "
            "ETC oder ETN als Schuldverschreibung), es stattdessen im "
            "Bereich Prüffälle zuordnen: ohne physische Deckung oder ohne "
            "Lieferanspruch als Kein Investmentfonds, physisch hinterlegt "
            "mit Lieferanspruch ggf. als Anlage SO.",
            'kap_inv', len(unknown_isins), list(unknown_isins),
        ))

    kap_inv_form = ctx.get('kap_inv_form') or {}
    for warning in kap_inv_form.get('warnings', []) or []:
        text = str(warning)
        # Vorabpauschale, gezahlte Ausschuettungen und unbestaetigte Fondsart
        # haben eigene, praezisere Notices (kap_inv_sale_preliminary /
        # kap_inv_paid_distributions / etf_unknown_classification) —
        # die Form-Warnung dazu nicht doppelt listen.
        if ('Vorabpauschale' in text or 'Gezahlte Dividenden' in text
                or 'Fondsart muss vor der' in text):
            continue
        notices.append(_notice(
            'kap_inv_form_warning', 'prueffall', 'normal',
            'KAP-INV-Hinweis', text, 'kap_inv',
        ))
    paid_details = kap_inv_form.get('negative_distribution_details', []) or []
    if paid_details:
        paid_total = sum(
            item.get('paid_distribution_eur', 0) for item in paid_details
        )
        notices.append(_notice(
            'kap_inv_paid_distributions', 'prueffall', 'normal',
            'Gezahlte Ausschüttungen (Short)',
            f"Gezahlte Dividenden/Ersatzzahlungen auf Short-Positionen "
            f"({fmt_de(paid_total)} EUR) sind nicht in den Ausschüttungszeilen "
            "enthalten; steuerliche Behandlung manuell prüfen.",
            'kap_inv', len(paid_details), paid_details,
        ))
    sale_lines = [
        line for line in kap_inv_form.get('lines', []) or []
        if line.get('kind') == 'sale'
    ]
    if sale_lines:
        notices.append(_notice(
            'kap_inv_sale_preliminary', 'prueffall', 'normal',
            'KAP-INV-Veräußerungszeilen vorläufig',
            "Veräußerungszeilen gelten bis zur Berücksichtigung bereits "
            "versteuerter Vorabpauschalen als vorläufig.",
            'kap_inv', len(sale_lines), sale_lines,
        ))

    wht_review = report['kap_inv']['wht_review_items']
    if report['dba_wht_beta_enabled'] and wht_review:
        notices.append(_notice(
            'dba_wht_review', 'prueffall', 'normal',
            'Quellensteuer-Prüffälle (DBA-Beta)',
            f"{len(wht_review)} Quellensteuer-Ereignis(se) benötigen manuelle "
            "Prüfung (unbelegter DBA-Satz, Erstattungen oder nicht "
            "zuordenbare Buchungen). Details im Bereich Anlage KAP-INV.",
            'kap_inv', len(wht_review), wht_review,
        ))

    fx_meta = report.get('fx_option_a_meta', {}) or {}
    open_rows = fx_meta.get('open_rows_with_pnl', []) or []
    if open_rows:
        notices.append(_notice(
            'fx_open_rows_with_pnl', 'prueffall', 'normal',
            'FX-Buchungen mit widersprüchlichem Code',
            f"{len(open_rows)} Devisen-Buchungen tragen ein realisiertes "
            "Ergebnis, obwohl IBKR sie als Eröffnung ausweist. Sie wurden "
            "konservativ als steuerbar behandelt; bitte prüfen.",
            'prueffaelle', len(open_rows), open_rows,
        ))

    xml_has_fx = report.get('xml_has_fx_data', True)
    fx_source = report.get('fx_source', 'none')
    if (not xml_has_fx and fx_source not in ('csv', 'ledger')
            and not fx_note):
        # Die Näherung rechnet aus den Kontobewegungen; ohne sie gibt es
        # kein Währungsergebnis.
        fx_effect = (
            f"FX-Gewinne/-Verluste fehlen ganz in den Zeilen {kap_zeile[19]} "
            f"und {kap_zeile[22]}, weil "
            "auch die Kontobewegungen für eine Näherung fehlen."
            if fx_source == 'none' and audit.get('funds_gaps')
            else "FX-Gewinne/-Verluste werden nur approximiert.")
        notices.append(_notice(
            'missing_fx_transactions', 'prueffall', 'normal',
            'Keine FX-Transaktionsdaten',
            f"Die Flex Query enthält keine FxTransactions-Sektion; {fx_effect} "
            "Lösung: in IBKR "
            "die Sektion FX Transactions aktivieren, oder bei EUR-Basiskonten "
            "den IBKR-Standardbericht (CSV) zusätzlich hochladen.",
            'prueffaelle',
        ))
    elif not xml_has_fx and fx_source == 'csv':
        notices.append(_notice(
            'fx_from_csv', 'transparenz', 'normal',
            'FX-Daten aus CSV übernommen',
            "Die Flex Query enthält keine FxTransactions; der "
            "IBKR-Standardbericht liefert aggregierte FIFO-Rohwerte. Eine "
            "buchungsweise Schuldtilgungsprüfung ist damit nicht möglich.",
            'rechenwege',
        ))

    parse_failures = audit.get('fx_rate_parse_failures', {}) or {}
    n_parse = (parse_failures.get('funds', 0) or 0) + (
        parse_failures.get('trades', 0) or 0)
    if n_parse:
        notices.append(_notice(
            'fx_rate_parse_failures', 'prueffall', 'normal',
            'Nicht lesbare Wechselkurse',
            f"{n_parse} Wechselkurs-Feld(er) konnten nicht gelesen werden "
            "(funds/trades). Betroffene Buchungen könnten mit fehlendem Kurs "
            "verarbeitet worden sein; Plausibilität prüfen.",
            'prueffaelle', n_parse,
        ))

    so = report.get('anlage_so', {}) or {}
    so_unknown = abs(so.get('unknown_gain', 0)) + abs(so.get('unknown_loss', 0))
    if so_unknown > 0.01:
        notices.append(_notice(
            'so_unknown_holding_period', 'prueffall', 'normal',
            'Anlage SO: Haltedauer nicht ermittelbar',
            f"Für {fmt_de(so_unknown)} EUR kann die Haltedauer nicht bestimmt "
            "werden; die Positionen werden konservativ als steuerpflichtig "
            "behandelt. Lösung: XML des Kaufjahres als Historie hochladen.",
            'anlage_so',
        ))

    skipped = ctx.get('accounts_skipped', []) or []
    if skipped:
        notices.append(_notice(
            'accounts_skipped', 'prueffall', 'normal',
            'Konten übersprungen',
            f"{len(skipped)} Konto/Konten ohne XML für das Steuerjahr wurden "
            f"übersprungen: {', '.join(skipped)}.",
            'prueffaelle', len(skipped),
        ))

    dropped = ctx.get('dropped_duplicates', []) or []
    if dropped:
        notices.append(_notice(
            'duplicate_uploads_dropped', 'transparenz', 'normal',
            'Doppelte Dateien verworfen',
            f"{len(dropped)} identische Datei(en) wurden verworfen: "
            f"{', '.join(dropped)}. Jede Datei zählt nur einmal.",
            'rechenwege', len(dropped),
        ))

    if ctx.get('csv_disabled_multi_account'):
        notices.append(_notice(
            'csv_disabled_multi_account', 'transparenz', 'normal',
            'CSV-Check bei mehreren Konten deaktiviert',
            "Der CSV-Plausibilitätscheck und der FX-CSV-Fallback sind nur "
            "bei genau einem Konto aktiv.",
            'rechenwege',
        ))

    if ctx.get('plausibility_mismatch'):
        notices.append(_notice(
            'plausibility_mismatch', 'prueffall', 'normal',
            'Plausibilitätscheck weicht ab',
            "Mindestens eine Kategorie weicht unerklärt vom IBKR-Bericht ab. "
            "Details im Bereich Rechenwege.",
            'rechenwege',
        ))

    occ_renames = audit.get('occ_rename_matches', []) or []
    if occ_renames:
        notices.append(_notice(
            'occ_rename_matches', 'transparenz', 'normal',
            'Kapitalmaßnahmen zugeordnet',
            f"{len(occ_renames)} Options-Serienumbenennung(en)/Split(s) "
            "wurden über die IBKR-Kontraktidentität zugeordnet, damit die "
            "Prämie nur einmal versteuert wird.",
            'rechenwege', len(occ_renames), occ_renames,
        ))

    split_adjustments = [
        item for item in (audit.get('stock_split_adjustments', []) or [])
        if item.get('status') == 'umgerechnet'
    ]
    if split_adjustments:
        notices.append(_notice(
            'stock_split_adjustments', 'transparenz', 'normal',
            'Aktiensplit bei Andienungen berücksichtigt',
            f"{len(split_adjustments)} Stillhalter-Korrektur(en) wurden auf "
            "die Stückzahlen nach einem Aktiensplit umgerechnet, damit die "
            "Prämie nur einmal versteuert wird.",
            'rechenwege', len(split_adjustments), split_adjustments,
        ))

    aliases = audit.get('underlying_symbol_aliases', {}) or {}
    if aliases:
        notices.append(_notice(
            'underlying_symbol_aliases', 'transparenz', 'normal',
            'Symbol-Aliasse erkannt',
            f"{len(aliases)} Basiswert(e) mit mehreren IBKR-Schreibweisen "
            "wurden über conid/ISIN zusammengeführt.",
            'rechenwege', len(aliases), sorted(aliases.items()),
        ))

    dropped_corr = audit.get('stillhalter_corrections_dropped', []) or []
    if dropped_corr:
        notices.append(_notice(
            'stillhalter_corrections_dropped', 'prueffall', 'kritisch',
            'Stillhalter-Korrektur nicht zuordenbar',
            f"{len(dropped_corr)} Prämien-Korrektur(en) konnten keinem "
            "Basiswert-Trade zugeordnet werden. Es wurde nichts korrigiert; "
            "die Prämie kann im Ergebnis des Basiswerts doppelt enthalten "
            "sein. Trade-Details prüfen.",
            'prueffaelle', len(dropped_corr), dropped_corr,
        ))

    open_short = audit.get('stillhalter_open_short', []) or []
    if open_short:
        notices.append(_notice(
            'stillhalter_open_short', 'transparenz', 'normal',
            'Offene Short-Positionen aus Andienungen',
            f"{len(open_short)} Andienung(en) führten zu offenen "
            "Short-Positionen (PnL unrealisiert, keine Korrektur nötig). "
            "Beim Folgejahr-Lauf dieses XML als Historie mitladen.",
            'rechenwege', len(open_short), open_short,
        ))

    future_corrections = audit.get('future_assignment_corrections', []) or []
    if future_corrections:
        total_eur = sum(
            float(c.get('amount_eur') or 0) for c in future_corrections)
        notices.append(_notice(
            'future_assignment_corrections', 'transparenz', 'normal',
            'Future-Optionen: Prämie aus Future-Ergebnis herausgerechnet',
            f"{len(future_corrections)} Andienung(en) von Future-Optionen: IBKR "
            "hatte die Stillhalterprämie in die Kostenbasis des gelieferten "
            "Futures eingebettet. Das realisierte Future-Ergebnis wurde um "
            f"{fmt_de(total_eur)} EUR bereinigt, damit die Prämie nur einmal in "
            "Topf 2 steht. Andienungsgebühren bleiben Anschaffungsnebenkosten "
            "des Futures. Details im Bereich Rechenwege.",
            'rechenwege', len(future_corrections), future_corrections,
        ))

    return notices


def notice_counts(notices):
    prueffaelle = [n for n in notices if n['class'] == 'prueffall']
    critical = [n for n in prueffaelle if n['severity'] == 'kritisch']
    return {
        'prueffaelle': len(prueffaelle),
        'kritisch': len(critical),
        'transparenz': sum(1 for n in notices if n['class'] == 'transparenz'),
    }


# ── Hinweise zum Eintragen ───────────────────────────────────────────────────

# Was die ELSTER-Hilfe mit „Stillhalterprämien und Termingeschäfte“ meint.
DERIVATIVE_LABELS = frozenset(
    {'Stillhalterprämien'} | {calculate_tax_report.TOPF2_CAT_LABELS[category]
                              for category in ('OPT', 'FUT', 'CFD')})


def build_entry_notes(report, final):
    """Was beim Übertragen in ELSTER zu beachten ist, als (Titel, Text).

    Belege: Vordruck 2025 (Felder mit und ohne Cent), ELSTER-Hilfe 2025 und
    2026 zur Anlage KAP (Sparer-Pauschbetrag, Zeilen 4 bis 6, Zeilen 21, 24 und
    25 im Jahr 2026), ELSTER-Forum (Fehlermeldung ohne Antrag zu Zeile 7).
    """
    year = report.get('tax_year')
    z = calculate_tax_report.kap_zeilen(year)
    has_line_7 = abs(final['zeile_7']) > 0.01
    tax_lines = (f"den Zeilen {z[37]}, {z[38]} und {z[41]}" if has_line_7
                 else f"Zeile {z[41]}")
    notes = [('Volle Euro', (
        "Erträge, Gewinne und Verluste in allen Anlagen ohne Cent eintragen, "
        f"Steuerbeträge in {tax_lines} mit Cent. Runden ist zu eigenen Gunsten "
        "üblich: Erträge und Gewinne abrunden, Verluste in "
        f"Zeile {z[22]} und {z[23]} aufrunden. Ein Minus wird dabei größer, "
        "aus -100,40 wird -101."
    ))]
    if has_line_7:
        notes.append(('Zeile 7 braucht einen Antrag', (
            "Ohne Haken in Zeile 4, 5 oder 6 meldet ELSTER einen Fehler. "
            "Kirchensteuerpflichtige haken Zeile 6 an, weil keine "
            "Kirchensteuer einbehalten wurde. Sonst kommen Zeile 5 "
            "(Überprüfung des Steuereinbehalts) oder Zeile 4 "
            "(Günstigerprüfung für sämtliche Kapitalerträge, bei "
            "Zusammenveranlagung für beide) in Frage. Mit Zeile 5 sind "
            f"Zeile {z[16]} und {z[17]} beide auszufüllen, notfalls mit 0."
        )))
    notes.append(('Sparer-Pauschbetrag angeben, auch wenn er 0 ist', (
        "Gemeint ist der Teil, den andere Banken über Freistellungsaufträge "
        f"schon genutzt haben. Er gehört in Zeile {z[17]}, wenn deren Erträge "
        f"nicht in dieser Anlage KAP stehen, sonst in Zeile {z[16]}. Ohne "
        f"Freistellungsauftrag steht in Zeile {z[17]} eine 0. Mit "
        "Günstigerprüfung (Zeile 4) müssen auch die Erträge der anderen Banken "
        f"in die Anlage KAP. Zeile {z[17]} bleibt dann leer, und der Betrag "
        f"oder die 0 gehört in Zeile {z[16]}."
    )))
    if year == 2026 and DERIVATIVE_LABELS & set(report['topf2_by_category']):
        notes.append(('Optionen, Futures und CFDs nicht in Zeile 21, 24 oder 25', (
            "Die ELSTER-Hilfe 2026 nennt diese Zeilen noch für "
            "Stillhalterprämien, Termingeschäfte und wertlos ausgebuchte "
            "Wertpapiere. Im Formular 2026 stehen dort Prozess- und "
            "Verzugszinsen sowie Erträge aus Darlehen an nahestehende "
            f"Personen. Prämien, Gewinne und Verluste sind in Zeile {z[19]} "
            f"enthalten, die Verluste zusätzlich in Zeile {z[22]}."
        )))
    return notes


# ── View model assembly ──────────────────────────────────────────────────────

def build_view_model(d, domain, context=None):
    """Alles, was die Seiten und Exporte lesen; der Report bleibt unverändert.

    ``d``: zusammengeführter Report NACH confirm_funds.
    ``domain``: {'toggles', 'etf_overrides', 'preview'} der Sitzung.
    ``context``: Angaben zum Upload für collect_notices.
    """
    ctx = dict(context or {})
    availability = toggle_availability(d)
    toggles = effective_toggles(domain.get('toggles'), availability)
    final = build_final_values(d, toggles)

    etf_by_isin = d['kap_inv']['etf_by_isin']
    has_kap_inv_page = bool(etf_by_isin) and toggles['invstg']
    kap_inv_form = calculate_tax_report.build_kap_inv_form(
        etf_by_isin,
        d['fx_correction_kap_inv_by_isin'],
        d['kap_inv']['etf_unknown_isins'],
        include_tageskurs=toggles['tageskurs'],
    ) if has_kap_inv_page else {}
    no_invstg_summary = calculate_tax_report.get_no_invstg_summary(
        d, include_tageskurs=toggles['tageskurs'],
    )
    partnership_summary = build_partnership_summary(
        d, include_tageskurs=toggles['tageskurs'],
    )

    anlage_so = d.get('anlage_so', {}) or {}
    has_so_data = bool(anlage_so.get('by_isin'))

    ctx.update({
        'kap_inv_form': kap_inv_form,
        'invstg_on': toggles['invstg'],
        'tageskurs_on': toggles['tageskurs'],
        'zufluss_on': toggles['zufluss'],
    })
    notices = collect_notices(d, ctx)
    counts = notice_counts(notices)

    has_so_page = has_so_data or bool(d.get('anlage_so_overrides_applied'))
    # Interactive assumptions never enter the booked values or export cache.
    preview = None
    if ctx.get('preview'):
        # Critical Prüffälle stay next to the estimate instead of hiding it.
        # compare() adds the FX gap itself, as a short text; the full note
        # stays in Prüffälle.
        prueffaelle = [f"{n['title']}: {n['body']}" for n in notices
                       if n['class'] == 'prueffall' and n['severity'] == 'kritisch'
                       and n['id'] != 'fx_currency_unresolved']
        # Nur bei bewusst ausgeschaltetem Schalter: Ein nicht verfügbarer
        # Toggle wirkt ebenfalls als aus, ändert aber nichts an final.
        if (availability.get('zufluss') and not toggles['zufluss']
                and _prior_year_open_shorts(d)):
            prueffaelle.append(ZUFLUSS_OFF_PREVIEW_CAUTION)
        estimate_values = tax_preview.withholding_for_estimate(
            final, d, etf_by_isin if toggles['invstg'] else {})
        preview = tax_preview.compare(
            estimate_values, ctx['preview'], domain.get('preview', {}), prueffaelle,
            fx_caution=fx_preview_caution(d),
        )
    pages = visible_pages(has_kap_inv_page, has_so_page, bool(preview))

    etf_overrides = domain.get('etf_overrides') or {}
    input_key = ctx.get('input_key', '')
    view_key = build_view_key(
        input_key, toggles, etf_overrides,
        sorted(etf_overrides.keys()),
    )

    return {
        'final': final,
        'preview': preview,
        # Ein Teiljahr wird nicht eingetragen.
        'entry_notes': [] if preview else build_entry_notes(d, final),
        'toggles': toggles,
        'toggle_availability': availability,
        'kap_inv_form': kap_inv_form,
        'no_invstg_summary': no_invstg_summary,
        'partnership_summary': partnership_summary,
        'anlage_so': anlage_so,
        'has_so_data': has_so_data,
        'notices': notices,
        'notice_counts': counts,
        'visible_pages': pages,
        'view_key': view_key,
    }


def build_per_account_finals(reports, toggles):
    """Endwerte je Konto, mit denselben Schaltern wie die Gesamtsicht."""
    return [build_final_values(
        report, effective_toggles(toggles, toggle_availability(report)))
        for report in reports]


# ── Navigation ───────────────────────────────────────────────────────────────

PAGES = (
    ('overview', 'Übersicht'),
    ('preview', 'Steuervorschau'),
    ('kap', 'Anlage KAP'),
    ('kap_inv', 'Anlage KAP-INV'),
    ('anlage_so', 'Anlage SO'),
    ('prueffaelle', 'Prüffälle'),
    ('rechenwege', 'Rechenwege'),
    ('export', 'Export'),
)


def visible_pages(has_kap_inv, has_anlage_so, has_preview=False):
    """Ordered page ids for the sidebar. KAP-INV and Anlage SO are
    conditional; Prüffälle stays visible even with zero cases."""
    pages = []
    for page_id, _label in PAGES:
        if page_id == 'preview' and not has_preview:
            continue
        if page_id == 'kap_inv' and not has_kap_inv:
            continue
        if page_id == 'anlage_so' and not has_anlage_so:
            continue
        pages.append(page_id)
    return pages


def page_label(page_id):
    for pid, label in PAGES:
        if pid == page_id:
            return label
    return page_id


def normalize_nav(nav, visible):
    """Validated nav state: an id pointing at a hidden/unknown page falls
    back atomically to the overview."""
    if nav in visible:
        return nav
    return 'overview'
