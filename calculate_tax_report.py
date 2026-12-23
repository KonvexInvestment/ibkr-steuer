
import csv
import io
import itertools
import math
import os
import re
import sys
from datetime import datetime, timedelta
from collections import Counter, defaultdict, deque

from ibkr_dates import (
    covers_year_start,
    normalize_ibkr_datetime,
    normalize_ibkr_row,
    parse_ibkr_date,
    periods_connect,
    unsupported_date_fields,
)


class IncompleteReportError(ValueError):
    """Missing evidence would change booked tax amounts."""


class FxCurrencyError(IncompleteReportError):
    """FX-Ergebnisse haben keine fuer diesen Rechenpfad belegte Einheit."""


def load_csv(filepath):
    if not os.path.exists(filepath):
        return []
    with open(filepath, 'r', encoding='utf-8') as f:
        rows = list(csv.DictReader(f))

    invalid_fields = defaultdict(int)
    for row in rows:
        for field in unsupported_date_fields(row):
            invalid_fields[field] += 1
    if invalid_fields:
        details = ', '.join(
            f'{field}: {count}' for field, count in sorted(invalid_fields.items())
        )
        raise ValueError(
            f"Nicht unterstütztes IBKR-Datumsformat in "
            f"{os.path.basename(filepath)} ({details}). Erwartet werden "
            f"YYYY-MM-DD oder YYYYMMDD, optional mit IBKR-Uhrzeit."
        )
    return [normalize_ibkr_row(row) for row in rows]


def parse_date(date_str):
    """Parst ISO- und kompakte IBKR-Datumsfelder.

    Liefert None fuer leere/unparsbare Werte — Aufrufer behandeln None als
    "kein Datum". Nur erwartbare Parse-Fehler werden gefangen; System-
    Exceptions (KeyboardInterrupt etc.) laufen durch.
    """
    return parse_ibkr_date(date_str)


def fmt_de(value, decimals=2, signed=False):
    """Zahl in deutscher Schreibweise (1.234,56); signed=True mit Pluszeichen."""
    s = f"{value:{'+' if signed else ''},.{decimals}f}"
    return s.replace(',', 'X').replace('.', ',').replace('X', '.')


def _so_one_year_later(open_date):
    """Return the last taxable day, February 28 for leap-day purchases."""
    try:
        return open_date.replace(year=open_date.year + 1)
    except ValueError:
        return open_date.replace(year=open_date.year + 1, day=28)


def safe_float(val, default=0.0):
    """Convert to float, returning default for empty strings or None."""
    if val is None or val == '':
        return default
    return float(val)


# --- Instrumentenkategorien: Single Source fuer alle Routing-Stellen -------
#
# Topf 2 (§20 Abs. 6 EStG, BMF Rn. 118): Termingeschaefte und sonstige
# Kapitalforderungen. Aktien (STK) laufen ueber einen eigenen Zweig, weil dort
# die ETF-/InvStG-Erkennung greift.
#   WAR = Optionsscheine (verbriefte Kapitalforderungen, §20 Abs. 1 Nr. 7
#         und Abs. 2 S. 1 Nr. 7 EStG; kein Termingeschaeft, BMF Rn. 8 f.)
#   CFD = Contracts for Difference (Termingeschaeft, §20 Abs. 2 S. 1 Nr. 3 EStG)
TOPF2_ASSET_CATEGORIES = frozenset({
    'OPT', 'FUT', 'FOP', 'FSFOP', 'BILL', 'BOND', 'WAR', 'CFD',
})

TOPF2_CAT_LABELS = {
    'OPT': 'Optionen', 'FOP': 'Optionen', 'FSFOP': 'Optionen',
    'FUT': 'Futures', 'BILL': 'T-Bills', 'BOND': 'Anleihen',
    'WAR': 'Optionsscheine', 'CFD': 'CFDs',
}

PARTNERSHIP_TOPF2_LABEL = 'US-Personengesellschaften (LP/PTP)'

# Kategorien, die hier bewusst NICHT geroutet werden und deshalb keine
# Warnung ausloesen: CASH sind Devisenumsaetze, deren Ergebnis die FX-Engine
# separat als Fremdwaehrungsgewinn erfasst (§20 Abs. 2 S. 1 Nr. 7 EStG).
# Eine Zuordnung hier waere Doppelzaehlung.
KNOWN_UNROUTED_ASSET_CATEGORIES = frozenset({'CASH'})


# --- StmtFunds-activityCodes: Single Source fuer den Ertrags-Filter --------
#
# Codes mit Ertragswirkung. Reihenfolge der Behandlung siehe Funds-Loop.
INCOME_ACTIVITY_CODES = frozenset({
    'DIV', 'PIL', 'INTR', 'CINT', 'INTP', 'DINT', 'CFD', 'FRTAX', 'WHT',
})

# Bewusst uebersprungen, weil das steuerliche Ergebnis an anderer Stelle
# entsteht: Trade-Settlements (BUY/SELL/ADJ/ASSIGN/EXE) laufen ueber
# trades.csv, Devisenumsaetze (FOREX) ueber die FX-Engine, Ein- und
# Auszahlungen (DEP/WITH) sind keine Ertraege.
#   CORP = Nominalrueckzahlungen aus Kapitalmassnahmen, in echten Daten
#   T-Bill-Maturities; der Ertrag daraus kommt aus dem BILL-Pfad. Achtung:
#   Return of Capital laeuft ebenfalls hier durch und ist noch offen (#58).
KNOWN_IGNORED_ACTIVITY_CODES = frozenset({
    '', 'BUY', 'SELL', 'ADJ', 'DEP', 'WITH', 'FOREX', 'ASSIGN', 'EXE', 'CORP',
})

# Laufende Gebuehren und darauf erhobene Umsatzsteuer. Fliessen nicht in die
# Ertragsrechnung, werden aber nachrichtlich summiert.
FEE_ACTIVITY_CODES = frozenset({'OFEE', 'STAX'})

# IBKR meldet TTAX als separat von Trades gebuchte Transaktionssteuer. Solche
# unmittelbaren Transaktionskosten sind grundsaetzlich nach §20 Abs. 4 EStG
# ergebniswirksam. Eindeutige Trade-/Lot-Matches werden unten automatisch
# verarbeitet; nicht eindeutig zuordenbare Zeilen bleiben sichtbare Prueffaelle.
MANUAL_REVIEW_ACTIVITY_CODES = frozenset({'TTAX'})


def register_unrouted_category(registry, category, pnl_eur, symbol='', source='trades'):
    """Sammelt realisierte PnL, die in keinen Topf geroutet wurde.

    Ohne diesen Guard verschwinden unbekannte IBKR-assetCategories (WAR und
    CFD waren solche Faelle) still aus der Berechnung: kein Topf, keine Zeile,
    keine Warnung. `registry` wird in-place ergaenzt und landet als
    `audit['unrouted_asset_categories']` im Report.
    """
    label = (category or '').strip() or '(leer)'
    if label in KNOWN_UNROUTED_ASSET_CATEGORIES:
        return registry
    entry = registry.setdefault(label, {
        'category': label,
        'count': 0,
        'pnl_eur': 0.0,
        'symbols': [],
        'sources': [],
    })
    entry['count'] += 1
    entry['pnl_eur'] += pnl_eur
    sym = (symbol or '').strip()
    if sym and sym not in entry['symbols']:
        entry['symbols'].append(sym)
    if source and source not in entry['sources']:
        entry['sources'].append(source)
    return registry


def register_unhandled_activity_code(registry, code, amount_eur, description=''):
    """Sammelt StmtFunds-Codes ohne sichere automatische Behandlung.

    Gegenstueck zu `register_unrouted_category` auf der Cash-Seite: der
    Ertrags-Filter uebersprang unbekannte Codes bisher wortlos. Auch bekannte
    Prueffaelle wie TTAX landen hier, wenn eine belastbare Topf-Zuordnung fehlt.
    """
    label = (code or '').strip() or '(leer)'
    entry = registry.setdefault(label, {
        'code': label,
        'count': 0,
        'amount_eur': 0.0,
        'descriptions': [],
    })
    entry['count'] += 1
    entry['amount_eur'] += amount_eur
    desc = (description or '').strip()
    if desc and len(entry['descriptions']) < 3 and desc not in entry['descriptions']:
        entry['descriptions'].append(desc)
    return registry


def calculate_tageskurs_gross_adjustment(pnl_before_tageskurs, fx_delta):
    """Split one lot's FX delta after all prior lot corrections.

    The returned gain/loss adjustments always add up to ``fx_delta``. Losses
    use the internal negative sign convention.
    """
    pnl_before_tageskurs = safe_float(pnl_before_tageskurs)
    fx_delta = safe_float(fx_delta)
    pnl_after_tageskurs = pnl_before_tageskurs + fx_delta
    gain_adjustment = (
        max(pnl_after_tageskurs, 0.0)
        - max(pnl_before_tageskurs, 0.0)
    )
    loss_adjustment = (
        min(pnl_after_tageskurs, 0.0)
        - min(pnl_before_tageskurs, 0.0)
    )
    return {
        'pnl_before_tageskurs': pnl_before_tageskurs,
        'pnl_after_tageskurs': pnl_after_tageskurs,
        'gain_adjustment': gain_adjustment,
        'loss_adjustment': loss_adjustment,
    }


def validate_tageskurs_gross_adjustments(by_topf, gain_adjustments,
                                         loss_adjustments, tolerance=1e-7):
    """Raise when a topf's gross adjustments no longer reconcile to its net."""
    for topf in set(by_topf) | set(gain_adjustments) | set(loss_adjustments):
        net = safe_float(by_topf.get(topf, 0.0))
        gross_sum = (
            safe_float(gain_adjustments.get(topf, 0.0))
            + safe_float(loss_adjustments.get(topf, 0.0))
        )
        if abs(gross_sum - net) > tolerance:
            raise RuntimeError(
                f'Tageskurs-Bruttoaufteilung inkonsistent für {topf}: '
                f'Gewinnkorrektur {gain_adjustments.get(topf, 0.0):.8f} + '
                f'Verlustkorrektur {loss_adjustments.get(topf, 0.0):.8f} '
                f'!= Nettokorrektur {net:.8f}'
            )


def get_withholding_tax_for_reporting(signed_cash_amount):
    """Convert IBKR's signed tax cash flow to the report sign convention.

    IBKR records tax deductions as negative cash flows and refunds as positive
    cash flows. The tax report uses the inverse sign: creditable tax is positive,
    while a net refund remains negative and must not become a new tax credit.
    """
    signed_cash_amount = safe_float(signed_cash_amount)
    return 0.0 if signed_cash_amount == 0 else -signed_cash_amount

def get_kap_inv_wht_for_reporting(kap_inv):
    """Return creditable fund withholding tax, with legacy fallback."""
    if not kap_inv:
        return 0.0
    if 'etf_wht_anrechenbar_eur' in kap_inv:
        return safe_float(kap_inv.get('etf_wht_anrechenbar_eur'))
    return safe_float(kap_inv.get('etf_wht_eur'))


def get_kap_line_41_for_reporting(report_data, invstg_enabled=True):
    """Return Anlage KAP line 41 without double-counting fund tax."""
    report_data = report_data or {}
    kap_inv = report_data.get('kap_inv') or {}
    fund_credit = get_kap_inv_wht_for_reporting(kap_inv)
    if 'zeile_41_withholding_tax_eur' in report_data:
        total = safe_float(report_data.get('zeile_41_withholding_tax_eur'))
    else:
        # Legacy reports stored only non-fund tax in withholding_tax_eur.
        total = safe_float(report_data.get('withholding_tax_eur')) + fund_credit
    if invstg_enabled:
        return total
    return (
        total
        - fund_credit
        + safe_float(kap_inv.get('etf_wht_eur'))
    )


# Mehrere Konten: Zahlen addieren, Listen aneinanderhängen, Wörterbücher
# feldweise, Texte und Kennzeichen müssen gleich sein. Nur Felder, für die das
# nicht passt, stehen hier (Schlüssel = Feldname auf jeder Ebene des Reports).
_MERGE_RULES = {
    'tax_year': 'same', 'tfs_rate': 'same',
    'fx_source': lambda pair: pair[0] if pair[0] == pair[1] else 'mixed',
    'has_trade_price': all, 'xml_has_fx_data': all, 'fx_has_prior_data': all,
    'fx_has_negative_balance': any, 'has_negative_balance': any,
    'csv_raw_only': any, 'ecb_rates_used': any,
    'days_negative': max, 'usd_to_eur_rates_count': max,
    # Gemeinsame Einträge nur einmal.
    'account_ids': 'union', 'all_traded_etf_isins': 'union',
    'etf_unknown_isins': 'union', 'anlage_so_overrides_applied': 'union',
    'no_invstg_overrides_applied': 'union', 'underlying_symbol_aliases': 'union',
    'required_documents': 'union', 'sources': 'union', 'symbols': 'union',
    'descriptions': 'union',
    # Listen mit einem Eintrag je Schlüssel.
    'unhandled_activity_codes': 'code', 'unrouted_asset_categories': 'category',
    'classification_review_items': 'isin',
}


def _merge_values(name, a, b, path):
    rule = _MERGE_RULES.get(name)
    if callable(rule):
        return rule((a, b))
    if type(a) is not type(b) and {type(a), type(b)} != {int, float}:
        raise TypeError(f'Mehrkonten-Merge {path}: '
                        f'{type(a).__name__} und {type(b).__name__}')
    if isinstance(a, dict):
        merged = {**a, **b}
        for key in a.keys() & b.keys():
            merged[key] = _merge_values(
                name if rule == 'union' else key, a[key], b[key], f'{path}.{key}')
        return merged
    if isinstance(a, list):
        if rule == 'union':
            return list(dict.fromkeys(a + b))
        if rule:
            left, right = ({item[rule]: item for item in items} for items in (a, b))
            return list(_merge_values('', left, right, path).values())
        return a + b
    if isinstance(a, (int, float)) and not isinstance(a, bool) and rule != 'same':
        return a + b
    if a != b:
        raise ValueError(f'Mehrkonten-Merge {path}: {a!r} und {b!r}')
    return a


def merge_report_data(reports):
    """Ein Report über alle Konten; die Einzelreports bleiben unverändert.

    Neue Felder brauchen keine Regel, solange Addieren und Aneinanderhängen
    passen. Widersprüchliche Texte brechen ab, statt den Wert des ersten
    Kontos zu zeigen.
    """
    merged = reports[0]
    for report in reports[1:]:
        merged = _merge_values('', merged, report, 'report')
    if len(reports) > 1:
        merged['trade_details'].sort(
            key=lambda row: row.get('dateTime') or row.get('reportDate') or 'zzzz')
    return merged


def calculate_creditable_foreign_tax(gross_distribution, tax_withheld,
                                     tax_refunded=0.0, tfs_rate=0.0,
                                     treaty_rate=None):
    """Calculate creditable foreign tax for one fund distribution event.

    Inputs use positive amounts for the gross distribution, tax withheld and
    tax refunded. The returned credit uses the tax-report sign convention:
    positive for creditable tax and negative for a refund surplus.
    """
    gross_distribution = max(safe_float(gross_distribution), 0.0)
    tax_withheld = max(safe_float(tax_withheld), 0.0)
    tax_refunded = max(safe_float(tax_refunded), 0.0)
    tfs_rate = min(max(safe_float(tfs_rate), 0.0), 1.0)
    treaty_rate = None if treaty_rate is None else max(safe_float(treaty_rate), 0.0)

    taxable_distribution = gross_distribution * (1.0 - tfs_rate)
    german_cap = taxable_distribution * 0.25
    treaty_cap = gross_distribution * treaty_rate if treaty_rate is not None else None
    net_foreign_tax = tax_withheld - tax_refunded

    if net_foreign_tax < 0:
        # A refund surplus corrects prior credited tax in the refund year. It
        # must stay negative and must never become a new positive tax credit.
        creditable_tax = net_foreign_tax
    elif gross_distribution <= 0:
        # With no matched positive income there is no defensible current-event
        # cap for a tax deduction. Keep the raw row visible for manual review.
        creditable_tax = 0.0
    else:
        caps = [net_foreign_tax, german_cap]
        # Cent-/FX-Rundungstoleranz: IBKR behaelt den DBA-Satz in der
        # Handelswaehrung ein; nach EUR-Umrechnung und Cent-Rundung kann der
        # Einbehalt um Zehntel-Cents ueber gross_EUR x Satz liegen. Nur echte
        # Ueberschreitungen (> 2 Cent) deuten auf einen Erstattungsanspruch
        # und kappen die Anrechnung.
        if treaty_cap is not None and net_foreign_tax > treaty_cap + 0.02:
            caps.append(treaty_cap)
        creditable_tax = min(caps)

    excess_tax = max(net_foreign_tax - max(creditable_tax, 0.0), 0.0)
    if gross_distribution <= 0 and net_foreign_tax < 0:
        status = 'unmatched_refund'
    elif gross_distribution <= 0 and net_foreign_tax > 0:
        status = 'unmatched_withholding'
    elif net_foreign_tax < 0:
        status = 'refund_exceeds_withholding'
    elif net_foreign_tax == 0:
        status = 'fully_refunded'
    elif treaty_rate is None:
        status = 'dba_unverified'
    elif excess_tax > 0.005:
        status = 'capped_review_refund'
    else:
        status = 'matched'

    return {
        'gross_distribution_eur': gross_distribution,
        'taxable_distribution_eur': taxable_distribution,
        'tax_withheld_eur': tax_withheld,
        'tax_refunded_eur': tax_refunded,
        'net_foreign_tax_eur': net_foreign_tax,
        'german_cap_eur': german_cap,
        'treaty_rate': treaty_rate,
        'treaty_cap_eur': treaty_cap,
        'creditable_tax_eur': creditable_tax,
        'excess_tax_eur': excess_tax,
        'status': status,
        'review_required': status not in ('matched', 'fully_refunded'),
    }


def recalculate_kap_inv_wht(etf_by_isin, treaty_rate_getter=None):
    """Recalculate event-level fund tax after a TFS/classification change.

    The function mutates the per-ISIN dictionaries so the UI manual override
    and the core calculation use exactly the same cap logic.
    """
    if treaty_rate_getter is None:
        from etf_classification import get_foreign_tax_treaty_rate
        treaty_rate_getter = get_foreign_tax_treaty_rate

    total_creditable = 0.0
    all_events = []
    review_items = []
    for isin, data in (etf_by_isin or {}).items():
        if 'classification' in data and data.get('classification') is None:
            data['wht_anrechenbar'] = 0.0
            for event in data.get('wht_events') or []:
                net_foreign_tax = (
                    safe_float(event.get('tax_withheld_eur'))
                    - safe_float(event.get('tax_refunded_eur'))
                )
                event.update({
                    'isin': isin,
                    'taxable_distribution_eur': 0.0,
                    'net_foreign_tax_eur': net_foreign_tax,
                    'german_cap_eur': 0.0,
                    'treaty_rate': None,
                    'treaty_cap_eur': None,
                    'creditable_tax_eur': 0.0,
                    'excess_tax_eur': max(net_foreign_tax, 0.0),
                    'excess_offset_eur': 0.0,
                    'status': 'classification_unconfirmed',
                    'review_required': True,
                })
                all_events.append(event)
                review_items.append(event)
            continue
        tfs_rate = safe_float(data.get('tfs_rate'))
        events = data.get('wht_events') or []
        isin_events = []
        for event in events:
            result = calculate_creditable_foreign_tax(
                event.get('gross_distribution_eur'),
                event.get('tax_withheld_eur'),
                event.get('tax_refunded_eur'),
                tfs_rate,
                treaty_rate_getter(isin),
            )
            event.update(result)
            event['isin'] = isin
            event['excess_offset_eur'] = 0.0
            isin_events.append(event)

        # Erstattungsueberschuesse zuerst gegen die NICHT angerechneten
        # Ueberhaenge (excess_tax) derselben ISIN verrechnen: eine Erstattung
        # des ohnehin nicht angerechneten Teils darf die Anrechnung nicht
        # kuerzen. Erst ein darueber hinausgehender Rest reduziert Zeile 41.
        excess_pool = sum(e['excess_tax_eur'] for e in isin_events)
        for event in isin_events:
            if event['creditable_tax_eur'] < 0 and excess_pool > 0.005:
                offset = min(-event['creditable_tax_eur'], excess_pool)
                event['excess_offset_eur'] = offset
                event['creditable_tax_eur'] += offset
                excess_pool -= offset
                if event['creditable_tax_eur'] >= -0.005:
                    event['status'] = 'refund_offsets_excess'

        isin_creditable = 0.0
        for event in isin_events:
            isin_creditable += event['creditable_tax_eur']
            all_events.append(event)
            if event['review_required']:
                review_items.append(event)
        # Per-ISIN legacy field retains IBKR's signed-cash convention.
        data['wht_anrechenbar'] = -isin_creditable
        total_creditable += isin_creditable

    return {
        'creditable_tax_eur': total_creditable,
        'events': all_events,
        'review_items': review_items,
    }


def calculate_legacy_kap_inv_wht(etf_by_isin):
    """Return the pre-DBA fund-tax calculation.

    Before the event-level DBA beta, fund withholding tax was reduced only by
    the fund's Teilfreistellung rate. Keep that stable behavior as the default
    and expose the more granular treaty/refund logic only through an explicit
    opt-in.
    """
    signed_creditable_tax = 0.0
    for data in (etf_by_isin or {}).values():
        if 'classification' in data and data.get('classification') is None:
            data['wht_anrechenbar'] = 0.0
            continue
        tfs_rate = min(max(safe_float(data.get('tfs_rate')), 0.0), 1.0)
        signed_amount = safe_float(data.get('wht')) * (1.0 - tfs_rate)
        data['wht_anrechenbar'] = signed_amount
        signed_creditable_tax += signed_amount

    return {
        'creditable_tax_eur': get_withholding_tax_for_reporting(
            signed_creditable_tax
        ),
        'events': [],
        'review_items': [],
    }


def calculate_kap_inv_wht_for_mode(etf_by_isin, dba_wht_beta_enabled=False,
                                   treaty_rate_getter=None):
    """Select stable legacy or optional event-level DBA fund-tax logic."""
    if not dba_wht_beta_enabled:
        return calculate_legacy_kap_inv_wht(etf_by_isin)
    return recalculate_kap_inv_wht(
        etf_by_isin,
        treaty_rate_getter=treaty_rate_getter,
    )


def compare_kap_inv_wht_modes(etf_by_isin_pools, treaty_rate_getter=None):
    """Compare standard vs. DBA beta fund-tax PER ACCOUNT, then sum.

    The report calculation runs each account separately and adds the finished
    results. The comparison must do the same: recalculating the beta on a
    merged event pool would offset refunds of one account against uncredited
    excess of another (non-linear) and overstate the beta value. All work
    happens on deep copies; neither events nor wht_anrechenbar of the caller
    are mutated.
    """
    import copy

    standard_total = 0.0
    beta_total = 0.0
    for pool in (etf_by_isin_pools or []):
        if not pool:
            continue
        standard_total += calculate_legacy_kap_inv_wht(
            copy.deepcopy(pool)
        )['creditable_tax_eur']
        beta_total += recalculate_kap_inv_wht(
            copy.deepcopy(pool),
            treaty_rate_getter=treaty_rate_getter,
        )['creditable_tax_eur']

    return {
        'standard_eur': standard_total,
        'beta_eur': beta_total,
        'difference_eur': beta_total - standard_total,
    }


# Interne Event-Status → verstaendliche Anzeige-Texte. Unbekannte kuenftige
# Status duerfen nicht verschwinden (lesbarer Fallback in der Getter-Funktion).
WHT_EVENT_STATUS_LABELS = {
    'matched': 'Zugeordnet',
    'fully_refunded': 'Vollständig erstattet',
    'dba_unverified': 'DBA-Höchstsatz nicht belegt',
    'capped_review_refund': 'Höchstbetrag überschritten; Erstattungsanspruch prüfen',
    'refund_offsets_excess': 'Erstattung mit nicht angerechnetem Überhang verrechnet',
    'unmatched_refund': 'Zeitversetzte Erstattung; Bezugszufluss nicht im aktuellen Datensatz',
    'unmatched_withholding': 'Steuereinbehalt ohne zugeordneten Zufluss',
    'refund_exceeds_withholding': 'Erstattung übersteigt den Einbehalt des Ereignisses',
    'classification_unconfirmed': 'Fondsart nicht bestätigt; keine Anrechnung',
}


def get_wht_event_status_label(status):
    """Translate an internal event status into user-facing German text."""
    label = WHT_EVENT_STATUS_LABELS.get(status)
    if label:
        return label
    return f'Prüfen (interner Status: {status})' if status else 'Prüfen (ohne Status)'


def format_german_date(iso_date):
    """Format a supported IBKR date as ``DD.MM.YYYY``."""
    parsed = parse_date(iso_date)
    if parsed is None:
        return ''
    return parsed.strftime('%d.%m.%Y')


def build_wht_review_rows(review_items, etf_by_isin=None):
    """Prepare display rows for the withholding-tax review table.

    Separates the booking date (report_dates; determines the tax year) from
    the historical entitlement date (date; e.g. the 2023 distribution a 2024
    refund refers to). Product identity comes from etf_by_isin with a lookup
    fallback, never hard-coded.
    """
    etf_by_isin = etf_by_isin or {}
    rows = []
    for event in (review_items or []):
        isin = event.get('isin', '') or ''
        info = etf_by_isin.get(isin) or {}
        ticker = info.get('ticker')
        name = info.get('name')
        if not ticker or name is None:
            from etf_classification import get_etf_info
            lookup = get_etf_info(isin) or {}
            ticker = ticker or lookup.get('ticker') or (isin[:12] if isin else '?')
            name = name if name else lookup.get('name', '')
        report_dates = sorted(set(event.get('report_dates') or []))
        booking = ', '.join(format_german_date(rd) for rd in report_dates)
        rows.append({
            'isin': isin,
            'ticker': ticker,
            'name': name or '',
            'product': f'{ticker} · {isin}' if isin else ticker,
            'booking_date': booking or '-',
            'entitlement_date': format_german_date(event.get('date')) or '-',
            'net_foreign_tax_eur': safe_float(event.get('net_foreign_tax_eur')),
            'german_cap_eur': safe_float(event.get('german_cap_eur')),
            'treaty_cap_eur': event.get('treaty_cap_eur'),
            'creditable_tax_eur': safe_float(event.get('creditable_tax_eur')),
            'status': event.get('status', ''),
            'status_label': get_wht_event_status_label(event.get('status', '')),
        })
    return rows


def build_topf2_breakdown(topf2_by_category, dividends_eur, interest_eur,
                          tageskurs_gain_adjustment=0.0,
                          tageskurs_loss_adjustment=0.0,
                          zufluss_adjustment=0.0):
    """Build an additive Topf-2 gain/loss reconciliation for reporting.

    Tageskurs adjustments are signed changes to the existing gross gain and
    loss columns. Keeping both components separate makes every displayed row
    add up to the reported gross totals as well as to the net Topf-2 amount.
    ``zufluss_adjustment`` is the signed Zufluss toggle effect, always in the
    loss column: negative when prior-year assignment premiums leave the tax
    year, positive when the toggle is off and the premium of prior-year
    closings comes back. The core books that closing correction as a loss of
    'Stillhalterprämien' (add_topf2_detail with a negative amount), so the
    positive adjustment cancels it there and both columns stay additive.
    """
    rows = []

    def add_row(label, gain, loss, is_adjustment=False):
        gain = safe_float(gain)
        loss = safe_float(loss)
        rows.append({
            'label': label,
            'gain': gain,
            'loss': loss,
            'net': gain + loss,
            'is_adjustment': is_adjustment,
        })

    add_row('Dividenden', max(safe_float(dividends_eur), 0.0),
            min(safe_float(dividends_eur), 0.0))
    add_row('Zinsen', max(safe_float(interest_eur), 0.0),
            min(safe_float(interest_eur), 0.0))

    for category, values in sorted((topf2_by_category or {}).items()):
        add_row(category, values.get('gain', 0.0), values.get('loss', 0.0))

    if abs(safe_float(zufluss_adjustment)) > 0.005:
        add_row('Zufluss-Anpassung', 0.0, zufluss_adjustment,
                is_adjustment=True)

    tk_gain = safe_float(tageskurs_gain_adjustment)
    tk_loss = safe_float(tageskurs_loss_adjustment)
    if abs(tk_gain) > 0.005 or abs(tk_loss) > 0.005:
        add_row('Tageskurs-Anpassung', tk_gain, tk_loss,
                is_adjustment=True)

    total_gain = sum(row['gain'] for row in rows)
    total_loss = sum(row['loss'] for row in rows)
    return {
        'rows': rows,
        'total_gain': total_gain,
        'total_loss': total_loss,
        'net': total_gain + total_loss,
    }


KAP_INV_FORM_MAPPING = {
    'aktienfonds': {
        'label': 'Aktienfonds', 'tfs_rate': 0.30,
        'distribution_line': 4, 'advance_lump_sum_line': 9, 'sale_line': 14,
    },
    'mischfonds': {
        'label': 'Mischfonds', 'tfs_rate': 0.15,
        'distribution_line': 5, 'advance_lump_sum_line': 10, 'sale_line': 17,
    },
    'immobilienfonds': {
        'label': 'Immobilienfonds', 'tfs_rate': 0.60,
        'distribution_line': 6, 'advance_lump_sum_line': 11, 'sale_line': 20,
    },
    'auslands_immobilienfonds': {
        'label': 'Auslands-Immobilienfonds', 'tfs_rate': 0.80,
        'distribution_line': 7, 'advance_lump_sum_line': 12, 'sale_line': 23,
    },
    'sonstiger_fonds': {
        'label': 'Sonstige Investmentfonds', 'tfs_rate': 0.00,
        'distribution_line': 8, 'advance_lump_sum_line': 13, 'sale_line': 26,
    },
}


def build_kap_inv_form(etf_by_isin, fx_by_isin=None, unknown_isins=None,
                       include_tageskurs=True):
    """Build the single source of truth for KAP-INV form lines.

    Form amounts are gross amounts before partial exemption. Taxable amounts
    are included only as a control calculation and are never direct form
    inputs. Sale amounts are explicitly preliminary until accumulated advance
    lump sums (Vorabpauschalen) are supplied in the later implementation phase.
    """
    fx_by_isin = fx_by_isin or {}
    unknown_isins = set(unknown_isins or ())
    line_totals = {}
    details = []
    blocked_isins = []
    blocked_details = []
    has_sale_activity = False

    def add_line(line, kind, classification, mapping, raw_amount, taxable_control):
        if abs(raw_amount) <= 0.005:
            return
        entry = line_totals.setdefault(line, {
            'line': line,
            'kind': kind,
            'fund_classification': classification,
            'fund_type': mapping['label'],
            'amount_raw_eur': 0.0,
            'taxable_control_eur': 0.0,
            'is_form_input': kind == 'distribution',
            'requires_advance_lump_sum_review': kind == 'sale',
        })
        entry['amount_raw_eur'] += raw_amount
        entry['taxable_control_eur'] += taxable_control

    negative_distribution_details = []
    reversal_without_distribution_details = []

    for isin, data in sorted((etf_by_isin or {}).items()):
        classification = data.get('classification')
        mapping = KAP_INV_FORM_MAPPING.get(classification)
        raw_distribution_net = safe_float(data.get('div'))
        # Zugeflossene und gezahlte Betraege trennen: nur zugeflossene
        # Ausschuettungen sind Formularwerte (amtliche KAP-INV-Hilfe);
        # gezahlte Dividenden/Ersatzzahlungen auf Short-Positionen werden
        # NICHT gegengerechnet, sondern als Prueffall ausgewiesen.
        # Legacy-Fallback ohne Komponenten-Tracking: Netto-Vorzeichen.
        if 'div_received' in data or 'div_paid' in data:
            raw_distribution = safe_float(data.get('div_received'))
            paid_distribution = safe_float(data.get('div_paid'))
        else:
            raw_distribution = max(raw_distribution_net, 0.0)
            paid_distribution = min(raw_distribution_net, 0.0)
        # Stornos (IBKR "... - Reversal") mindern die zugeflossene
        # Ausschuettung. Bleibt dabei ein negativer Rest, fehlt die
        # zugehoerige Ausschuettung im Steuerjahr (z.B. Ausschuettung am
        # 31.12., Storno im Januar gebucht). Die Ausschuettungszeile wird
        # dann nicht negativ; der Rest ist Prueffall statt stiller Saldierung.
        if raw_distribution < -0.005:
            reversal_without_distribution_details.append({
                'isin': isin,
                'ticker': data.get('ticker', isin[:12]),
                'classification': classification,
                'reversal_remainder_eur': raw_distribution,
            })
        raw_distribution = max(raw_distribution, 0.0)
        raw_fx_delta = (
            safe_float((fx_by_isin.get(isin) or {}).get('raw_delta'))
            if include_tageskurs else 0.0
        )
        raw_sale = (
            safe_float(data.get('gain'))
            + safe_float(data.get('loss'))
            + raw_fx_delta
        )
        if paid_distribution < -0.005:
            negative_distribution_details.append({
                'isin': isin,
                'ticker': data.get('ticker', isin[:12]),
                'classification': classification,
                'fund_type': mapping['label'] if mapping else classification,
                'paid_distribution_eur': paid_distribution,
                'received_distribution_eur': raw_distribution,
            })
        if not mapping or isin in unknown_isins:
            blocked_isins.append(isin)
            blocked_details.append({
                'isin': isin,
                'ticker': data.get('ticker', isin[:12]),
                'classification': classification,
                'review_reason': data.get('review_reason', ''),
                'distribution_raw_eur': raw_distribution,
                'sale_raw_eur': raw_sale,
                'tageskurs_raw_eur': raw_fx_delta,
            })
            continue

        tfs_rate = safe_float(data.get('tfs_rate'), mapping['tfs_rate'])
        taxable_distribution = raw_distribution * (1.0 - tfs_rate)
        taxable_sale = raw_sale * (1.0 - tfs_rate)
        sale_activity = (
            abs(safe_float(data.get('gain'))) > 0.005
            or abs(safe_float(data.get('loss'))) > 0.005
        )
        has_sale_activity = has_sale_activity or sale_activity

        detail = {
            'isin': isin,
            'ticker': data.get('ticker', isin[:12]),
            'name': data.get('name', ''),
            'classification': classification,
            'fund_type': mapping['label'],
            'tfs_rate': tfs_rate,
            'distribution_line': mapping['distribution_line'],
            'advance_lump_sum_line': mapping['advance_lump_sum_line'],
            'sale_line': mapping['sale_line'],
            'distribution_raw_eur': raw_distribution,
            'distribution_paid_eur': paid_distribution,
            'distribution_taxable_control_eur': taxable_distribution,
            'sale_raw_eur': raw_sale,
            'sale_taxable_control_eur': taxable_sale,
            'tageskurs_raw_eur': raw_fx_delta,
            'sale_before_advance_lump_sum_deduction': sale_activity,
        }
        details.append(detail)
        add_line(
            mapping['distribution_line'], 'distribution', classification, mapping,
            raw_distribution, taxable_distribution,
        )
        add_line(
            mapping['sale_line'], 'sale', classification, mapping, raw_sale, taxable_sale,
        )

    warnings = []
    if blocked_isins:
        warnings.append(
            'Fondsart muss vor der Übernahme in die Steuererklärung '
            'bestätigt werden: ' + ', '.join(blocked_isins)
        )
    if has_sale_activity:
        warnings.append(
            'Veräußerungswerte berücksichtigen noch keine bereits '
            'versteuerten Vorabpauschalen und sind daher vorläufig.'
        )
    if negative_distribution_details:
        paid_total = sum(
            d['paid_distribution_eur'] for d in negative_distribution_details
        )
        paid_isins = ', '.join(
            f"{d['ticker']} ({fmt_de(d['paid_distribution_eur'])} EUR)"
            for d in negative_distribution_details
        )
        warnings.append(
            'Gezahlte Dividenden/Ersatzzahlungen auf Short-Positionen '
            f'({fmt_de(paid_total)} EUR gesamt: {paid_isins}) sind keine '
            'negativen Ausschüttungen und wurden NICHT in die '
            'Ausschüttungszeilen eingerechnet. Die steuerliche Behandlung '
            'gezahlter Ersatzzahlungen ist manuell zu prüfen.'
        )
    if reversal_without_distribution_details:
        reversal_total = sum(
            d['reversal_remainder_eur']
            for d in reversal_without_distribution_details
        )
        reversal_isins = ', '.join(
            f"{d['ticker']} ({fmt_de(d['reversal_remainder_eur'])} EUR)"
            for d in reversal_without_distribution_details
        )
        warnings.append(
            'Stornierte Ausschüttungen ohne zugehörige Ausschüttung im '
            f'Steuerjahr ({fmt_de(reversal_total)} EUR gesamt: {reversal_isins}) '
            'wurden NICHT von den Ausschüttungszeilen abgezogen. Die '
            'ursprüngliche Ausschüttung liegt vermutlich in einem anderen '
            'Steuerjahr; die Zuordnung ist manuell zu prüfen.'
        )

    if blocked_isins:
        status = 'classification_review_required'
    elif negative_distribution_details:
        status = 'paid_distribution_review_required'
    elif reversal_without_distribution_details:
        status = 'distribution_reversal_review_required'
    elif has_sale_activity:
        status = 'advance_lump_sum_review_required'
    else:
        status = 'complete_for_distributions'

    return {
        'lines': [line_totals[key] for key in sorted(line_totals)],
        'details': details,
        'blocked_isins': blocked_isins,
        'blocked_details': blocked_details,
        'negative_distribution_details': negative_distribution_details,
        'reversal_without_distribution_details': (
            reversal_without_distribution_details),
        'status': status,
        'warnings': warnings,
        'includes_tageskurs': bool(include_tageskurs),
        'withholding_tax_form': 'Anlage KAP Zeile 41',
        'sale_values_final': not has_sale_activity,
    }

def get_kap_inv_tageskurs_delta_for_reporting(report_data):
    """Return KAP-INV Tageskurs delta after Teilfreistellung, with legacy fallback."""
    if not report_data:
        return 0.0
    if 'fx_correction_kap_inv_taxable' in report_data:
        return safe_float(report_data.get('fx_correction_kap_inv_taxable'))
    return safe_float((report_data.get('fx_correction_by_topf') or {}).get('KAP-INV'))

def get_no_invstg_summary(report_data, include_tageskurs=False):
    """Aggregate no-InvStG instruments by ISIN from final trade details.

    Trade rows already contain Stillhalter/cross-year corrections. Optional
    Tageskurs deltas are added separately so the summary stays reconcilable.
    """
    from etf_classification import get_etf_info, get_routing_classification

    report_data = report_data or {}
    summary = {}
    anlage_so_overrides = set(report_data.get('anlage_so_overrides_applied') or [])
    no_invstg_overrides = set(report_data.get('no_invstg_overrides_applied') or [])

    def _is_no_invstg(isin):
        # Gleiche Rangfolge wie _effective_classification in calculate_tax:
        # Anlage SO vor manueller Topf-2-Zuordnung vor Katalog.
        if not isin or isin in anlage_so_overrides:
            return False
        if isin in no_invstg_overrides:
            return True
        return get_routing_classification(isin) == 'no_invstg'

    # Fuer manuell zugeordnete, nicht katalogisierte Produkte Symbol und
    # Bezeichnung aus dem Export uebernehmen.
    export_names = {}
    for row in report_data.get('trade_details', []) or []:
        if row.get('assetCategory') != 'STK':
            continue  # Stillhalter-Zeilen tragen das Optionssymbol
        isin = (row.get('isin') or '').strip()
        if isin and isin not in export_names and row.get('symbol'):
            export_names[isin] = (row.get('symbol', ''),
                                  row.get('description', ''))

    def ensure_entry(isin):
        if isin not in summary:
            info = get_etf_info(isin) or {}
            fallback_ticker, fallback_name = export_names.get(
                isin, (isin[:12], ''))
            summary[isin] = {
                'ticker': info.get('ticker', fallback_ticker),
                'name': info.get('name', fallback_name),
                # Manuell im Bereich Prueffaelle zugeordnet (nicht Katalog)
                'manual': isin in no_invstg_overrides,
                'gain': 0.0,
                'loss': 0.0,
                'tageskurs': 0.0,
                'div': 0.0,
                'wht': 0.0,
            }
        return summary[isin]

    # Auch reine Käufe ohne realisierten Gewinn sichtbar machen.
    for isin in report_data.get('all_traded_etf_isins', []) or []:
        if _is_no_invstg(isin):
            ensure_entry(isin)

    for isin, income in (report_data.get('no_invstg_income_by_isin') or {}).items():
        if not _is_no_invstg(isin):
            continue
        entry = ensure_entry(isin)
        entry['div'] += safe_float(income.get('div'))
        entry['wht'] += safe_float(income.get('wht'))

    for row in report_data.get('trade_details', []) or []:
        isin = (row.get('isin') or '').strip()
        if (row.get('assetCategory') != 'STK' or row.get('topf') != 'Topf2'
                or not _is_no_invstg(isin)):
            continue
        pnl = safe_float(row.get('pnl_eur'))
        entry = ensure_entry(isin)
        if pnl >= 0:
            entry['gain'] += pnl
        else:
            entry['loss'] += pnl

    if include_tageskurs:
        for lot in report_data.get('fx_correction_details', []) or []:
            isin = (lot.get('isin') or '').strip()
            if lot.get('topf') != 'Topf2' or not _is_no_invstg(isin):
                continue
            ensure_entry(isin)['tageskurs'] += safe_float(lot.get('delta_eur'))

    for entry in summary.values():
        entry['trade_net'] = entry['gain'] + entry['loss'] + entry['tageskurs']
        entry['total'] = entry['trade_net'] + entry['div']
        entry['wht_reported'] = get_withholding_tax_for_reporting(entry['wht'])

    return summary

GERMAN_DIVIDEND_TAX_TOTAL_RATE = 0.26375
GERMAN_KEST_RATE = 0.25
GERMAN_SOLI_RATE = 0.01375

def is_de_isin(row):
    return row.get('isin', '').strip().upper().startswith('DE')

def funds_match_key(row):
    return (
        row.get('reportDate') or row.get('date') or '',
        row.get('isin', '').strip().upper(),
        row.get('symbol', '').strip().upper(),
    )

def is_german_dividend_tax_row(row):
    desc = (row.get('activityDescription') or '').lower()
    code = (row.get('activityCode') or '').strip().upper()
    has_de_tax_marker = (
        'de steuer' in desc
        or 'de tax' in desc
        or '- de steuer' in desc
        or '- de tax' in desc
    )
    return is_de_isin(row) and has_de_tax_marker and (code in ('', 'FRTAX', 'WHT'))

def get_exchange_rates(trades, funds):
    # Map Date -> USD_to_EUR rate
    # fxRateToBase for EUR records = EUR -> USD (e.g. 1.05 means 1 EUR = 1.05 USD)
    # We need USD -> EUR = 1 / fxRateToBase.
    #
    # IMPORTANT: statement_of_funds.csv contains EUR-traded instruments (e.g. ETPs on
    # European exchanges) with fxRateToBase=1, because IBKR books EUR->EUR cash flows
    # without a real FX conversion. These bogus 1.0 values must be excluded.
    #
    # Strategy:
    #   1. Process funds first (lower priority)
    #   2. Process trades second — trades always overwrite funds for the same date
    #   3. Reject any rate outside the plausible EUR/USD range [0.70, 1.30]

    RATE_MIN, RATE_MAX = 0.70, 1.30  # plausible USD-per-EUR bounds

    rates = {}
    # Unparsbare EUR-Zeilen (kaputte fx-/Datumswerte) duerfen nicht still aus
    # der Rate-Map fallen — get_rate_for_date wuerde sonst kommentarlos auf
    # den Vortageskurs ausweichen. Zaehler geht als Wert an den Aufrufer.
    parse_failures = {'funds': 0, 'trades': 0}

    # funds first (lower priority — may contain bogus fxRateToBase=1 entries)
    for r in funds:
        curr = r.get('currency')
        fx = r.get('fxRateToBase')
        date_str = r.get('date') or r.get('reportDate')
        if curr == 'EUR' and fx and date_str:
            d = parse_date(date_str)
            try:
                rate = float(fx)
                if abs(rate - 1.0) < 0.001:
                    continue  # Skip bogus EUR-native bookings (fxRateToBase=1.0)
                eur_per_usd = 1.0 / rate
                if d is None:
                    # Kurs waere nutzbar, aber ohne Datum nicht zuordenbar —
                    # niemals unter None ablegen (get_rate_for_date wuerde beim
                    # naechsten Datums-Miss an sorted() mit None-Key crashen).
                    parse_failures['funds'] += 1
                elif RATE_MIN < eur_per_usd < RATE_MAX:
                    rates[d] = eur_per_usd
            except (ValueError, TypeError, ZeroDivisionError):
                parse_failures['funds'] += 1

    # trades second — overwrite any fund rate for the same date (trades are more reliable)
    for r in trades:
        if _source_base_currency(r, 'USD') != 'USD':
            # EUR-base prior-year row: fxRateToBase of an EUR trade is 1.
            continue
        curr = r.get('currency')
        fx = r.get('fxRateToBase')
        date_str = r.get('date') or r.get('dateTime') or r.get('reportDate')
        if curr == 'EUR' and fx and date_str:
            d = parse_date(date_str)
            try:
                rate = float(fx)
                eur_per_usd = 1.0 / rate
                if d is None:
                    parse_failures['trades'] += 1
                elif RATE_MIN < eur_per_usd < RATE_MAX:
                    rates[d] = eur_per_usd
            except (ValueError, TypeError, ZeroDivisionError):
                parse_failures['trades'] += 1

    return rates, parse_failures


def usd_conversion_rates(rows, year):
    """IBKR ConversionRates for years without bundled ECB data."""
    rates = {}
    for row in rows:
        pair = row.get('fromCurrency'), row.get('toCurrency')
        if pair not in (('EUR', 'USD'), ('USD', 'EUR')):
            continue
        day = parse_date(row.get('reportDate'))
        if not day or day.year != year:
            continue
        try:
            rate = float(row.get('rate'))
        except (ValueError, TypeError):
            continue
        if rate > 0:
            eur_per_usd = rate if pair[0] == 'USD' else 1 / rate
            if 0.70 < eur_per_usd < 1.30:
                rates[day] = eur_per_usd
    return rates


def fetch_ecb_rates(tax_year):
    """Statische EZB-Referenzkurse USD→EUR für das Steuerjahr laden.

    Verwendet eingebettete Kursdaten aus ecb_rates.py (offline, kein Internet nötig).
    Verfügbar: 2024, 2025. Für andere Jahre: leeres dict.
    Returns dict {date -> eur_per_usd}.
    """
    try:
        from ecb_rates import get_ecb_rates
        return get_ecb_rates(tax_year)
    except ImportError:
        print(f"  EZB-Kursmodul (ecb_rates.py) nicht gefunden.")
        return {}

def get_rate_for_date(target_date, rates_map):
    if not rates_map:
        raise RuntimeError(
            f"get_rate_for_date({target_date}) ohne Wechselkurs-Map aufgerufen: "
            f"calculate_tax muss USD-Base-Validierung am Eingang sicherstellen."
        )

    if target_date in rates_map:
        return rates_map[target_date]

    # Allow weekends and holidays, never future rates or unbounded gaps.
    if target_date:
        for days in range(1, 8):
            prior = target_date - timedelta(days=days)
            if prior in rates_map:
                return rates_map[prior]
    raise FxCurrencyError(
        f"Kein USD/EUR-Kurs für {target_date} oder die sieben Tage davor. "
        "Bitte in der Flex Query unter General Configuration „Include "
        "Currency Rates?“ auf Yes stellen, für den gesamten Zeitraum neu "
        "exportieren und ggf. die XML des Eröffnungsjahres ergänzen."
    )


def _source_base_currency(row, base_currency):
    """Base currency of the export a trade row comes from.

    A prior-year export may use another base than the tax year (account
    switched between EUR and USD). Its fxRateToBase converts into that base;
    the extraction marks such rows with ``__base_currency__``.
    """
    return (row.get('__base_currency__') or '').strip() or base_currency


def _raise_fx_currency_error(rd, functional_currency, curr, base_currency):
    """FX-Zeile mit fehlenden oder unpassenden Waehrungsfeldern stoppt laut."""
    if not functional_currency or not curr:
        explanation = (
            "Währungsangaben fehlen in der FX-Sektion. Ohne "
            "functionalCurrency (Ergebniswährung) und fxCurrency "
            "(betroffene Währung) lassen sich die Beträge nicht "
            "verlässlich zuordnen. Bitte beim Ersteller einen "
            "Flex-Export mit vollständig ausgewählten Währungsfeldern "
            "anfordern; die Angaben nicht im XML ergänzen oder umbenennen."
        )
    elif functional_currency != base_currency and base_currency == 'USD':
        explanation = (
            "Bei einem Konto mit Basiswährung USD weist IBKR FX-Ergebnisse in "
            f"USD aus; diese Zeile nennt {functional_currency}. Die Währungsangaben "
            "sind damit nicht schlüssig. Das Währungsergebnis eines USD-Kontos "
            "ermittelt der Rechner derzeit ohnehin nicht, die Zeile würde also "
            "nicht gebucht. Bitte den Ersteller des Exports die Felder "
            "functionalCurrency und fxCurrency prüfen lassen; die Angaben nicht "
            "im XML umbenennen."
        )
    elif functional_currency != base_currency:
        explanation = (
            f"Der Export ist deshalb nicht zwingend fehlerhaft: IBKR "
            f"weist die FX-Gewinne und -Verluste hier in "
            f"{functional_currency} aus, die übrige Kontorechnung "
            f"verwendet {base_currency}. Diese Konstellation kann die "
            "App derzeit nicht zuverlässig berechnen. Den FX-Gewinn "
            "einfach in EUR umzurechnen reicht nicht: Auch die "
            "zugrunde liegenden Währungsbestände und Anschaffungen "
            "müssen aus EUR-Sicht ermittelt werden.\n\n"
            "Was für eine verlässliche Berechnung benötigt wird: "
            "ein Export mit zur Kontobasis passender FX-Ergebniswährung "
            "oder eine gesonderte EUR-FIFO-Ermittlung aus vollständigen "
            "Kontobewegungen. Für bereits vorhandene Anfangsbestände "
            "werden dabei die ursprünglichen Anschaffungskosten in EUR "
            "benötigt, etwa aus Vorjahresexporten oder einem belegten "
            "Anfangsbestand je Anschaffung. Ein Stichtagskurs ersetzt "
            "diese Historie nicht.\n\n"
            "Bitte diese Unterlagen beim Ersteller des Exports "
            "anfordern und die FX-Ermittlung gegebenenfalls fachlich "
            "prüfen lassen. Währungsfelder nicht im XML umbenennen. "
            "Weitere Daten allein genügen derzeit nicht: Das Hochladen "
            "zusätzlicher Vorjahre hebt diese Sperre nicht automatisch "
            "auf; ein solcher Ersatzrechenweg ist noch nicht implementiert."
        )
    else:
        explanation = (
            "Die FX-Zeile nennt dieselbe Währung wie die Kontobasis "
            "als Fremdwährung. Die Währungsangaben sind damit für "
            "diesen Rechenweg nicht schlüssig. Bitte den Ersteller "
            "des Exports die Felder functionalCurrency und fxCurrency "
            "prüfen lassen; die Angaben nicht im XML umbenennen."
        )
    raise FxCurrencyError(
        f"FX-Ergebniswährung nicht kompatibel: FxTransactions "
        f"({rd}) meldet functionalCurrency="
        f"{functional_currency or 'fehlend'}, fxCurrency="
        f"{curr or 'fehlend'} bei Kontobasiswährung {base_currency}.\n\n"
        "Die Berechnung wurde gestoppt, damit keine falschen "
        "EUR-Steuerwerte ausgegeben werden. Das bedeutet nicht, "
        "dass das FX-Ergebnis null ist. Kein automatischer FIFO-Fallback."
        f"\n\n{explanation}"
    )


def _usd_to_eur_rate(day, usd_to_eur_rates):
    """USD/EUR rate for a row quoted to USD, never a silent 1:1.

    The series is only empty in an EUR tax year whose USD-base prior-year
    export carries no rates.
    """
    if not usd_to_eur_rates:
        raise FxCurrencyError(
            f"Kein USD/EUR-Kurs für {day}: Ein Vorjahres-XML mit "
            "Basiswährung USD enthält keine Wechselkurse. Bitte das Vorjahr "
            "mit der Einstellung „Include Currency Rates?“ = Yes neu "
            "exportieren."
        )
    return get_rate_for_date(day, usd_to_eur_rates)


def get_rate_for_booking(day, booking_day, rates_map):
    """Rate of the transaction day, else of its booking day in a later year.

    The engine assigns a trade or income dated 29.12. and booked 02.01. to
    the booking year (project convention; BMF 14.05.2025 Rn. 85 dates the
    acquisition by the trade). Without rates for the earlier year the
    booking day's rate is an approximation instead of an abort. IBKR's own
    fxRateToBase for such rows on EUR-base accounts is also the booking
    day's rate. Missing rates within one year stay an error.
    """
    try:
        return get_rate_for_date(day, rates_map)
    except FxCurrencyError:
        if not (day and booking_day and day.year < booking_day.year):
            raise
        return get_rate_for_date(booking_day, rates_map)


def _csv_report_day(text):
    """IBKR statement headers can use German or English month names."""
    text = text.strip().lower()
    day = parse_ibkr_date(text)
    if day:
        return day
    months = ('january januar', 'february februar', 'march märz maerz',
              'april', 'may mai', 'june juni', 'july juli', 'august',
              'september', 'october oktober', 'november', 'december dezember')
    parts = re.split(r'[\s.,/]+', text)
    if len(parts) != 3:
        return None
    if parts[0].isalpha():
        parts[0], parts[1] = parts[1], parts[0]
    d, m, y = parts
    if not m.isdigit():
        m = next((str(i) for i, labels in enumerate(months, 1)
                  if m in labels.split()), '')
    return parse_ibkr_date(f"{y}-{m.zfill(2)}-{d.zfill(2)}")


def _validate_csv_fx_scope(data, account_id, start, end):
    # FX totals are indivisible. A missing account or date is not a match.
    period = (parse_date(start), end)
    if (not account_id or data.get('accounts') != {account_id}
            or None in period or data.get('periods') != {period}):
        raise IncompleteReportError(
            "Der CSV-Bericht enthält aggregierte Devisenergebnisse. Konto und "
            "Zeitraum sind nicht eindeutig mit der XML identisch. Bitte eine "
            "passende CSV mit Kontoinformationen und Zeitraum hochladen "
            "oder die CSV entfernen."
        )


def parse_ibkr_csv_report(csv_path):
    """
    Parst den IBKR Standard-Bericht ("Übersicht: realisierter G&V") als CSV.

    Extrahiert:
    - FX-Gewinne/Verluste per Währung aus der "Devisen"-Kategorie
    - Kategorie-Summen für Plausibilitätscheck (Aktien, Optionen, Futures, etc.)

    Returns:
        dict with 'fx_results', 'fx_total_gain', 'fx_total_loss', 'category_totals'
    """
    import csv as csv_module
    import io

    fx_results = {}
    fx_total_gain = 0.0
    fx_total_loss = 0.0
    category_totals = {}  # {category: {gain, loss, net}}
    income_totals = {}  # {dividends_eur, interest_eur, withholding_tax_eur}

    last_category = None
    accounts, periods = set(), set()

    with open(csv_path, 'r', encoding='utf-8-sig') as f:
        for line in f:
            parts = next(csv_module.reader(io.StringIO(line)), [])
            if len(parts) >= 4 and parts[1] == 'Data':
                field = parts[2].strip().lower()
                if field in ('zeitraum', 'period'):
                    dates = re.split(r'\s+[-–]\s+', parts[3].strip())
                    periods.add(tuple(_csv_report_day(s) for s in dates))
                elif field in ('konto', 'kontonummer', 'account', 'account id'):
                    accounts.add(parts[3].strip())

            # Dividenden/Zinsen/Quellensteuer EUR totals
            # Multi-Currency-CSVs haben eine explizite "Gesamt X in EUR"-Zeile (echte Summe
            # über alle Währungen). Single-Currency-CSVs haben nur "Gesamtwert in EUR"
            # (USD-Teil umgerechnet = Gesamt). Präzise Zeile gewinnt, Gesamtwert ist Fallback.
            if len(parts) >= 6:
                field = parts[2].strip() if len(parts) > 2 else ''
                if line.startswith('Dividenden,Data,Gesamt Dividenden in EUR'):
                    income_totals['dividends_eur'] = safe_float(parts[5], 0)
                    continue
                elif line.startswith('Dividenden,Data,Gesamtwert in EUR'):
                    if 'dividends_eur' not in income_totals:
                        income_totals['dividends_eur'] = safe_float(parts[5], 0)
                    continue
                elif line.startswith('Zinsen,Data,Gesamt Zinsen in EUR'):
                    income_totals['interest_eur'] = safe_float(parts[5], 0)
                    continue
                elif line.startswith('Zinsen,Data,Gesamtwert in EUR'):
                    if 'interest_eur' not in income_totals:
                        income_totals['interest_eur'] = safe_float(parts[5], 0)
                    continue
                elif line.startswith('Quellensteuer,Data,Gesamt Quellensteuer in EUR'):
                    income_totals['withholding_tax_eur'] = safe_float(parts[5], 0)
                    continue
                elif line.startswith('Quellensteuer,Data,Gesamtwert in EUR'):
                    if 'withholding_tax_eur' not in income_totals:
                        income_totals['withholding_tax_eur'] = safe_float(parts[5], 0)
                    continue

            if not line.startswith('Übersicht  zur realisierten und unrealisierten Performance,Data,'):
                continue
            if len(parts) < 10:
                continue

            category = parts[2].strip()

            if category == 'Gesamt (Alle Vermögenswerte)':
                continue

            if category == 'Gesamt':
                # Summary row for previous category
                if last_category:
                    g = safe_float(parts[5], 0) + safe_float(parts[7], 0)  # ST + LT gain
                    l = safe_float(parts[6], 0) + safe_float(parts[8], 0)  # ST + LT loss
                    n = safe_float(parts[9], 0)
                    category_totals[last_category] = {'gain': g, 'loss': l, 'net': n}
                continue

            last_category = category

            # Individual currency rows in "Devisen" category
            if category == 'Devisen':
                curr = parts[3].strip()
                if not curr:
                    continue
                g = safe_float(parts[5], 0) + safe_float(parts[7], 0)
                l = safe_float(parts[6], 0) + safe_float(parts[8], 0)
                n = safe_float(parts[9], 0)
                if abs(g) > 0.01 or abs(l) > 0.01:
                    fx_results[curr] = {
                        'gain': g,
                        'loss': abs(l) if l > 0 else -l if l < 0 else 0,  # ensure loss is stored negative
                        'net': n,
                        'lots_remaining': 0,
                        'disposals_count': 0,
                    }
                    # loss from CSV is already negative
                    fx_results[curr]['loss'] = l
                    fx_total_gain += g
                    fx_total_loss += l

    return {
        'fx_results': fx_results,
        'fx_total_gain': fx_total_gain,
        'fx_total_loss': fx_total_loss,
        'category_totals': category_totals,
        'income_totals': income_totals,
        'accounts': accounts, 'periods': periods,
    }


# --- FX Lot-Inventar mit Saldo-Tracking (Margin-Korrektur, Issue #59) ---
#
# Steuerrechtliche Grundlage: BMF 14.05.2025 Rn. 131 ordnet Währungsgewinne/
# -verluste aus verzinslichem Fremdwährungsguthaben §20 Abs. 2 S. 1 Nr. 7
# i.V.m. Abs. 4 S. 1 EStG zu. Eine Margin-Verbindlichkeit ist kein Guthaben:
# Abflüsse aus negativem Saldo erzeugen keinen steuerbaren Vorgang, Zuflüsse auf
# negatives Konto tilgen Schuld (keine Lot-Erzeugung bis Saldo positiv).
#
# Diese Engine trägt nur noch Option C (FIFO-Näherung, wenn IBKR keine
# FxTransactions liefert). Option A entscheidet seit Issue #84 über
# `is_fx_debt_repayment` je Buchung statt über einen selbst nachgebauten Saldo;
# siehe dortige Begründung. Option B (aggregierter CSV-Bericht) kann einzelne
# Schuldtilgungen gar nicht erkennen und nimmt weiterhin entweder den Rohwert
# oder faellt bei negativem Saldo auf Option C zurueck.
#
# Die Engine läuft zwei FIFO-Inventare parallel pro Währung:
#   - `lots_corrected`: alle Cash-Events (inkl. BUY/SELL/ADJ) sichtbar, Saldo-Gate
#     filtert PnL auf positiv-gedeckte Anteile. Gewählte Form für Topf 2.
#   - `lots_raw`: alte Logik (BUY/SELL/ADJ unsichtbar, kein Saldo-Gate). Nur
#     als Vergleichswert für UI/Plausibilität.

_FX_PNL_OFF_CODES = frozenset({'BUY', 'SELL', 'ADJ', 'DINT', ''})
_FX_LEGACY_SKIP_CODES = frozenset({'BUY', 'SELL', 'ADJ', ''})


def is_fx_closing_row(code):
    """Schliesst diese FxTransaction-Zeile eine Position?

    IBKRs `code` auf FxTransaction: 'O' = Opening Trade, 'C' = Closing Trade,
    'C;O' = Close des Bestands plus Gegen-Open des Ueberhangs. Nur Closings tragen
    ein realisiertes Ergebnis.

    Leerer Code (aeltere Extraktionen ohne die Spalte) gilt als Closing, damit der
    Aufrufer auf das Vorzeichen zurueckfaellt statt Zeilen stillschweigend zu
    verwerfen.
    """
    parts = {p.strip().upper() for p in (code or '').split(';') if p.strip()}
    return 'C' in parts or not parts


def is_fx_debt_repayment(quantity, realized_pnl, code=''):
    """Ist diese FxTransaction-Zeile die Tilgung einer Fremdwährungsschuld?

    IBKR bucht FX-Ergebnis ausschliesslich auf Positionsschliessungen. Eine Zeile mit
    realisiertem Ergebnis schliesst also eine Position, und das Vorzeichen der
    `quantity` sagt, welche (positive quantity = Waehrungszufluss):

      quantity < 0 (Abfluss)  -> Long-Position wird geschlossen
                                 = Veraeusserung von Fremdwaehrungsguthaben
      quantity > 0 (Zufluss)  -> Short-Position wird geschlossen
                                 = Tilgung einer Fremdwaehrungsschuld

    Nur der erste Fall ist steuerbar. BMF 14.05.2025 Rn. 131 knuepft die Erfassung
    nach §20 Abs. 2 S. 1 Nr. 7 i.V.m. Abs. 4 S. 1 EStG durchgaengig an ein
    Fremdwaehrungs*guthaben* bzw. eine Kapital*forderung*. Bei der Tilgung einer
    Verbindlichkeit fehlt dieses Bezugsobjekt; die Randnummer nennt den Fall nicht
    ausdruecklich, die Nichtsteuerbarkeit folgt als Umkehrschluss (Issue #84).

    Das ist in sich symmetrisch: Das Eroeffnen der Short-Position (Abfluss ins Minus)
    traegt bei IBKR code='O' und realizedPL=0, ist also ebenfalls nicht erfasst.

    Der `code` wird mitgeprueft, statt die Closing-Eigenschaft nur aus dem Vorhandensein
    eines Ergebnisses zu folgern. Eine Zeile mit code='O' und realizedPL != 0 wider-
    spraeche IBKRs Konvention; der Aufrufer meldet sie als Anomalie, statt sie still
    ueber das Vorzeichen einzusortieren.
    """
    return (quantity > 0
            and abs(realized_pnl) >= 0.001
            and is_fx_closing_row(code))


def _fx_event_sort_key(date_str, txid):
    """Consistent ordering for same-day FX cash events."""
    if not txid:
        return (date_str, 0, 0, '')
    try:
        return (date_str, 0, int(txid), '')
    except (TypeError, ValueError):
        return (date_str, 1, 0, str(txid))


def _add_fx_negative_days(day_set, start_date, end_date, tax_year):
    """Add calendar days in tax_year for which a currency balance was negative."""
    if not start_date or not end_date:
        return
    start = max(start_date, datetime(tax_year, 1, 1).date())
    end = min(end_date, datetime(tax_year, 12, 31).date())
    while start <= end:
        day_set.add(start.isoformat())
        start += timedelta(days=1)


def _negative_days_from_balance_timeline(timeline_rows, starting_date_str, starting_balance,
                                         tax_year, statement_end=None):
    """Calendar days in tax_year where a balance was negative at any point."""
    days = set()
    last_date = parse_date(starting_date_str)
    prev_balance = float(starting_balance or 0)

    for d, _txid, _amt, _prev, after in timeline_rows:
        current_date = parse_date(d)
        if current_date:
            if prev_balance < -0.01 and last_date:
                _add_fx_negative_days(days, last_date, current_date, tax_year)
            if after < -0.01:
                _add_fx_negative_days(days, current_date, current_date, tax_year)
            last_date = current_date
        prev_balance = after

    if prev_balance < -0.01 and last_date:
        end = statement_end or datetime(tax_year, 12, 31).date()
        _add_fx_negative_days(days, last_date, end, tax_year)

    return days


def _init_fx_state(starting_balance, sb_date_str, sb_rate):
    """State-Dict für eine Währung initialisieren."""
    state = {
        'balance': float(starting_balance or 0),
        'lots_corrected': deque(),
        'lots_raw': deque(),
        'gain_corrected': 0.0,
        'loss_corrected': 0.0,
        'gain_raw': 0.0,
        'loss_raw': 0.0,
        'disposals_corrected': 0,
        'disposals_raw': 0,
        'days_negative': set(),
        'last_balance_date': parse_date(sb_date_str),
    }
    # Positive Anfangsbestände ohne brauchbare Rate bleiben als unbewertete Lots
    # im FIFO. So blockieren sie spätere, jüngere Lots korrekt, erzeugen aber keinen
    # Phantom-PnL aus einem erfundenen Kurs.
    if state['balance'] > 0.01:
        lot_rate = sb_rate if sb_rate and sb_rate > 0 else None
        state['lots_corrected'].append([sb_date_str, state['balance'], lot_rate])
        state['lots_raw'].append([sb_date_str, state['balance'], lot_rate])
    return state


def _process_fx_event(state, date_str, amount, fx, activity_code, tax_year):
    """Verarbeitet ein FX-Event; mutiert state.

    Wichtig: Der corrected-Pfad sieht ALLE Events (inkl. BUY/SELL/ADJ), damit das
    Lot-Inventar dem realen Cash-Saldo folgt. PnL-Buchung wird per activity_code
    gated:
      - BUY/SELL/ADJ/DINT/leer: Lots werden konsumiert/erzeugt, aber kein FX-PnL gebucht
        (BUY/SELL: FX-Effekt liegt in fifoPnlRealized + Tageskurs-Korrektur;
         ADJ: in Future-fifoPnlRealized;
         DINT: Schuldzinsen sind keine Veräußerung von Fremdwährungsguthaben).
      - Alle anderen Codes (DIV, FRTAX, FOREX, CINT, PIL, DEP, WITH, INTR, INTP,
        OFEE, CORP): Lot-Konsum/Erzeugung UND PnL-Buchung.
    """
    allow_pnl_corrected = activity_code not in _FX_PNL_OFF_CODES
    skip_legacy = activity_code in _FX_LEGACY_SKIP_CODES
    event_rate = fx if fx and fx > 0 else None

    date = parse_date(date_str)
    in_tax_year = bool(date) and date.year == tax_year
    prev = state['balance']

    if date and prev < -0.01 and state.get('last_balance_date'):
        _add_fx_negative_days(state['days_negative'], state['last_balance_date'], date, tax_year)

    state['balance'] = prev + amount

    if date and state['balance'] < -0.01:
        _add_fx_negative_days(state['days_negative'], date, date, tax_year)
    if date:
        state['last_balance_date'] = date

    # --- Raw-Pfad (alte Logik, nur PnL-Events, kein Saldo-Gate) ---
    if not skip_legacy:
        if amount > 0:
            state['lots_raw'].append([date_str, amount, event_rate])
        else:
            remaining = abs(amount)
            while remaining > 0.001 and state['lots_raw']:
                lot_date, lot_qty, lot_rate = state['lots_raw'][0]
                take = min(remaining, lot_qty)
                if in_tax_year and event_rate is not None and lot_rate is not None:
                    pnl = take * (event_rate - lot_rate)
                    if pnl > 0:
                        state['gain_raw'] += pnl
                    else:
                        state['loss_raw'] += pnl
                    state['disposals_raw'] += 1
                remaining -= take
                lot_qty -= take
                if lot_qty < 0.001:
                    state['lots_raw'].popleft()
                else:
                    state['lots_raw'][0][1] = lot_qty

    # --- Corrected-Pfad (alle Events, Saldo-Gate) ---
    if amount > 0:
        # Zufluss: Erst Schuld tilgen, Rest wird FIFO-Lot
        tilgung = max(0.0, min(amount, -prev))
        lot_amount = amount - tilgung
        if lot_amount > 0.001:
            state['lots_corrected'].append([date_str, lot_amount, event_rate])
    else:
        # Abfluss
        if prev <= 0:
            # Alles aus Schuld → kein steuerbarer Vorgang, kein Lot-Konsum
            return
        from_credit = min(abs(amount), prev)
        remaining = from_credit
        while remaining > 0.001 and state['lots_corrected']:
            lot_date, lot_qty, lot_rate = state['lots_corrected'][0]
            take = min(remaining, lot_qty)
            if allow_pnl_corrected and in_tax_year and event_rate is not None and lot_rate is not None:
                pnl = take * (event_rate - lot_rate)
                if pnl > 0:
                    state['gain_corrected'] += pnl
                else:
                    state['loss_corrected'] += pnl
                state['disposals_corrected'] += 1
            remaining -= take
            lot_qty -= take
            if lot_qty < 0.001:
                state['lots_corrected'].popleft()
            else:
                state['lots_corrected'][0][1] = lot_qty


def _finalize_fx_state(state, tax_year, statement_end=None):
    """Only count days covered by the statement when still negative."""
    last_date = state.get('last_balance_date')
    if state['balance'] < -0.01 and last_date:
        end = statement_end or datetime(tax_year, 12, 31).date()
        _add_fx_negative_days(state['days_negative'], last_date, end, tax_year)


# Kleinere Beträge verschieben das Währungsergebnis höchstens um wenige Euro;
# erst ab hier nennt ein Prüffall geschätzte Kurse und Saldodifferenzen.
FX_LEDGER_REVIEW_EUR = 100.0


def fx_ledger_rate_lookup(conversion_rows, usd_to_eur_rates=None):
    """Return rate(currency, day, base, forward): the daily rate to EUR or None.

    Quotes against EUR come first (either direction), then the cross rate over
    USD: a USD-base export quotes every currency against USD only. The day
    itself or up to seven days before counts (weekends, holidays); ``forward``
    also accepts the next seven days, for a balance dated before the first
    quote.

    ``usd_to_eur_rates`` (date -> rate) is the series that values the
    securities and income of a USD-base account. For bookings of a USD-base
    export it takes precedence: a dollar earned and booked on the same day
    must have one value in both results, otherwise the difference would be
    taxed nowhere. EUR-base exports value both with IBKR's ConversionRates.
    """
    quotes = defaultdict(dict)
    for (currency, day), rate in _daily_conversion_rates(
            conversion_rows, 'EUR').items():
        quotes[currency][str(day)[:10]] = rate
    to_usd = defaultdict(dict)
    for (currency, day), rate in _daily_conversion_rates(
            conversion_rows, 'USD').items():
        if currency != 'EUR':
            to_usd[currency][str(day)[:10]] = rate
    booked = {str(day)[:10]: rate for day, rate in (usd_to_eur_rates or {}).items()
              if rate and rate > 0}
    usd_series = {'USD': {**quotes['USD'], **booked},
                  'EUR': {**booked, **quotes['USD']}}

    def rate(currency, day, base='EUR', forward=False):
        start = parse_date(day)
        if not start:
            return None
        usd = usd_series.get(base, usd_series['EUR'])
        steps = list(range(0, 8)) + ([-i for i in range(1, 8)] if forward else [])
        for back in steps:
            key = (start - timedelta(days=back)).isoformat()
            direct = (usd if currency == 'USD' else quotes[currency]).get(key)
            if direct:
                return direct
            cross = to_usd[currency].get(key)
            if cross and usd.get(key):
                return cross * usd[key]
        return None

    return rate


def _fx_ledger_book(position, amount, rate, origin=''):
    """Book a flow, FIFO. Returns the closed parts (quantity, result, origin).

    ``position`` holds lots and debts as [quantity, rate, origin]; only one of
    the two is ever filled, ``balance`` is their running total. ``origin`` is
    'opening' or 'gap' for a balance without a booking, else empty.

    An inflow first repays debt, the rest is a new lot; an outflow first uses
    lots, the rest is new debt. The result of a part is measured between its
    own two rates, for a repaid debt with the opposite sign.
    """
    source, target, sign = ((position['debts'], position['lots'], -1)
                            if amount > 0 else
                            (position['lots'], position['debts'], 1))
    open_quantity, closed = abs(amount), []
    while open_quantity > 1e-9 and source:
        lot = source[0]
        take = min(open_quantity, lot[0])
        closed.append((take, sign * take * (rate - lot[1]), lot[2]))
        lot[0] -= take
        open_quantity -= take
        if lot[0] <= 1e-9:
            source.popleft()
    if open_quantity > 1e-9:
        target.append([open_quantity, rate, origin])
    position['balance'] += amount
    return closed


def calculate_fx_ledger_results(ledger_rows, rate_lookup, tax_year,
                                statement_end=None):
    """FX result on foreign balances in EUR, FIFO over all cash bookings.

    Used where IBKR does not state the result in EUR (USD-base accounts, EUR
    accounts with functionalCurrency USD). Every credit is an acquisition and
    every debit a disposal at the rate of its trade day, also when the balance
    pays for securities (BMF 14.05.2025 Rn. 131; BFH IX R 11/13 Rn. 21): the
    same view as IBKR's FxTransactions on EUR accounts. An exchange against
    EUR uses its executed rate. Repaying a debt is kept apart (raw_*), see
    is_fx_debt_repayment.

    A balance without known acquisition (before the first export or after a
    period without a ledger) enters at the rate of its day and is marked as
    'opening'. Between connected statements only the difference to the stated
    opening balance is adjusted ('gap'), because the acquisitions are known.
    The closing cash of the CashReport never moves the position: the next
    statement or nothing follows it. Returns ``{'problem', 'results',
    'details'}``; ``problem`` names why nothing can be stated: 'missing' (no
    currency ledger in the tax year), 'balance' (opening balance unknown) or
    'rate'.
    """
    def failed(problem, currency='', day=''):
        return {'problem': problem, 'problem_currency': currency,
                'problem_day': day, 'results': {}, 'details': []}

    year = str(tax_year)
    in_year = [row for row in ledger_rows
               if (row.get('periodTo') or '')[:4] == year]
    if not in_year or any(row['kind'] == 'missing' for row in in_year):
        return failed('missing')

    positions, totals, details, timelines = {}, {}, {}, defaultdict(list)
    closing_cash = {}

    def empty_position():
        return {'lots': deque(), 'debts': deque(), 'balance': 0.0}

    def adjust(currency, target, day, base, origin):
        """Match the stated balance without a result; False without a rate."""
        difference = target - positions[currency]['balance']
        if abs(difference) <= 0.005:
            return True
        rate = rate_lookup(currency, day, base, forward=True)
        if rate is None:
            return False
        _fx_ledger_book(positions[currency], difference, rate, origin)
        details[currency]['openings' if origin == 'opening' else 'gaps'].append({
            'date': day, 'quantity': difference, 'rate': rate,
            'value_eur': difference * rate})
        return True

    previous_end = ''  # '' also after a period without a ledger
    for (period_from, period_to), group in itertools.groupby(
            ledger_rows, key=lambda row: (row['periodFrom'], row['periodTo'])):
        group = list(group)
        base = group[0].get('baseCurrency') or 'EUR'
        if group[0]['kind'] == 'missing':
            previous_end = ''
            continue
        connected = bool(previous_end) and periods_connect(previous_end, period_from)
        previous_end = period_to
        this_year = period_to[:4] == year
        booked_currencies = {row['currency'] for row in group
                             if row['kind'] == 'booking'}
        if not connected:
            # Ohne Beleg für die Zwischenzeit trägt nur ein unveränderter
            # Bestand seine Anschaffungen weiter, siehe die Startzeilen.
            for currency in set(positions) - {row['currency'] for row in group}:
                positions[currency] = empty_position()

        for row in group:
            currency = row['currency']
            known = currency in positions
            if not known:
                positions[currency] = empty_position()
                details[currency] = {
                    'currency': currency, 'openings': [], 'gaps': [],
                    'estimated_quantity': 0.0, 'estimated_result_eur': 0.0,
                    'credit_interest': False}
                totals[currency] = {key: 0.0 for key in (
                    'gain', 'loss', 'raw_gain', 'raw_loss', 'debt_result')}
                totals[currency].update(disposals=0, repayments=0, start=None)
            if row['kind'] == 'start':
                stated = safe_float(row.get('amount'), None)
                if stated is None:
                    if this_year and currency in booked_currencies:
                        return failed('balance', currency, period_from)
                    continue
                gap = known and connected
                if not gap and abs(stated - positions[currency]['balance']) > 0.005:
                    positions[currency] = empty_position()
                if not adjust(currency, stated, period_from, base,
                              'gap' if gap else 'opening'):
                    if currency in booked_currencies:
                        return failed('rate', currency, period_from)
                    continue
                if this_year and totals[currency]['start'] is None:
                    totals[currency]['start'] = stated
                continue
            if row['kind'] == 'end':
                closing_cash[currency] = (
                    safe_float(row.get('amount'), None), period_to, base)
                continue

            amount = safe_float(row.get('amount'), 0.0)
            booked = (row.get('reportDate') or row.get('date') or '')[:10]
            daily = (rate_lookup(currency, row.get('date') or booked, base)
                     or rate_lookup(currency, booked, base))
            executed = safe_float(row.get('eurRate'), 0.0)
            # Ein Umtauschkurs weit neben dem Tageskurs gehört nicht zu dieser
            # Zeile.
            if executed > 0 and (daily is None or abs(executed / daily - 1) < 0.03):
                daily = executed
            if daily is None:
                return failed('rate', currency, booked)
            closing_cash.pop(currency, None)
            before = positions[currency]['balance']
            closed = _fx_ledger_book(positions[currency], amount, daily)
            if booked[:4] != year:
                continue
            total, detail = totals[currency], details[currency]
            if total['start'] is None:
                total['start'] = before
            timelines[currency].append((booked, '', amount, before, before + amount))
            # SYEP-Erträge tragen auch CINT, belegen aber kein verzinstes Guthaben.
            if (row.get('activityCode') == 'CINT' and amount > 0 and
                    'credit interest' in (row.get('activityDescription') or '').lower()):
                detail['credit_interest'] = True
            if not closed:
                continue
            result = sum(part[1] for part in closed)
            total['raw_gain' if result > 0 else 'raw_loss'] += result
            if amount > 0:
                total['repayments'] += 1
                total['debt_result'] += result
                continue
            total['gain' if result > 0 else 'loss'] += result
            total['disposals'] += 1
            for quantity, part, origin in closed:
                if origin == 'opening':
                    detail['estimated_quantity'] += quantity
                    detail['estimated_result_eur'] += part

    # Endstand des letzten Exports: Beleg, ohne Wirkung auf das Ergebnis.
    for currency, (stated, day, base) in closing_cash.items():
        difference = 0.0 if stated is None else (
            stated - positions[currency]['balance'])
        if abs(difference) > 0.005:
            rate = rate_lookup(currency, day, base, forward=True)
            details[currency]['gaps'].append({
                'date': day, 'quantity': difference, 'rate': rate,
                'value_eur': difference * (rate or 1.0)})

    results = {}
    for currency, total in totals.items():
        if not total['disposals'] and not total['repayments']:
            continue
        days = _negative_days_from_balance_timeline(
            timelines[currency], f'{year}-01-01', total['start'] or 0.0,
            tax_year, statement_end)
        results[currency] = {
            'gain': total['gain'], 'loss': total['loss'],
            'net': total['gain'] + total['loss'],
            'disposals_count': total['disposals'],
            'raw_gain': total['raw_gain'], 'raw_loss': total['raw_loss'],
            'raw_net': total['raw_gain'] + total['raw_loss'],
            'raw_disposals_count': total['disposals'] + total['repayments'],
            'debt_repayments': total['repayments'],
            'debt_repayment_pnl': total['debt_result'],
            'days_negative': len(days),
            'starting_balance': total['start'] or 0.0,
            'final_balance': positions[currency]['balance'],
            'lots_remaining': len(positions[currency]['lots']),
        }
    return {'problem': '', 'problem_currency': '', 'problem_day': '',
            'results': results,
            'details': [details[currency] for currency in sorted(details)
                        if currency in results or any(
                            abs(gap['value_eur']) >= FX_LEDGER_REVIEW_EUR
                            for gap in details[currency]['gaps'])]}


def calculate_fx_gains(trades, fx_transactions, tax_year, base_currency='EUR',
                       statement_end=None):
    """
    Berechnet FIFO-basierte Fremdwährungs-Gewinne/Verluste pro Währung.

    Verwendet fx_transactions.csv (StmtFunds Currency-Level) mit Raten-Substitution:
    - Einträge mit fxRateToBase ≈ 1.0 (unbrauchbar auf Aggregat-Ebene) erhalten
      den Tageskurs aus trades.csv (fxRateToBase der Trades an diesem Tag)
    - BUY/SELL/ADJ werden im corrected-Pfad mit eingerechnet (Saldo + Lot-Inventar),
      lösen aber keinen steuerlichen FX-PnL aus
    - FOREX, DIV, FRTAX, Zinsen, Gebühren etc. werden als FX-Ereignisse mit
      PnL-Buchung getrackt

    Lots werden über alle Jahre aufgebaut (Multi-Year-Support), aber Gewinne/Verluste
    werden nur für Abflüsse im tax_year gezählt.

    Returns:
        dict per currency (mit gain/loss/net + raw_gain/raw_loss + days_negative),
        float total_gain (corrected), float total_loss (corrected),
        bool has_prior_data
    """
    import bisect

    # --- Build daily rate maps per currency from trades.csv ---
    daily_rates_raw = defaultdict(lambda: defaultdict(list))
    for t in trades:
        if _source_base_currency(t, base_currency) != base_currency:
            # Prior-year export in another base: its rates quote to that base.
            continue
        curr = t.get('currency', '')
        fx = safe_float(t.get('fxRateToBase'), 0)
        dt = (t.get('dateTime') or '')[:10]
        if curr and fx > 0 and dt:
            daily_rates_raw[curr][dt].append(fx)

    rate_maps = {}
    sorted_dates_map = {}
    for curr, dates in daily_rates_raw.items():
        rate_maps[curr] = {d: sum(r) / len(r) for d, r in dates.items()}
        sorted_dates_map[curr] = sorted(rate_maps[curr].keys())

    def get_daily_rate(curr, day):
        """Get rate for currency on date, interpolating to nearest available date."""
        cmap = rate_maps.get(curr, {})
        if day in cmap:
            return cmap[day]
        sorted_d = sorted_dates_map.get(curr, [])
        if not sorted_d:
            return 0
        idx = bisect.bisect_left(sorted_d, day)
        if idx == 0:
            return cmap[sorted_d[0]]
        if idx >= len(sorted_d):
            return cmap[sorted_d[-1]]
        return cmap[sorted_d[idx - 1]]  # use previous available day

    # --- Process fx_transactions: corrected-Pfad sieht ALLE Events, raw-Pfad
    # nur PnL-relevante (alte Logik). Engine intern unterscheidet via activityCode. ---
    by_currency = defaultdict(list)
    starting_balances = {}  # curr -> (balance, date_str, fx)

    # Detect multi-year data
    starting_balance_total = 0.0
    for tx in fx_transactions:
        if tx.get('activityDescription') == 'Starting Balance':
            starting_balance_total += abs(safe_float(tx.get('balance'), 0))

    has_prior_data = starting_balance_total < 100

    for tx in fx_transactions:
        curr = tx.get('currency', '')
        if not curr:
            continue

        activity_desc = tx.get('activityDescription', '')
        code = tx.get('activityCode', '')

        # Starting Balance → wird in starting_balances gesammelt (auch negative Werte,
        # damit der Saldo-Tracker im corrected-Pfad mit der Schuld startet)
        if activity_desc == 'Starting Balance':
            balance = safe_float(tx.get('balance'), 0)
            date_str = tx.get('date', '')
            fx = safe_float(tx.get('fxRateToBase'), 0)
            if fx <= 0 or abs(fx - 1.0) < 0.001:
                fx = get_daily_rate(curr, date_str[:10])
            # Kein Rate-Fallback auf 1.0 (würde bei positivem SB Phantom-PnL erzeugen).
            # Bei fx<=0 wird ein unbewerteter Lot angelegt: FIFO-Reihenfolge und Saldo
            # bleiben korrekt, PnL wird erst bei Events mit bekannter Basis gerechnet.
            starting_balances[curr] = (balance, date_str, fx if fx > 0 else 0.0)
            continue

        # Ending Balance: nicht verarbeiten
        if activity_desc == 'Ending Balance':
            continue

        date_str = tx.get('date', '')
        amount = safe_float(tx.get('amount'), 0)
        if abs(amount) < 0.001:
            continue

        fx = safe_float(tx.get('fxRateToBase'), 0)

        # Rate substitution for entries with fxRateToBase ≈ 1.0
        if fx <= 0 or abs(fx - 1.0) < 0.001:
            # Prefer daily rate from trades.csv (date-specific)
            fx = get_daily_rate(curr, date_str[:10])
            # Fallback for currencies with no trade data: FOREX tradePrice
            if fx <= 0 and code == 'FOREX':
                symbol = tx.get('symbol', '')
                tp = safe_float(tx.get('tradePrice'), 0)
                if symbol.startswith('EUR.') and tp > 0:
                    fx = 1.0 / tp

        txid = tx.get('transactionID', '')
        # Auch ohne Rate muss der Saldo-Tracker das Event sehen. Die Engine führt
        # solche Beträge als unbewertete Lots und unterdrückt nur die PnL-Buchung.
        by_currency[curr].append((date_str, txid, amount, fx if fx > 0 else 0.0, code))

    # --- Engine-Run per currency ---
    if has_prior_data:
        print(f"FX: Multi-Year-Daten erkannt. FIFO-Lots werden vollständig aufgebaut.")
    elif starting_balance_total > 0.01:
        print(f"FX: Nur Steuerjahr {tax_year} geladen. Anfangsbestände ({starting_balance_total:,.0f} Fremdwährung) "
              f"werden zum 01.01.-Kurs angesetzt (Vereinfachung).")

    results = {}
    total_gain = 0.0
    total_loss = 0.0

    for curr in sorted(by_currency.keys()):
        events = sorted(by_currency[curr], key=lambda ev: _fx_event_sort_key(ev[0], ev[1]))
        sb_balance, sb_date, sb_fx = starting_balances.get(curr, (0.0, '', 1.0))
        state = _init_fx_state(sb_balance, sb_date, sb_fx)

        for date_str, _txid, amount, fx, code in events:
            _process_fx_event(state, date_str, amount, fx, code, tax_year)
        _finalize_fx_state(state, tax_year, statement_end)

        gain = state['gain_corrected']
        loss = state['loss_corrected']
        raw_gain = state['gain_raw']
        raw_loss = state['loss_raw']
        days_neg = len(state['days_negative'])

        # Currency in results aufnehmen, wenn PnL existiert ODER Margin-Phasen vorlagen
        # (auch ohne PnL relevant für UI-Anzeige der negativen Tage).
        has_any = (abs(gain) > 0.01 or abs(loss) > 0.01
                   or abs(raw_gain) > 0.01 or abs(raw_loss) > 0.01
                   or days_neg > 0)
        if has_any:
            results[curr] = {
                'gain': gain,
                'loss': loss,
                'net': gain + loss,
                'lots_remaining': len(state['lots_corrected']),
                'disposals_count': state['disposals_corrected'],
                'raw_gain': raw_gain,
                'raw_loss': raw_loss,
                'raw_net': raw_gain + raw_loss,
                'raw_disposals_count': state['disposals_raw'],
                'days_negative': days_neg,
                'final_balance': state['balance'],
                'starting_balance': sb_balance,
            }
            total_gain += gain
            total_loss += loss

    return results, total_gain, total_loss, has_prior_data


def _get_open_option_sells(trades, a_cat, strike, expiry, pc, assignment_qty_for_series,
                           underlying=None, alias_map=None):
    """Return only SELL trades still open after FIFO-consuming closed positions.

    IBKR may have multiple SELL ExchTrades for the same option series (strike/expiry/putCall).
    Some may have been bought back (BUY ExchTrade) or expired worthless before an assignment.
    This function uses FIFO to determine which sells are still open:
      close_qty = total_sell_qty - assignment_qty_for_series
    The oldest close_qty sells are consumed; the remaining are returned with '_open_qty' set.

    Wenn `underlying` angegeben ist, werden nur Sells fuer dieses Underlying
    beruecksichtigt — wichtig, weil verschiedene Aktien dieselbe strike/expiry-
    Kombination haben koennen (z.B. KWEB P 30 exp 2024-12-20 vs FXI P 30 exp
    2024-12-20). `alias_map` erlaubt dabei conid-/ISIN-belegte Tickerwechsel,
    ohne auf unsicheres String-Raten zurueckzufallen.
    """
    # Nur eröffnende Verkäufe (openCloseIndicator): ein Long-Verkauf derselben
    # Serie trägt keine Prämie; bei C;O zählt nur der eröffnende Anteil.
    all_sells = sorted(
        [t for t in trades
         if t.get('assetCategory') == a_cat
         and t.get('strike') == strike
         and t.get('expiry') == expiry
         and t.get('putCall') == pc
         and _option_is_sell_open(t)
         and (underlying is None
              or _symbols_equivalent(
                  t.get('underlyingSymbol', ''), underlying, alias_map))],
        key=lambda t: t.get('dateTime', '') or t.get('tradeDate', '')
    )
    total_sell_qty = sum(int(round(_option_sell_open_quantity(t))) for t in all_sells)
    close_qty = max(0, total_sell_qty - assignment_qty_for_series)

    remaining_close = close_qty
    open_sells = []
    for s in all_sells:
        s_qty = int(round(_option_sell_open_quantity(s)))
        if remaining_close >= s_qty:
            remaining_close -= s_qty
            continue  # Fully consumed by close (buyback or expiry)
        elif remaining_close > 0:
            open_qty = s_qty - remaining_close
            remaining_close = 0
            s_copy = dict(s)
            s_copy['_open_qty'] = open_qty
            open_sells.append(s_copy)
        else:
            s_copy = dict(s)
            s_copy['_open_qty'] = s_qty
            open_sells.append(s_copy)
    return open_sells


def _consume_open_sells_fifo(originals_state, a_qty, mult, base_currency='EUR', usd_to_eur_rates=None):
    """FIFO-Konsum aus open Sells fuer eine einzelne Andienung.

    originals_state: Liste von _get_open_option_sells()-Dicts (sortiert nach
    dateTime aufsteigend). Wird IN-PLACE mutiert: '_open_qty' wird pro Eintrag
    reduziert um die durch diese Andienung verbrauchte Menge.

    Wichtig: premium_eur wird per-Fill akkumuliert, nicht ueber einen kontrakt-
    gewichteten FX-Mittelwert. Sonst entstehen bei Fills mit unterschiedlichen
    Preisen und FX-Raten Konversionsfehler (Issue Codex P2).

    Returns: (premium_raw, commission_raw, fx_weighted, premium_eur, sells_consumed, consumed_qty)
    - premium_raw, commission_raw: Brutto-Werte in Trade-Waehrung
    - fx_weighted: kontrakt-gewichtete Summe der fxRateToBase (nur fuer Display
      des effektiven Mittelkurses; NICHT fuer EUR-Konversion verwenden)
    - premium_eur: NETTO-EUR (Praemie + Kommission), per-Fill exakt umgerechnet
    - sells_consumed: Liste von (orig_dict, consume_qty) fuer Detail-Tracking
    """
    remaining = a_qty
    premium_raw = 0.0
    commission_raw = 0.0
    fx_weighted = 0.0
    premium_eur = 0.0
    consumed = 0
    sells_consumed = []
    for orig in originals_state:
        if remaining <= 0:
            break
        q_avail = orig.get('_open_qty', 0)
        if q_avail <= 0:
            continue
        consume = min(remaining, q_avail)
        components = _premium_components_for_consumed_sell(
            orig, consume, mult, base_currency, usd_to_eur_rates
        )
        if components is None:
            orig['_open_qty'] = q_avail - consume
            remaining -= consume
            continue
        premium_raw += components['premium_raw']
        commission_raw += components['commission_raw']
        fx_weighted += components['fx_weighted']
        premium_eur += components['premium_eur']
        consumed += consume
        sells_consumed.append((orig, consume))
        orig['_open_qty'] = q_avail - consume
        remaining -= consume
    return premium_raw, commission_raw, fx_weighted, premium_eur, sells_consumed, consumed


def _consume_assignment_fifo_matches(matches, assignment_multiplier,
                                     base_currency='EUR',
                                     usd_to_eur_rates=None, raw_only=False):
    """Berechnet die Prämie aus splitfaehig vorab zugeordneten SELL-Slices.

    Die Praemie verwendet Menge und Multiplikator des urspruenglichen SELLs.
    Fuer Aktienrouting und Detailausgabe wird dagegen die durch die
    Kapitalmassnahme entstandene neue Assignment-Menge weitergereicht.

    Returns dieselbe Aggregat-Struktur wie _consume_open_sells_fifo; Eintraege
    in sells_consumed sind hier (sell, alte_menge, neue_menge).
    """
    premium_raw = 0.0
    commission_raw = 0.0
    fx_weighted = 0.0
    premium_eur = 0.0
    consumed_assignment_qty = 0.0
    sells_consumed = []

    for match in matches:
        sell = match['sell']
        sell_qty = safe_float(match.get('sell_quantity'), 0.0)
        assignment_qty = safe_float(
            match.get('assignment_quantity'), 0.0
        )
        if sell_qty <= 0 or assignment_qty <= 0:
            continue
        sell_multiplier_value = safe_float(sell.get('multiplier'), 0.0)
        if sell_multiplier_value <= 0:
            sell_multiplier_value = assignment_multiplier
        sell_multiplier = int(sell_multiplier_value)
        components = _premium_components_for_consumed_sell(
            sell, sell_qty, sell_multiplier,
            base_currency, usd_to_eur_rates, raw_only=raw_only,
        )
        if components is None:
            continue
        premium_raw += components['premium_raw']
        commission_raw += components['commission_raw']
        fx_weighted += components['fx_weighted']
        premium_eur += components['premium_eur']
        consumed_assignment_qty += assignment_qty
        sells_consumed.append((sell, sell_qty, assignment_qty))

    return (
        premium_raw,
        commission_raw,
        fx_weighted,
        premium_eur,
        sells_consumed,
        consumed_assignment_qty,
    )


def _premium_components_for_consumed_sell(orig, consume, mult, base_currency='EUR',
                                          usd_to_eur_rates=None, raw_only=False):
    """Return premium components for a consumed SELL slice.

    raw_only: the caller needs trade-currency amounts only; premium_eur is 0
    and no USD/EUR rate is looked up.
    """
    if orig.get('_open_rate_eur') and consume > 0:
        # Aus einem Closed Lot rekonstruiert (_reconstruct_prior_openings):
        # Nettoprämie und Kurs stehen fest, ohne Umweg über Preis und
        # Multiplikator. Eine Nettoprämie kann auch negativ sein.
        net_raw = (safe_float(orig.get('proceeds')) * consume
                   / abs(safe_float(orig.get('quantity'))))
        return {
            'quantity': consume,
            'premium_raw': net_raw,
            'commission_raw': 0.0,
            'net_premium_raw': net_raw,
            'fx_weighted': safe_float(orig.get('fxRateToBase')) * consume,
            'premium_eur': 0.0 if raw_only else net_raw * orig['_open_rate_eur'],
        }
    price = safe_float(orig.get('tradePrice')) or safe_float(orig.get('closePrice'))
    if price <= 0 or consume <= 0:
        return None
    orig_full_qty = abs(int(safe_float(orig.get('quantity'))))
    comm_full = safe_float(orig.get('ibCommission'), 0)
    comm_share = comm_full * consume / orig_full_qty if orig_full_qty else 0
    premium_raw = price * mult * consume
    net_raw = premium_raw + comm_share
    fx = safe_float(orig.get('fxRateToBase'), 1.0)
    # A prior-year SELL converts with the base of its own export: the amount
    # taxed in the selling year, also after a switch between EUR and USD.
    if raw_only:
        premium_eur = 0.0
    elif _source_base_currency(orig, base_currency) == 'EUR':
        premium_eur = net_raw * fx
    else:
        sd = parse_date(orig.get('tradeDate') or orig.get('dateTime') or orig.get('reportDate'))
        premium_eur = net_raw * fx * _usd_to_eur_rate(sd, usd_to_eur_rates)
    return {
        'quantity': consume,
        'premium_raw': premium_raw,
        'commission_raw': comm_share,
        'net_premium_raw': net_raw,
        'fx_weighted': fx * consume,
        'premium_eur': premium_eur,
    }


def _build_stillhalter_details_for_assignment(a, strike, expiry, pc, a_qty, mult, tax_year,
                                              sells_consumed, premium_raw, commission_raw,
                                              premium_eur, base_currency='EUR',
                                              usd_to_eur_rates=None):
    """Build assignment details split by original SELL year.

    sells_consumed akzeptiert (sell, sell_qty) fuer normale Serien und
    (sell, sell_qty, assignment_qty) fuer Kapitalmassnahmen. So wird die
    historische Praemie mit der alten Menge berechnet, aber auf die neue
    Kontraktzahl und den neuen Assignment-Multiplikator verteilt.
    """
    assignment_date = parse_date(a.get('dateTime') or a.get('tradeDate'))
    detail_parts = {}
    for consumed in sells_consumed:
        orig, consume_qty = consumed[:2]
        assignment_qty = consumed[2] if len(consumed) > 2 else consume_qty
        od = parse_date(orig.get('dateTime') or orig.get('tradeDate'))
        orig_mult_value = safe_float(orig.get('multiplier'), 0.0)
        if orig_mult_value <= 0:
            orig_mult_value = mult
        orig_mult = int(orig_mult_value)
        components = _premium_components_for_consumed_sell(
            orig, consume_qty, orig_mult, base_currency, usd_to_eur_rates
        )
        if components is None:
            continue
        if od is None:
            od = assignment_date
        if od is None:
            continue
        yr = od.year
        if yr not in detail_parts:
            detail_parts[yr] = {
                'orig_sell_date': od,
                'quantity': 0,
                'premium_eur': 0.0,
                'premium_raw': 0.0,
                'commission_raw': 0.0,
            }
        part = detail_parts[yr]
        if od < part['orig_sell_date']:
            part['orig_sell_date'] = od
        part['quantity'] += assignment_qty
        part['premium_eur'] += components['premium_eur']
        part['premium_raw'] += components['net_premium_raw']
        part['commission_raw'] += components['commission_raw']

    if not detail_parts:
        detail_parts[tax_year] = {
            'orig_sell_date': assignment_date,
            'quantity': a_qty,
            'premium_eur': premium_eur,
            'premium_raw': premium_raw + commission_raw,
            'commission_raw': commission_raw,
        }

    def _detail_sort_key(item):
        d = item[1]['orig_sell_date'] or assignment_date
        return str(d) if d else ''

    details = []
    for yr, part in sorted(detail_parts.items(), key=_detail_sort_key):
        details.append({
            'symbol': a.get('symbol') or a.get('description') or f"{strike} {expiry} {pc}",
            'assetCategory': a.get('assetCategory', ''),
            'underlyingSymbol': a.get('underlyingSymbol', ''),
            'underlyingConid': a.get('underlyingConid', ''),
            'currency': a.get('currency', ''),
            'strike': strike,
            'expiry': expiry,
            'putCall': pc,
            'quantity': part['quantity'],
            'multiplier': mult,
            'premium_eur': part['premium_eur'],
            'premium_raw': part['premium_raw'],
            'commission_raw': part['commission_raw'],
            'assignment_date': str(assignment_date) if assignment_date else '',
            'assignment_datetime': normalize_ibkr_datetime(
                a.get('dateTime') or ''),
            'assignment_trade_date': (a.get('tradeDate') or (a.get('dateTime') or '')[:10]),
            'orig_sell_date': str(part['orig_sell_date']) if part['orig_sell_date'] else '',
            'orig_sell_year': yr,
            'is_cross_year': yr < tax_year,
        })
    return details


def _put_assignment_relevant_dates(det):
    dates = {
        (det.get('assignment_date') or '')[:10],
        (det.get('assignment_trade_date') or '')[:10],
    }
    dates.discard('')
    return dates


def _symbol_root(value):
    """Erstes Token eines IBKR-Symbols ('BRK B' -> 'BRK'); leer-sicher."""
    parts = (value or '').split()
    return parts[0] if parts else ''


def _build_underlying_alias_map(trades, closed_lots=None, instruments=None,
                                linked_symbols=None):
    """Symbol-Aequivalenzklassen fuer das Option↔Aktien-Matching (Issue #83).

    IBKR fuehrt dieselbe Aktie unter verschiedenen Symbolen: Handelsplatz-
    Suffix auf der STK-Row ('CONd') vs. Options-Underlying ('CON'), oder
    Ticker-Umbenennung im Jahresverlauf (NYCB→FLG). Reines String-Matching
    verfehlt dann die Andienungs-Korrekturen — die Praemie bliebe in der
    Aktien-Kostenbasis eingebettet und wuerde doppelt versteuert. Die stabile
    Identitaet ist die conid (STK-Row: conid, Options-Row: underlyingConid),
    Fallback ISIN/CUSIP (isin/securityID vs. underlyingSecurityID). Symbole,
    die eine conid oder Security-ID teilen, bilden eine Gruppe; jede Gruppe
    erhaelt ein kanonisches Symbol (das haeufigste auf STK-Rows gesehene,
    Tie-Break alphabetisch).

    Symbole werden EXAKT wie im Feld registriert (kein _symbol_root):
    Klassen-Aktien ('BRK A' vs. 'BRK B') haben verschiedene conids/ISINs und
    duerfen nicht ueber ein manufakturiertes Wurzel-Symbol verschmelzen.

    ``linked_symbols``: weitere belegte Gruppen gleicher Aktie als
    (Symbol, conid)-Paare, z.B. altes und neues Symbol eines Splits mit
    Identitaetswechsel (Issue #98, _split_symbol_links), fuer die keine
    gemeinsame conid/ISIN existiert. Die conids zaehlen fuer die
    Mehrdeutigkeitspruefung: Traegt das alte Symbol spaeter eine andere
    conid, verbindet die Gruppe nichts. conids derselben Gruppe gelten
    dabei als eine Aktie (Kette OLD/401 → NEW/402 → NEW/403: NEW mit
    402 und 403 ist kein wiederverwendetes Symbol).

    Reine Funktion: liefert {symbol: kanonisches_symbol} nur fuer Gruppen mit
    mindestens zwei Symbolen und mindestens einem STK-seitigen Mitglied;
    alle uebrigen Symbole bleiben ausserhalb der Map (Identitaet via
    _canon_symbol-Fallback).
    """
    id_groups = {}      # ('C'|'I', wert) -> set(symbole)
    stk_counts = {}     # symbol -> Anzahl STK-Row-Sichtungen
    symbol_conids = {}  # symbol -> beobachtete conids
    symbol_isins = {}   # symbol -> beobachtete ISINs/Security-IDs

    def register(symbol, conid, isins, stk_side=False):
        symbol = (symbol or '').strip()
        if not symbol:
            return
        if stk_side:
            stk_counts[symbol] = stk_counts.get(symbol, 0) + 1
        conid = (conid or '').strip()
        if conid:
            id_groups.setdefault(('C', conid), set()).add(symbol)
            symbol_conids.setdefault(symbol, set()).add(conid)
        for isin in isins:
            isin = (isin or '').strip()
            if isin:
                id_groups.setdefault(('I', isin), set()).add(symbol)
                symbol_isins.setdefault(symbol, set()).add(isin)

    for t in trades or []:
        cat = t.get('assetCategory')
        if cat == 'STK':
            register(t.get('symbol'), t.get('conid'),
                     (t.get('isin'), t.get('securityID')), stk_side=True)
        elif cat == 'OPT':
            # Nur OPT: FOP/FSFOP-Underlyings sind Futures, keine Aktien.
            register(t.get('underlyingSymbol'), t.get('underlyingConid'),
                     (t.get('underlyingSecurityID'),))
    for lot in closed_lots or []:
        if lot.get('assetCategory') == 'STK':
            register(lot.get('symbol'), lot.get('conid'),
                     (lot.get('isin'), lot.get('securityID')), stk_side=True)
    for fi in instruments or []:
        if fi.get('assetCategory') == 'STK':
            register(fi.get('symbol'), fi.get('conid'), (fi.get('isin'),),
                     stk_side=True)
    conid_parent = {}  # durch Kapitalmassnahmen belegte conid-Ketten

    def find_conid(conid):
        conid_parent.setdefault(conid, conid)
        while conid_parent[conid] != conid:
            conid_parent[conid] = conid_parent[conid_parent[conid]]
            conid = conid_parent[conid]
        return conid

    for idx, pairs in enumerate(linked_symbols or ()):
        members = set()
        conids = []
        for symbol, conid in pairs:
            symbol = (symbol or '').strip()
            conid = (conid or '').strip()
            if symbol:
                register(symbol, conid, ())
                members.add(symbol)
            if conid:
                conids.append(conid)
        for conid in conids[1:]:
            conid_parent[find_conid(conid)] = find_conid(conids[0])
        if len(members) > 1:
            id_groups.setdefault(('L', idx), set()).update(members)

    # Ein wiederverwendetes Broker-Symbol darf nicht als transitive Bruecke
    # zwischen verschiedenen Wertpapieren dienen. conid ist primaer; nur wenn
    # sie fehlt, entscheidet eine mehrdeutige Security-ID-Zuordnung.
    ambiguous_symbols = {
        symbol
        for symbol in set(symbol_conids) | set(symbol_isins)
        if (len({find_conid(c) for c in symbol_conids.get(symbol, set())}) > 1
            or (not symbol_conids.get(symbol)
                and len(symbol_isins.get(symbol, set())) > 1))
    }

    # Union-Find ueber eindeutige Symbole (Kanten: gemeinsame conid/Security-ID)
    parent = {}

    def find(sym):
        parent.setdefault(sym, sym)
        while parent[sym] != sym:
            parent[sym] = parent[parent[sym]]
            sym = parent[sym]
        return sym

    for members in id_groups.values():
        ordered = sorted(members - ambiguous_symbols)
        if not ordered:
            continue
        root = find(ordered[0])
        for other in ordered[1:]:
            other_root = find(other)
            if other_root != root:
                parent[other_root] = root

    components = {}
    for sym in parent:
        components.setdefault(find(sym), set()).add(sym)

    alias_map = {}
    for members in components.values():
        if len(members) < 2:
            continue
        stk_seen = [m for m in members if stk_counts.get(m)]
        if not stk_seen:
            continue  # keine Aktien-Row vorhanden — nichts, wogegen gematcht wuerde
        canonical = min(stk_seen, key=lambda m: (-stk_counts[m], m))
        for m in members:
            alias_map[m] = canonical
    return alias_map


def _canon_symbol(sym, alias_map):
    """Kanonisches Aktien-Symbol fuer das Option↔Aktien-Matching (Issue #83)."""
    if not alias_map or not sym:
        return sym
    return alias_map.get(sym, sym)


def _symbols_equivalent(sym, other, alias_map=None):
    """True wenn zwei Symbole dieselbe Aktie bezeichnen (direkt oder via Alias)."""
    if sym == other:
        return True
    if not alias_map:
        return False
    return alias_map.get(sym, sym) == alias_map.get(other, other)


def _stock_symbol_for_matching(row, alias_map=None):
    """Aktien-Symbol ohne Verlust belegter Klassen-/Alias-Information.

    `underlyingSymbol` ist bereits ein reines Symbol und bleibt immer intakt.
    Beim `symbol`-Fallback wird ein vollständiger, in der stabilen Alias-Map
    belegter Ticker (z.B. ``BRK B``) ebenfalls erhalten. Nur unbekannte
    Freitext-/Legacy-Werte fallen wie bisher auf das erste Token zurück.
    """
    underlying = (row.get('underlyingSymbol') or '').strip()
    if underlying:
        return underlying
    symbol = (row.get('symbol') or '').strip()
    if not symbol:
        return ''
    if alias_map and symbol in alias_map:
        return symbol
    return _symbol_root(symbol)


def _detail_underlying_symbol(det, alias_map=None):
    """Kanonisches Aktien-Underlying eines Stillhalter-Details."""
    underlying = (det.get('underlyingSymbol') or '').strip()
    if not underlying:
        underlying = _symbol_root(det.get('symbol'))
    return _canon_symbol(underlying, alias_map)


def _alias_currency_ok(row_currency, option_currency):
    """Waehrungs-Guard fuer Alias-vermittelte Matches (Issue #83, Review F1).

    Die Alias-Map ueberbrueckt verschiedene Listings desselben Instruments.
    Die Stillhalter-Korrektur subtrahiert die Praemie aber in der OPTIONS-
    Waehrung von den Roh-Feldern der Aktien-Row (Row-Waehrung) — bei einem
    Cross-Currency-Listing-Paar (z.B. US-Option, Verkauf ueber die EUR-
    Listung) waere das ein Waehrungsmix (§20 Abs. 4 S. 1 EStG verlangt
    EUR-Ermittlung mit tagesgenauen Kursen). Solche Matches werden
    konservativ NICHT korrigiert (Verhalten wie vor Issue #83: Praemie
    bleibt eigenstaendig in Topf 2, keine Basis-Korrektur). Fehlt eine der
    beiden Waehrungsangaben, greift der Guard nicht.
    """
    row_currency = (row_currency or '').strip()
    option_currency = (option_currency or '').strip()
    if not row_currency or not option_currency:
        return True
    return row_currency == option_currency


def _long_put_exercise_short_openings(trades, det, underlying, alias_map=None):
    """Return quantity-capped stock shorts proven to stem from long-put exercise.

    The narrow ratio/debit-spread exception needs two linked IBKR BookTrades:
    a zero-price long-put close and an opening stock SELL at the exercised
    strike. Both must have the exact same timestamp, underlying and currency.
    The returned capacity is capped by both option multiplier quantity and
    stock quantity, so unrelated same-day stock shorts cannot borrow the marker.
    """
    relevant_dates = _put_assignment_relevant_dates(det)
    if not relevant_dates:
        return []

    option_currency = det.get('currency')
    exercises = []
    stock_openings = []
    for trade in trades:
        if trade.get('assetCategory') != 'OPT':
            continue
        if trade.get('transactionType') != 'BookTrade':
            continue
        if (trade.get('buySell') or '').upper() != 'SELL':
            continue
        if (trade.get('putCall') or '').upper() != 'P':
            continue
        open_close = {
            part.strip().upper()
            for part in (trade.get('openCloseIndicator') or '').split(';')
        }
        if 'C' not in open_close:
            continue
        if safe_float(trade.get('quantity'), 0) >= 0:
            continue
        if abs(safe_float(trade.get('tradePrice'), 0)) > 0.000001:
            continue
        if abs(safe_float(trade.get('fifoPnlRealized'), 0)) > 0.01:
            continue

        timestamp = (trade.get('dateTime') or '').strip()
        strike = safe_float(trade.get('strike'), 0)
        shares = (
            abs(safe_float(trade.get('quantity'), 0))
            * abs(safe_float(trade.get('multiplier'), 100))
        )
        if not timestamp or strike <= 0 or shares <= 0:
            continue
        trade_underlying = (
            (trade.get('underlyingSymbol') or '').strip()
            or _symbol_root(trade.get('symbol'))
        )
        if not _symbols_equivalent(trade_underlying, underlying, alias_map):
            continue
        if not _alias_currency_ok(trade.get('currency'), option_currency):
            continue

        trade_dates = {
            (trade.get('reportDate') or '')[:10],
            (trade.get('tradeDate') or '')[:10],
            (trade.get('dateTime') or '')[:10],
        } - {''}
        if trade_dates & relevant_dates:
            exercises.append({
                'trade': trade,
                'timestamp': timestamp,
                'strike': strike,
                'shares': shares,
                'currency': trade.get('currency'),
            })

    if not exercises:
        return []

    for trade in trades:
        if trade.get('assetCategory') != 'STK':
            continue
        if trade.get('transactionType') != 'BookTrade':
            continue
        if (trade.get('buySell') or '').upper() != 'SELL':
            continue
        if safe_float(trade.get('quantity'), 0) >= 0:
            continue
        open_close = {
            part.strip().upper()
            for part in (trade.get('openCloseIndicator') or '').split(';')
        }
        if 'O' not in open_close:
            continue

        timestamp = (trade.get('dateTime') or '').strip()
        trade_price = safe_float(trade.get('tradePrice'), 0)
        shares = abs(safe_float(trade.get('quantity'), 0))
        if not timestamp or trade_price <= 0 or shares <= 0:
            continue
        trade_underlying = _stock_symbol_for_matching(trade, alias_map)
        if not _symbols_equivalent(trade_underlying, underlying, alias_map):
            continue
        if not _alias_currency_ok(trade.get('currency'), option_currency):
            continue
        trade_dates = {
            (trade.get('reportDate') or '')[:10],
            (trade.get('tradeDate') or '')[:10],
            (trade.get('dateTime') or '')[:10],
        } - {''}
        if not trade_dates & relevant_dates:
            continue
        stock_openings.append({
            'trade': trade,
            'timestamp': timestamp,
            'trade_price': trade_price,
            'shares': shares,
            'currency': trade.get('currency'),
        })

    evidence = []
    stock_used = {}
    for exercise in exercises:
        remaining = exercise['shares']
        for stock in stock_openings:
            if remaining <= 0:
                break
            if stock['timestamp'] != exercise['timestamp']:
                continue
            if not _alias_currency_ok(stock['currency'], exercise['currency']):
                continue
            price_tolerance = max(0.01, abs(exercise['strike']) * 0.000001)
            if abs(stock['trade_price'] - exercise['strike']) > price_tolerance:
                continue
            stock_key = id(stock['trade'])
            available = stock['shares'] - stock_used.get(stock_key, 0.0)
            if available <= 0:
                continue
            take = min(available, remaining)
            stock_used[stock_key] = stock_used.get(stock_key, 0.0) + take
            evidence.append({
                'key': (id(exercise['trade']), stock_key, 'P_LONG_EXERCISE'),
                'open_datetime': exercise['timestamp'],
                'shares': take,
            })
            remaining -= take
    return evidence


def _claim_long_put_exercise_short_shares(match, evidence, consumed):
    """Claim the exercise-backed portion of one closed stock-short lot."""
    if not match.get('is_short_lot'):
        return 0.0
    open_datetime = (match.get('open_datetime') or '').strip()
    remaining = abs(safe_float(match.get('shares'), 0))
    if not open_datetime or remaining <= 0:
        return 0.0

    claimed = 0.0
    for item in evidence:
        if remaining <= 0:
            break
        if item.get('open_datetime') != open_datetime:
            continue
        key = item['key']
        available = item['shares'] - consumed.get(key, 0.0)
        if available <= 0:
            continue
        take = min(available, remaining)
        consumed[key] = consumed.get(key, 0.0) + take
        claimed += take
        remaining -= take
    return claimed


def _short_cover_pnl_carries_premium(match, det, premium_per_share_raw):
    """Plausibilität: trägt der realisierte Short-Cover-PnL die Prämie?

    IBKR bucht den Andienungs-BUY normalerweise zu (Strike − Prämie) je Aktie;
    der sofort realisierte Cover-PnL je Aktie ist dann Basis − Strike + Prämie.
    Der Exercise-Beleg allein beweist nur die Herkunft des Short-Lots, nicht
    die Einbettung — bucht IBKR zum reinen Strike, würde der Override die
    Prämie doppelt abziehen (Topf 1 zu niedrig). Deshalb wird die Formel hier
    am Lot nachgerechnet, bevor der Override die Kostenheuristik übersteuert.
    """
    shares = abs(safe_float(match.get('shares'), 0))
    if shares <= 0:
        return False
    pnl_per_share = match.get('pnl_per_share')
    if pnl_per_share is None:
        return False
    strike = safe_float(det.get('strike'), 0)
    if strike <= 0:
        return False
    cost_per_share = abs(safe_float(match.get('cost'), 0)) / shares
    expected_per_share = cost_per_share - strike + premium_per_share_raw
    tolerance = max(0.01, abs(premium_per_share_raw) * 0.05)
    return abs(safe_float(pnl_per_share, 0) - expected_per_share) <= tolerance


def _propagate_alias_isins(symbol_to_isin, alias_map):
    """Traegt die ISIN eines Alias-Gruppenmitglieds fuer alle Mitglieder nach.

    financial_instruments fuehrt nur das STK-Symbol ('CONd'); Lookups mit dem
    Options-Underlying ('CON') liefen sonst ins Leere (ETF-/Anlage-SO-Routing
    der Stillhalterpraemie). Mutiert symbol_to_isin in place, ueberschreibt
    nie vorhandene Eintraege.
    """
    groups = {}
    for member, canon in alias_map.items():
        groups.setdefault(canon, set()).add(member)
    for canon, members in groups.items():
        members = set(members) | {canon}
        # ISIN-Quelle: kanonisches Symbol zuerst (Review F3) — bei Gruppen mit
        # legitim verschiedenen ISINs (z.B. ISIN-Wechsel bei Rename) soll das
        # kanonische Listing gewinnen, nicht das alphabetisch erste Mitglied.
        isin = ''
        for m in [canon] + sorted(members - {canon}):
            if symbol_to_isin.get(m):
                isin = symbol_to_isin[m]
                break
        if isin:
            for m in members:
                symbol_to_isin.setdefault(m, isin)


_STOCK_SPLIT_RATIO = re.compile(
    r'\bSPLIT\s+(\d+(?:\.\d+)?)\s+FOR\s+(\d+(?:\.\d+)?)', re.IGNORECASE)
# IBKR-Typen der CorporateActions: FS Forward Split, RS Reverse Split,
# FI Forward Split mit neuer ISIN (ANET 4:1 im Dezember 2024).
_STOCK_SPLIT_TYPES = ('FS', 'RS', 'FI')


def _split_ratio_from_text(text):
    """Neue Aktien je alte Aktie aus 'SPLIT x FOR y', sonst None."""
    match = _STOCK_SPLIT_RATIO.search(text or '')
    if not match:
        return None
    new_shares, old_shares = float(match.group(1)), float(match.group(2))
    if new_shares <= 0 or old_shares <= 0:
        return None
    return new_shares / old_shares


def _split_quantities_consistent(rows, ratio):
    """Plausibilität eines Split-Paars (alte conid raus, neue conid rein).

    Das Verhältnis kommt aus dem Text, nicht aus den Mengen: bei einem
    Reverse Split werden Bruchstücke bar abgefunden (805 alte → 80 neue bei
    1:10). Die Mengen müssen deshalb nur bis auf eine Aktie zum Text passen.
    Eine einzelne Zeile (Split ohne conid-Wechsel) trägt nur die Zusatzmenge
    und ist so nicht prüfbar.
    """
    if len(rows) != 2:
        return len(rows) == 1
    qty_a, qty_b = (abs(safe_float(row.get('quantity'), 0)) for row in rows)
    if qty_a <= 0 or qty_b <= 0:
        return False
    return (abs(qty_b - qty_a * ratio) < 1.0 + 1e-9
            or abs(qty_a - qty_b * ratio) < 1.0 + 1e-9)


# Kennung des alten Wertpapiers am Anfang der IBKR-Beschreibung, z.B.
# "TLRY(US88688T1007) SPLIT 1 FOR 10 (...)": steht auf beiden Zeilen eines
# Splits mit conid-Wechsel und verbindet sie, wenn die actionID fehlt.
_SPLIT_EVENT_IDENTITY = re.compile(r'^\s*([^()]+?\([A-Z0-9]{9,12}\))')


def _build_stock_split_index(corporate_actions):
    """Aktien-Splits je conid aus der CorporateActions-Sektion (Issue #98).

    Nach einem Split führt IBKR offene Lots unter der neuen conid mit dem
    ursprünglichen openDateTime, aber in Stückzahlen nach dem Split weiter
    (belegt: ANET 4:1 und BTC 1:5 im Dezember/November 2024). Andienungen
    stehen dagegen in Stückzahlen vor dem Split. Der Index liefert pro conid
    die Split-Ereignisse mit Zeitstempel, Faktor (neue je alte Aktie) und
    allen conids des Ereignisses, damit Ketten (A→B→C) rückwärts verfolgt
    werden können. ``factor`` ist None, wenn das Verhältnis nicht belegt ist
    oder die Mengen ihm widersprechen; Aufrufer machen daraus einen Prüffall.
    """
    groups = defaultdict(list)
    for row in corporate_actions or []:
        if (row.get('assetCategory') or '').upper() != 'STK':
            continue
        level = (row.get('levelOfDetail') or '').upper()
        if level and level != 'DETAIL':
            continue
        text = ' '.join(filter(None, (row.get('actionDescription'),
                                      row.get('description'))))
        ratio = _split_ratio_from_text(text)
        if ratio is None and (row.get('type') or '').upper() not in _STOCK_SPLIT_TYPES:
            continue
        conid = (row.get('conid') or '').strip()
        timestamp = normalize_ibkr_datetime(
            row.get('dateTime') or row.get('reportDate') or '')[:19]
        if not conid or not timestamp:
            continue
        if len(timestamp) <= 10:
            timestamp = timestamp[:10] + ' 23:59:59'
        action_id = (row.get('actionID') or '').strip()
        if action_id:
            key = action_id
        else:
            identity = next((m.group(1) for m in (
                _SPLIT_EVENT_IDENTITY.match(row.get(field) or '')
                for field in ('actionDescription', 'description')) if m), '')
            # Ohne actionID und ohne Kennung bleibt offen, ob die Zeile zu
            # einem Paar alter/neuer conid gehört: Eine Kette ließe sich
            # dann nicht vollständig verfolgen (Prüffall statt Teilfaktor).
            key = ('identity', timestamp, identity) if identity \
                else ('unlinked', timestamp, conid)
        groups[key].append((row, conid, timestamp, ratio, text))

    index = defaultdict(list)
    for key, members in groups.items():
        rows = [m[0] for m in members]
        ratios = {m[3] for m in members if m[3] is not None}
        factor = ratios.pop() if len(ratios) == 1 else None
        issue = ''
        if isinstance(key, tuple) and key[0] == 'unlinked':
            factor = None
            issue = 'event_unlinked'
        elif factor is None:
            issue = 'ratio_missing'
        elif not _split_quantities_consistent(rows, factor):
            factor = None
            issue = 'quantity_mismatch'
        event = {
            'timestamp': max(m[2] for m in members),
            'factor': factor,
            'conids': tuple(sorted({m[1] for m in members})),
            'symbols': tuple(sorted({(m[0].get('symbol') or '').strip()
                                     for m in members} - {''})),
            'members': tuple(sorted({((m[0].get('symbol') or '').strip(), m[1])
                                     for m in members
                                     if (m[0].get('symbol') or '').strip()})),
            'description': next((m[4] for m in members if m[4]), ''),
            'action_id': key if isinstance(key, str) else '',
            'issue': issue,
        }
        for conid in event['conids']:
            index[conid].append(event)
    return dict(index)


def _split_symbol_links(split_index):
    """Symbole je Split-Ereignis mit Identitätswechsel (Issue #98).

    Wechselt mit dem Split auch das Symbol (alte und neue conid, neue ISIN,
    dieselbe actionID oder Wertpapier-Kennung), gibt es keine gemeinsame
    conid/ISIN, über die die Alias-Map die Andienung (altes Symbol) mit dem
    Lot (neues Symbol) verbindet. Das Ereignis belegt die Verbindung; der
    Faktor bleibt Sache von _split_factor_between (fehlt er, folgt der
    Prüffall statt einer stillen Doppelzählung der Prämie).

    Jede Verbindung besteht aus (Symbol, conid)-Paaren: Die Alias-Map prüft
    sie wie jede andere Sichtung auf Ticker-Wiederverwendung, damit ein
    später an eine andere Aktie vergebenes altes Symbol keine fremden
    Positionen verbindet. Auch Ereignisse ohne Symbolwechsel (nur neue
    conid) gehören dazu: Sie belegen, dass beide conids dieselbe Aktie
    sind, sonst hielte die Prüfung das Symbol einer Kette für
    wiederverwendet (Codex-Runde 6).
    """
    links = []
    seen = set()
    for events in (split_index or {}).values():
        for event in events:
            if id(event) in seen or event.get('issue') == 'event_unlinked':
                continue
            seen.add(id(event))
            if len(event.get('members') or ()) > 1:
                links.append(tuple(event.get('members') or ()))
    return links


def _split_factor_between(conid, open_ts, close_ts, split_index):
    """Kumulierter Split-Faktor einer Position zwischen Eröffnung und Schluss.

    Returns ``(factor, events)``: factor = Aktien zum Schluss je Aktie zur
    Eröffnung (1.0 ohne Split, None bei nicht belegtem Verhältnis), events =
    die angewandten Ereignisse, jüngstes zuerst.
    """
    conid = (conid or '').strip()
    open_ts = normalize_ibkr_datetime(open_ts or '')[:19]
    close_ts = normalize_ibkr_datetime(close_ts or '')[:19]
    if not conid or not open_ts or not split_index:
        return 1.0, []
    if close_ts and len(close_ts) <= 10:
        close_ts = close_ts[:10] + ' 23:59:59'
    factor = 1.0
    applied = []
    conids = {conid}
    upper = close_ts or '9999-12-31 23:59:59'
    upper_inclusive = True
    while True:
        candidates = []
        for current in conids:
            for event in split_index.get(current, ()):
                if any(event is seen for seen in applied):
                    continue
                ts = event['timestamp']
                if ts <= open_ts:
                    continue
                if ts > upper or (not upper_inclusive and ts == upper):
                    continue
                candidates.append(event)
        if not candidates:
            break
        event = max(candidates, key=lambda e: e['timestamp'])
        applied.append(event)
        if event['factor'] is None:
            return None, applied
        factor *= event['factor']
        conids = set(event['conids'])
        upper = event['timestamp']
        upper_inclusive = False
    return factor, applied


def _annotate_lot_split_factors(lots, split_index):
    """Hängt an STK-Lots den Split-Faktor seit ihrer Eröffnung an.

    ``_split_factor`` fehlt bei Lots ohne Split (Faktor 1). Mutiert die Lots
    in place; Unterstrich-Felder werden nie exportiert.
    """
    if not split_index:
        return
    for lot in lots or []:
        if lot.get('assetCategory') != 'STK':
            continue
        factor, events = _split_factor_between(
            lot.get('conid'), lot.get('openDateTime'),
            lot.get('dateTime') or lot.get('reportDate'), split_index)
        if events:
            lot['_split_factor'] = factor
            lot['_split_events'] = events


def _transferred_assignment_sales(closed_lots, assignments, tax_year,
                                  account_id=''):
    """Im Steuerjahr verkaufte Aktien-Lots aus Put-Andienungen anderer Konten.

    Nach einem Depotübertrag führt IBKR die Kostenbasis fort. Bei angedienten
    Aktien ist sie um die Prämie gemindert, die beim abgebenden Konto als
    Stillhalterprämie zählt; das Ergebnis des Verkaufs enthält sie noch einmal.
    Das ist ein Prüffall, keine Korrektur.

    ``assignments``: Käufe aus Put-Andienungen der übrigen hochgeladenen Konten
    (extract_ibkr_data.extract_put_assignment_purchases). Zuordnung nur über
    die ``transactionID`` des Kaufs: Das CLOSED_LOT trägt sie auch nach einem
    Übertrag und nach einem Split mit neuer conid. Ein Lot ohne ID stammt aus
    keiner IBKR-Andienung.

    ``premium_raw`` ist Strike minus Kostenbasis in Handelswährung. None ohne
    Strike, Kostenbasis oder belegtes Split-Verhältnis und wenn der Betrag
    nicht zwischen null und dem halben Strike liegt: Dann passt die Stückzahl
    nicht, etwa weil nur das abgebende Konto einen Split gebucht hat. Reine
    Funktion.
    """
    purchases = {a['transactionID']: a for a in assignments
                 if a.get('transactionID')}
    sales = []
    for lot in closed_lots:
        purchase = purchases.get(lot.get('transactionID') or '')
        shares = safe_float(lot.get('quantity'))
        sold = parse_date(lot.get('reportDate') or lot.get('dateTime'))
        if (not purchase or lot.get('assetCategory') != 'STK' or shares <= 0
                or not sold or sold.year != tax_year):
            continue
        premium = None
        # Andienung in Stückzahlen vor einem Split, Lot danach.
        factor = lot.get('_split_factor', 1.0)
        if factor and lot.get('cost') not in ('', None):
            at_strike = safe_float(purchase.get('tradePrice')) * shares / factor
            embedded = at_strike - safe_float(lot['cost'])
            if 0 < embedded < at_strike / 2:
                premium = embedded
        sales.append({
            'account_id': account_id,
            'symbol': lot.get('symbol') or purchase.get('symbol') or '',
            'from_account': purchase.get('accountId') or '',
            'assignment_date': (lot.get('openDateTime') or '')[:10],
            'sale_date': sold.isoformat(),
            'quantity': shares,
            'premium_raw': premium,
            'currency': lot.get('currency') or purchase.get('currency') or '',
        })
    return sales


def _suspected_prior_assignments(closed_lots, trades, assignments, tax_year,
                                 account_id=''):
    """Im Steuerjahr geschlossene Aktien-Lots, vermutlich aus einer Andienung,
    deren eröffnende Ausführung in keinem Export des Kontos steht.

    IBKR rechnet die Prämie einer angedienten Option in die Kostenbasis ein.
    Ohne die Eröffnung erkennt der Rechner das nicht, die Prämie bleibt im
    Ergebnis. Indiz ist die Buchungszeit 16:20:00 (New York): In allen echten
    Exporten tragen sie nur Andienungen und Ausübungen, nie ein Börsen-Trade.
    Nur ein Prüffall, keine Korrektur.

    ``assignments``: Put-Andienungen der übrigen hochgeladenen Konten. Diese
    Lots meldet _transferred_assignment_sales. Reine Funktion.
    """
    known = {row.get('transactionID') for row in [*trades, *assignments]
             if row.get('transactionID')}
    fills = {(row.get('conid'), row.get('dateTime')) for row in trades}
    suspected = []
    for lot in closed_lots:
        opened = lot.get('openDateTime') or ''
        closed = parse_date(lot.get('reportDate') or lot.get('dateTime'))
        if (lot.get('assetCategory') != 'STK' or opened[11:19] != '16:20:00'
                or not closed or closed.year != tax_year
                or lot.get('transactionID') in known
                or (lot.get('conid'), opened) in fills):
            continue
        suspected.append({
            'account_id': account_id,
            'symbol': lot.get('symbol') or '',
            'isin': lot.get('isin') or '',
            'open_date': opened[:10],
            'close_date': closed.isoformat(),
            'quantity': lot.get('quantity') or '',
            'side': 'short' if safe_float(lot.get('cost')) < 0 else 'long',
        })
    return suspected


def _split_event_summary(events):
    """Kurztext der Split-Ereignisse für Audit und Prüffälle."""
    parts = []
    for event in events or []:
        symbol = ', '.join(event.get('symbols') or ()) or '?'
        if event.get('factor') is None:
            ratio = {
                'quantity_mismatch': 'Mengen widersprechen dem Verhältnis',
                'event_unlinked': 'alte und neue conid nicht verbunden',
            }.get(event.get('issue'), 'Verhältnis unbelegt')
        elif event['factor'] >= 1:
            ratio = f"{event['factor']:g}:1"
        else:
            ratio = f"1:{1 / event['factor']:g}"
        parts.append(f"{symbol} {ratio} am {event['timestamp'][:10]}")
    return '; '.join(parts)


def _record_split_review(review, det, underlying, assignment_shares, dropped,
                         adjustments):
    """Lots mit unbelegtem Split-Verhältnis: Prüffall statt stiller Doppelzählung.

    Ohne Verhältnis lassen sich Andienungs- und Lot-Stücke nicht vergleichen.
    Die Prämie bleibt dann in Topf 2 und zusätzlich im Aktienergebnis; der
    Prüffall nennt die höchstens betroffene Prämie der Andienung.
    """
    if not review:
        return
    dropped.append({
        'underlying': underlying,
        'assignment_date': (det.get('assignment_date') or '')[:10],
        'leftover_shares': assignment_shares,
        'leftover_raw': safe_float(det.get('premium_raw'), 0.0),
        'reason': 'stock_split_ratio_unknown',
    })
    for item in review:
        adjustments.append({
            'underlying': underlying,
            'symbol': item.get('symbol') or underlying,
            'putCall': det.get('putCall', ''),
            'assignment_date': (det.get('assignment_date') or '')[:10],
            'split_factor': None,
            'splits': item.get('splits', ''),
            'assignment_shares': None,
            'lot_shares': item.get('lot_quantity'),
            'correction_raw': 0.0,
            'currency': det.get('currency', ''),
            'status': 'unbelegt',
        })
    print(f"  (!) WARNUNG: {underlying}: Split zwischen Andienung und Verkauf "
          f"ohne belegtes Verhältnis ({review[0].get('splits', '')}). "
          f"Stillhalter-Korrektur nicht angewendet, Prämie bleibt ggf. im "
          f"Aktienergebnis; bitte Kapitalmaßnahme prüfen.")


def _record_split_adjustment(adjustments, det, underlying, match,
                             correction_per_share_raw, source):
    """Transparenz: Andienungskorrektur über einen Split umgerechnet (Issue #98)."""
    factor = match.get('split_factor', 1.0)
    if factor is None or abs(factor - 1.0) < 1e-12:
        return
    shares = safe_float(match.get('shares'), 0.0)
    adjustments.append({
        'underlying': underlying,
        'symbol': match.get('symbol') or underlying,
        'putCall': det.get('putCall', ''),
        'assignment_date': (det.get('assignment_date') or '')[:10],
        'split_factor': factor,
        'splits': _split_event_summary(match.get('split_events')),
        'assignment_shares': shares,
        'lot_shares': shares * factor,
        'correction_raw': correction_per_share_raw * shares,
        'currency': det.get('currency', ''),
        'source': source,
        'status': 'umgerechnet',
    })


def _put_lot_above_strike_review(det, underlying, match, premium_per_share_raw):
    """Prüffall, wenn ein zeitlich passendes Long-Lot deutlich ÜBER dem Strike liegt.

    Basis zum Strike ist ein bekanntes IBKR-Muster (Prämie nicht eingebettet)
    und bleibt still. Liegt die Basis je Andienungsstück darüber, erklärt die
    Andienung das Lot nicht: am selben Tag zugekauft oder Reverse Split ohne
    Kapitalmaßnahmen-Daten (Issue #98). Short-Lots tragen in 'cost' den
    Verkaufserlös und sind ausgenommen. Returns den Eintrag oder None.
    """
    strike = safe_float(det.get('strike'), 0)
    shares = match.get('shares') or 0
    if strike <= 0 or shares <= 0 or match.get('is_short_lot'):
        return None
    cost_per_share = safe_float(match.get('cost'), 0) / shares
    if cost_per_share <= strike * 1.01 + 0.05:
        return None
    return {
        'underlying': underlying,
        'assignment_date': (det.get('assignment_date') or '')[:10],
        'leftover_shares': shares,
        'leftover_raw': premium_per_share_raw * shares,
        'reason': 'put_lot_basis_above_strike',
        'open_date': match.get('open_date', ''),
        'close_date': match.get('close_date', ''),
    }


def _warn_put_lot_above_strike(item):
    print(f"  (!) WARNUNG: {item['underlying']}: Aktien-Lot vom "
          f"{item['open_date']} passt zur Put-Andienung, seine "
          f"Kostenbasis liegt aber über dem Strike. Keine "
          f"Korrektur angewendet; bitte prüfen.")


def _put_assignment_closed_lot_matches(closed_lots, det, underlying, shares, consumed=None,
                                       alias_map=None, review=None):
    """Return STK closed-lot slices that originate from this put assignment.

    `consumed` (optional dict, key: id(lot)) trackt bereits geclaimte Lot-Shares
    über mehrere Details hinweg. Ohne geteilten State claimen zwei Same-Day-
    Andienungen desselben Underlyings denselben Lot-Slice doppelt, die zweite
    Korrektur verfällt und der spätere Verkauf behält die eingebettete Prämie
    (Audit-Finding F3 / Codex-Review P2).
    `alias_map`: Symbol-Aequivalenzklassen (Issue #83, 'CON' ↔ 'CONd').

    Split zwischen Andienung und Verkauf (Issue #98): `shares` und das Feld
    'shares' der Treffer stehen in Stückzahlen der Andienung, 'lot_shares' in
    Stückzahlen des Lots (nach dem Split). 'cost' und 'pnl_per_share' beziehen
    sich auf Andienungs-Stücke, damit der Vergleich mit dem Strike stimmt.
    `consumed` zählt in Lot-Stücken. Lots mit unbelegtem Split-Verhältnis
    werden übersprungen und, falls `review` übergeben ist, dort gemeldet.
    """
    if det.get('putCall') != 'P':
        return []

    remaining = abs(safe_float(shares, 0))
    if remaining <= 0:
        return []

    relevant_dates = _put_assignment_relevant_dates(det)
    # Rohes Options-Underlying fuer die Alias-Erkennung: `underlying` kommt
    # vom Aufrufer bereits kanonisiert an — nur der Vergleich mit dem ROHEN
    # det-Underlying zeigt, ob das Match ueber die Alias-Bruecke laeuft.
    det_raw_underlying = (det.get('underlyingSymbol') or '').strip() \
        or _symbol_root(det.get('symbol'))
    matches = []
    for lot in sorted(closed_lots, key=lambda x: x.get('dateTime') or x.get('reportDate') or ''):
        if remaining <= 0:
            break
        if lot.get('assetCategory') != 'STK':
            continue
        sym = _stock_symbol_for_matching(lot, alias_map)
        if not _symbols_equivalent(sym, underlying, alias_map):
            continue
        if sym != det_raw_underlying and not _alias_currency_ok(lot.get('currency'),
                                                                det.get('currency')):
            continue  # Alias-Match mit Waehrungskonflikt (Review F1)
        open_date = (lot.get('openDateTime') or '')[:10]
        if relevant_dates and open_date not in relevant_dates:
            continue
        signed_qty = safe_float(lot.get('quantity'), 0)
        lot_qty = abs(signed_qty)
        if lot_qty <= 0:
            continue
        split_factor = lot.get('_split_factor', 1.0)
        if split_factor is None or split_factor <= 0:
            if review is not None:
                review.append({
                    'symbol': sym,
                    'open_date': open_date,
                    'lot_quantity': lot_qty,
                    'splits': _split_event_summary(lot.get('_split_events')),
                })
            continue
        avail_lot = lot_qty if consumed is None else lot_qty - consumed.get(id(lot), 0.0)
        if avail_lot <= 0:
            continue
        qty = lot_qty / split_factor
        take = min(avail_lot / split_factor, remaining)
        close_date = (lot.get('reportDate') or lot.get('dateTime') or '')[:10]
        close_buysell = (lot.get('buySell') or '').upper()
        is_short_lot = signed_qty < 0
        if close_buysell not in ('BUY', 'SELL'):
            close_buysell = 'BUY' if is_short_lot else 'SELL'
        matches.append({
            'shares': take,
            'lot_shares': take * split_factor,
            'split_factor': split_factor,
            'split_events': lot.get('_split_events') or [],
            'symbol': sym,
            'cost': abs(safe_float(lot.get('cost'), 0)) * take / qty,
            'pnl_per_share': safe_float(lot.get('fifoPnlRealized'), 0) / qty,
            'open_date': open_date,
            'open_datetime': lot.get('openDateTime') or '',
            'close_date': close_date,
            'closing_transaction_id': (lot.get('closingTransactionID') or '').strip(),
            # Ein Put-Assignment kann einen durch einen Long-Put eröffneten
            # Aktien-Short decken und zugleich einen Long-Bestand eröffnen
            # (1x2-Ratio-Spread). Die Lot-Richtung entscheidet dann, ob die
            # realisierte Zielzeile ein BUY oder ein SELL ist.
            'is_short_lot': is_short_lot,
            'target_buysell': close_buysell,
        })
        if consumed is not None:
            consumed[id(lot)] = consumed.get(id(lot), 0.0) + take * split_factor
        remaining -= take
    return matches


def _call_assignment_short_lot_matches(closed_lots, det, underlying, shares, consumed=None,
                                       alias_map=None, review=None):
    """Return STK short closed-lot slices opened by this call assignment.

    Call-Andienung ohne Long-Bestand eröffnet einen Aktien-Short (SELL mit PnL=0,
    openClose=O); erst der spätere Rückkauf realisiert den PnL inkl. eingebetteter
    Prämie. Solche Lots haben openDateTime == Andienungstag und Short-Richtung
    (negative Quantity / schließender buySell=BUY). Die Korrektur muss dann auf
    die BUY-Row des Cover-Tags, nicht auf den Andienungstag (Audit-Finding F1,
    SPY/BITO/MPW-Fälle). `consumed` wie bei _put_assignment_closed_lot_matches:
    geteilter Lot-Konsum-State gegen Doppel-Claims durch Same-Day-Details
    (Codex-Review P2). Stückzahlen wie beim Put-Matcher: 'shares' in
    Andienungs-Stücken, 'lot_shares' in Lot-Stücken nach einem Split.
    """
    if det.get('putCall') != 'C':
        return []

    remaining = abs(safe_float(shares, 0))
    if remaining <= 0:
        return []

    relevant_dates = _put_assignment_relevant_dates(det)
    # Alias-Erkennung gegen das ROHE det-Underlying (s. Put-Matcher).
    det_raw_underlying = (det.get('underlyingSymbol') or '').strip() \
        or _symbol_root(det.get('symbol'))
    matches = []
    for lot in sorted(closed_lots, key=lambda x: x.get('dateTime') or x.get('reportDate') or ''):
        if remaining <= 0:
            break
        if lot.get('assetCategory') != 'STK':
            continue
        sym = _stock_symbol_for_matching(lot, alias_map)
        if not _symbols_equivalent(sym, underlying, alias_map):
            continue
        if sym != det_raw_underlying and not _alias_currency_ok(lot.get('currency'),
                                                                det.get('currency')):
            continue  # Alias-Match mit Waehrungskonflikt (Review F1)
        is_short_lot = (safe_float(lot.get('quantity'), 0) < 0
                        or (lot.get('buySell') or '').upper() == 'BUY')
        if not is_short_lot:
            continue
        open_date = (lot.get('openDateTime') or '')[:10]
        if relevant_dates and open_date not in relevant_dates:
            continue
        lot_qty = abs(safe_float(lot.get('quantity'), 0))
        if lot_qty <= 0:
            continue
        # Eigene Seite: Deckt eine Put-Andienung diesen Short, trägt dasselbe
        # Lot beide Prämien (_put_cover_premiums vergibt es an den Put).
        claim = (id(lot), 'C')
        split_factor = lot.get('_split_factor', 1.0)
        if split_factor is None or split_factor <= 0:
            if review is not None:
                review.append({
                    'symbol': sym,
                    'open_date': open_date,
                    'lot_quantity': lot_qty,
                    'splits': _split_event_summary(lot.get('_split_events')),
                })
            continue
        avail_lot = lot_qty if consumed is None else lot_qty - consumed.get(claim, 0.0)
        if avail_lot <= 0:
            continue
        take = min(avail_lot / split_factor, remaining)
        close_date = (lot.get('reportDate') or lot.get('dateTime') or '')[:10]
        matches.append({
            'shares': take,
            'lot_shares': take * split_factor,
            'split_factor': split_factor,
            'split_events': lot.get('_split_events') or [],
            'symbol': sym,
            'open_date': open_date,
            'close_date': close_date,
        })
        if consumed is not None:
            consumed[claim] = consumed.get(claim, 0.0) + take * split_factor
        remaining -= take
    return matches


def _prior_call_short_premiums(trades, closed_lots, tax_year):
    """Optionsprämien in Aktien-Shorts aus Call-Andienungen früherer Jahre.

    Wird ein Call ohne Aktienbestand angedient, entsteht ein Short, den IBKR
    mit Strike plus Nettoprämie führt. Deckt man ihn erst in einem späteren
    Jahr ein, steckt die Prämie im Ergebnis der Eindeckung, obwohl sie schon
    als Stillhalterprämie zählt und beim Veräußerungsgewinn außer Ansatz
    bleibt (BMF 14.05.2025 Rn. 26). Eindeckungen im Andienungsjahr laufen über
    _resolve_call_assignment_targets.

    Beleg ist allein IBKRs Buchung: Die transactionID des Lots nennt den
    Aktien-SELL der Andienung (BookTrade, Preis = Strike, Zeitstempel der
    Option). Kostenbasis des Lots minus Erlös dieser Buchung ist die
    Nettoprämie; an allen echten Lots aus Call-Andienungen stimmt sie mit den
    Optionsverkäufen überein. Deren XML ist deshalb nicht nötig. Exporte ohne
    Transaktionsnummern gehen über Wertpapier und Zeitstempel.

    Rückgabe ``(Prämien, Prüffälle)``: je Lot des Steuerjahres ``lot``,
    ``call`` (Andienungszeile), ``year`` und ``premium_raw``. Prüffall ist ein
    solches Lot, wenn seine Basis die Prämie nicht erkennen lässt, etwa nach
    einem Split ohne belegtes Verhältnis, oder ohne Transaktionsnummer mehrere
    Andienungen infrage kommen. Reine Funktion.
    """
    calls, openings = defaultdict(list), defaultdict(list)
    for row in trades:
        if row.get('transactionType') != 'BookTrade':
            continue
        if (row.get('assetCategory') == 'OPT' and row.get('putCall') == 'C'
                and row.get('buySell') == 'BUY'
                and abs(safe_float(row.get('fifoPnlRealized'))) < 0.01):
            calls[row.get('dateTime'), safe_float(row.get('strike'))].append(row)
        elif row.get('assetCategory') == 'STK' and row.get('buySell') == 'SELL':
            openings[row.get('transactionID') or None].append(row)
            openings[row.get('conid'), row.get('dateTime')].append(row)
    premiums, review = [], []
    for lot in closed_lots:
        candidates = openings.get(lot.get('transactionID') or (
            lot.get('conid'), lot.get('openDateTime')), [])
        closed = parse_date(lot.get('reportDate') or lot.get('dateTime'))
        if (not candidates or lot.get('assetCategory') != 'STK'
                or safe_float(lot.get('cost')) >= 0
                or not closed or closed.year != tax_year):
            continue
        opening = candidates[0]
        price = safe_float(opening.get('tradePrice'))
        call = next((c for c in calls[opening.get('dateTime'), price]
                     if (c.get('underlyingConid') or opening.get('conid'))
                     == opening.get('conid')), None)
        assigned = call and parse_date(call.get('reportDate') or call.get('dateTime'))
        if not assigned or assigned.year >= tax_year:
            continue
        quantity = abs(safe_float(lot.get('quantity')))
        factor = lot.get('_split_factor', 1.0)
        premium = 0.0
        if factor and len(candidates) == 1:
            received = price + safe_float(opening.get('ibCommission')) / abs(
                safe_float(opening.get('quantity')))
            premium = -safe_float(lot.get('cost')) - received * quantity / factor
        if premium > 0.005:
            premiums.append({'lot': lot, 'call': call, 'year': assigned.year,
                             'premium_raw': premium})
        elif 'Ex' not in (opening.get('notes') or '').split(';'):
            review.append(_uncorrected_call_short(lot, call))
    return premiums, review


def _put_cover_premiums(details, trades, closed_lots):
    """Put-Prämien in der Eindeckung von Aktien-Shorts durch Andienung.

    Deckt eine Put-Andienung einen offenen Short, bucht IBKR den Rückkauf zu
    Strike minus Nettoprämie. Die Prämie zählt als Stillhalterprämie und steckt
    zusätzlich im Ergebnis der Eindeckung; angeschafft wird zum Strike (BMF
    14.05.2025 Rn. 33), und diese Kosten gehören zum Leerverkauf (Rn. 196).

    Beleg ist IBKRs Buchung: closingTransactionID des Lots → Aktien-BUY der
    Andienung (BookTrade, Preis = Strike, Zeitstempel der Option). Dessen Preis
    samt Gebühr minus der im Lot verrechnete Rückkaufpreis ist die Prämie.
    Ohne Transaktionsnummern bleibt nur _put_assignment_closed_lot_matches,
    das Shorts vom Andienungstag über Kostenbasis und Ausübungen zuordnet.

    ``details``: Stillhalter-Details. Ohne belegten Optionsverkauf gibt es
    keins; dann zählt die Prämie nirgends sonst und bleibt, wo sie ist. Aus
    demselben Grund ist die Stückzahl auf das Detail begrenzt.

    Rückgabe ``(Eindeckungen je id(Detail), Prüffälle)``. Reine Funktion.
    """
    fills = {row['transactionID']: row for row in trades
             if row.get('transactionID') and row.get('assetCategory') == 'STK'
             and row.get('transactionType') == 'BookTrade'
             and row.get('buySell') == 'BUY'}
    by_fill = defaultdict(list)
    for lot in closed_lots:
        if (lot.get('assetCategory') == 'STK' and safe_float(lot.get('cost')) < 0
                and lot.get('closingTransactionID') in fills):
            by_fill[lot['closingTransactionID']].append(lot)
    covers, review, used = defaultdict(list), [], defaultdict(float)
    for det in details:
        if det.get('putCall') != 'P' or det.get('assetCategory') != 'OPT':
            continue
        proven = safe_float(det.get('quantity')) * safe_float(det.get('multiplier'), 100)
        for fill_id, lots in by_fill.items():
            fill = fills[fill_id]
            if (fill.get('dateTime') != det.get('assignment_datetime')
                    or safe_float(fill.get('tradePrice')) != safe_float(det.get('strike'))
                    or (det.get('underlyingConid') or fill.get('conid'))
                    != fill.get('conid')):
                continue
            price = safe_float(fill.get('tradePrice')) - safe_float(
                fill.get('ibCommission')) / abs(safe_float(fill.get('quantity')))
            for lot in lots:
                quantity = abs(safe_float(lot.get('quantity')))
                shares = min(proven, quantity - used[id(lot)])
                if shares <= 0:
                    continue
                paid = -safe_float(lot.get('cost')) - safe_float(lot.get('fifoPnlRealized'))
                premium = price * quantity - paid
                used[id(lot)] += shares
                proven -= shares
                item = {'fill': fill, 'lot': lot, 'shares': shares,
                        'premium_per_share_raw': premium / quantity}
                if premium > 0.005:
                    covers[id(det)].append(item)
                else:
                    review.append(_uncorrected_put_cover(det, item))
    return covers, review


def _uncorrected_put_cover(det, item):
    """Prüffall: Put-Prämie steckt vermutlich noch in der Eindeckung."""
    return {
        'underlying': item['fill'].get('symbol') or det.get('underlyingSymbol') or '',
        'assignment_date': (det.get('assignment_date') or '')[:10],
        'leftover_shares': item['shares'],
        # Nur bekannt, wenn der Rückkaufpreis die Prämie erkennen lässt.
        'leftover_raw': (item['premium_per_share_raw'] * item['shares']
                         if item['premium_per_share_raw'] > 0 else None),
        'reason': 'put_cover_uncorrected',
    }


def _uncorrected_call_short(lot, call):
    """Prüffall: Prämie steckt vermutlich noch im Ergebnis der Eindeckung."""
    return {
        'underlying': lot.get('symbol') or call.get('underlyingSymbol') or '',
        'assignment_date': (call.get('dateTime') or '')[:10],
        'leftover_shares': abs(safe_float(lot.get('quantity'))),
        'leftover_raw': None,       # nicht ablesbar
        'reason': 'prior_call_short_uncorrected',
    }


def _call_short_cover_candidates_from_trades(trades, underlying, after_dates, shares, consumed=None,
                                             alias_map=None, option_currency=None,
                                             raw_underlying=None, split_index=None,
                                             review=None, closed_lots=()):
    """Fallback ohne CLOSED_LOT-Daten: Short-Cover-Kandidaten direkt aus trades.

    Wenn closed_lots.csv fehlt oder das Short-Lot nicht enthält, ist der
    Lot-Match leer — die Cover-BUYs (PnL≠0) nach dem Andienungstag sind aber in
    trades.csv selbst sichtbar. Chronologisch früheste zuerst (trades.csv ist
    NICHT chronologisch sortiert). Ohne diesen Fallback bliebe die Prämie im
    Cover-PnL eingebettet und würde doppelt versteuert (Codex-Review Finding 2).
    `consumed` wie bei den Lot-Matchern (Doppel-Claim-Schutz, key id(trade)).
    Liegt zwischen Andienung und Cover ein Split (Issue #98), steht der Cover
    in Stückzahlen nach dem Split: 'shares' bleibt in Andienungs-Stücken,
    'lot_shares' in Stücken der Cover-Zeile. Covers mit unbelegtem
    Split-Verhältnis werden übersprungen und, falls `review` übergeben ist,
    dort gemeldet (der Aufrufer macht daraus einen Prüffall).
    `closed_lots`: Stücke, deren Lot über closingTransactionID zu einer
    Eindeckung gehört, scheiden aus. Das Lot nennt ihre Eröffnung, und die
    gehört nicht zu dieser Andienung, sonst hätte der Lot-Match sie gefunden.
    """
    documented = defaultdict(float)
    for lot in closed_lots:
        if lot.get('assetCategory') == 'STK' and lot.get('closingTransactionID'):
            documented[lot['closingTransactionID']] += abs(
                safe_float(lot.get('quantity')))
    remaining = abs(safe_float(shares, 0))
    after = min([d for d in after_dates if d]) if after_dates else ''
    if remaining <= 0 or not after:
        return []

    candidates = []
    for t in trades:
        if t.get('assetCategory') != 'STK':
            continue
        sym = _stock_symbol_for_matching(t, alias_map)
        if not _symbols_equivalent(sym, underlying, alias_map):
            continue
        # Alias-Erkennung gegen das ROHE Options-Underlying — `underlying`
        # kommt vom Aufrufer bereits kanonisiert an (Review F1).
        if (sym != (raw_underlying if raw_underlying is not None else underlying)
                and not _alias_currency_ok(t.get('currency'), option_currency)):
            continue  # Alias-Match mit Waehrungskonflikt (Review F1)
        if (t.get('buySell') or '').upper() != 'BUY':
            continue
        if abs(safe_float(t.get('fifoPnlRealized'))) < 0.01:
            continue  # Opening-Kauf ohne realisierten PnL — kein Cover
        t_date = (t.get('reportDate') or t.get('dateTime') or '')[:10]
        if not t_date or t_date <= after:
            continue
        candidates.append((t_date, t))

    matches = []
    for t_date, t in sorted(candidates, key=lambda x: x[0]):
        if remaining <= 0:
            break
        qty = abs(safe_float(t.get('quantity'), 0))
        if qty <= 0:
            continue
        split_factor, split_events = _split_factor_between(
            t.get('conid'), after, t.get('dateTime') or t.get('reportDate'),
            split_index)
        if split_factor is None or split_factor <= 0:
            if review is not None:
                review.append({
                    'symbol': _stock_symbol_for_matching(t, alias_map),
                    'open_date': after,
                    'lot_quantity': qty,
                    'splits': _split_event_summary(split_events),
                })
            continue
        ckey = (id(t), 'C')
        avail = qty - max(documented.get(t.get('transactionID'), 0.0),
                          (consumed or {}).get(ckey, 0.0))
        if avail <= 0:
            continue
        take = min(avail / split_factor, remaining)
        matches.append({'shares': take, 'lot_shares': take * split_factor,
                        'split_factor': split_factor,
                        'split_events': split_events,
                        'symbol': _stock_symbol_for_matching(t, alias_map),
                        'close_date': t_date, 'oid': id(t)})
        if consumed is not None:
            consumed[ckey] = consumed.get(ckey, 0.0) + take * split_factor
        remaining -= take
    return matches


def _consume_assignment_day_stock_sells(trades, underlying, day_dates, max_shares, consumed, realized,
                                        alias_map=None, option_currency=None,
                                        raw_underlying=None):
    """Konsumiere STK-SELL-Rows am Andienungstag quantity-genau (FIFO).

    realized=True: Rows mit |fifoPnlRealized| ≥ 0.01 — der Long-Close-Anteil
    der Andienung, dessen PnL (inkl. eingebetteter Prämie) sofort realisiert ist.
    realized=False: Rows mit PnL≈0 — die Short-Eröffnung; Evidenz dafür, dass
    dieser Anteil der Andienung als offener Short weiterlebt.
    `consumed` (key id(trade)) verhindert Doppel-Zählung über mehrere Details.

    BookTrade-Rows zuerst: Der Aktien-Trade einer Andienung ist ein BookTrade
    (nicht-börslicher Buchungsvorgang) — unabhängige Verkäufe am selben Tag
    sind ExchTrades und dürfen die Korrektur nicht an sich ziehen.
    Returns (taken_shares, row_oids).
    """
    remaining = abs(safe_float(max_shares, 0))
    if remaining <= 0 or not day_dates:
        return 0.0, set()

    candidates = []
    for idx, t in enumerate(trades):
        if t.get('assetCategory') != 'STK':
            continue
        sym = _stock_symbol_for_matching(t, alias_map)
        if not _symbols_equivalent(sym, underlying, alias_map):
            continue
        if (sym != (raw_underlying if raw_underlying is not None else underlying)
                and not _alias_currency_ok(t.get('currency'), option_currency)):
            continue  # Alias-Match mit Waehrungskonflikt (Review F1)
        if (t.get('buySell') or '').upper() != 'SELL':
            continue
        has_pnl = abs(safe_float(t.get('fifoPnlRealized'))) >= 0.01
        if realized != has_pnl:
            continue
        t_date = (t.get('reportDate') or '')[:10]
        t_date2 = (t.get('dateTime') or '')[:10]
        if t_date not in day_dates and t_date2 not in day_dates:
            continue
        is_booktrade = t.get('transactionType') == 'BookTrade'
        candidates.append((0 if is_booktrade else 1, t_date or t_date2, idx, t))

    taken = 0.0
    oids = set()
    for _bt, _d, _idx, t in sorted(candidates, key=lambda x: (x[0], x[1], x[2])):
        if remaining <= 0:
            break
        qty = abs(safe_float(t.get('quantity'), 0))
        if qty <= 0:
            continue
        ckey = (id(t), 'C')
        avail = qty - consumed.get(ckey, 0.0)
        if avail <= 0:
            continue
        take = min(avail, remaining)
        consumed[ckey] = consumed.get(ckey, 0.0) + take
        oids.add(id(t))
        taken += take
        remaining -= take
    return taken, oids


def _claim_stock_rows_for_date(trades, underlying, close_date, shares, consumed,
                               buysell, prefer_cost=None, claim_side='C', alias_map=None,
                               option_currency=None, raw_underlying=None,
                               prefer_transaction_id=None,
                               allow_zero_pnl_filter=None):
    """Beansprucht STK-Rows (PnL≠0 oder belegte Break-even-Schluesse) der
    Richtung `buysell` am close_date und liefert deren Row-Identitäten
    (id(trade)) zurück.

    Zwei Zwecke: (1) Lots und trades-Rows beschreiben dieselbe Realität — ohne
    Claiming würde der trades-Fallback eines anderen Details bereits per Lot
    zugeordnete Shares erneut vergeben. (2) Die zurückgegebenen OIDs erlauben
    dem Apply, exakt diese Rows zu treffen statt der ersten Same-Day-Row in
    Dateireihenfolge (fremde Trades am selben Tag dürfen die Korrektur nicht
    konsumieren — Codex-Review 4. Runde).

    `prefer_transaction_id`: bevorzugt die über CLOSED_LOT.closingTransactionID
    belegte Ausführung vor jeder Kosten-/FIFO-Heuristik.
    `prefer_cost` (Put-Pfad): bevorzugt die Row, deren Kostenbasis der
    Lot-Basis entspricht — die Andienungs-Lots tragen die charakteristische
    (Strike − Prämie)-Basis; fremde Same-Day-Verkäufe nicht. Tie-Break: FIFO.
    """
    remaining = abs(safe_float(shares, 0))
    if remaining <= 0 or not close_date:
        return set()

    prefer_tx = (prefer_transaction_id or '').strip()
    candidates = []
    for idx, t in enumerate(trades):
        if t.get('assetCategory') != 'STK':
            continue
        sym = _stock_symbol_for_matching(t, alias_map)
        if not _symbols_equivalent(sym, underlying, alias_map):
            continue
        if (sym != (raw_underlying if raw_underlying is not None else underlying)
                and not _alias_currency_ok(t.get('currency'), option_currency)):
            continue  # Alias-Match mit Waehrungskonflikt (Review F1)
        if (t.get('buySell') or '').upper() != buysell:
            continue
        t_tx = (t.get('transactionID') or '').strip()
        is_exact_tx = bool(prefer_tx and t_tx == prefer_tx)
        if abs(safe_float(t.get('fifoPnlRealized'))) < 0.01:
            if not (is_exact_tx
                    or (allow_zero_pnl_filter and allow_zero_pnl_filter(t))):
                continue
        t_date = (t.get('reportDate') or t.get('dateTime') or '')[:10]
        if t_date != close_date:
            continue
        if prefer_cost is not None:
            cost_mismatch = abs(abs(safe_float(t.get('cost'), 0)) - abs(prefer_cost))
        else:
            cost_mismatch = 0.0
        tx_rank = 0 if is_exact_tx else 1
        candidates.append((tx_rank, cost_mismatch, idx, t))

    claimed_oids = set()
    for _tx_rank, _mismatch, _idx, t in sorted(
            candidates, key=lambda x: (x[0], x[1], x[2])):
        if remaining <= 0:
            break
        qty = abs(safe_float(t.get('quantity'), 0))
        # Seiten-getrennte Claims (analog remaining_by_side im Apply): dieselbe
        # Row darf Put- UND Call-Praemie tragen (Wheel: Put-Andienung kauft,
        # Call-Andienung verkauft dieselben Shares) — ein seitenloser Claim
        # liesse die Call-Stufe-2 auf fremde Covers ausweichen (IWM/BITO).
        ckey = (id(t), claim_side)
        avail = qty - consumed.get(ckey, 0.0)
        if avail <= 0:
            continue
        take = min(avail, remaining)
        consumed[ckey] = consumed.get(ckey, 0.0) + take
        claimed_oids.add(id(t))
        remaining -= take
    return claimed_oids


def _resolve_call_assignment_targets(trades, closed_lots, det, underlying, total_shares, consumed,
                                     alias_map=None, split_index=None, review=None):
    """Löst eine Call-Andienung ANTEILIG in Korrektur-Ziele auf (kein binäres Gate).

    IBKR realisiert den Aktien-PnL einer Call-Andienung (inkl. eingebetteter
    Prämie) je nach Bestand an unterschiedlichen Stellen — auch gemischt
    innerhalb EINER Andienung. Quellen-Kaskade, jede Stufe konsumiert nur den
    noch offenen Rest (Audit F1 + Codex-Findings 1–3):

      1. Short-Cover-Lots (openDateTime == Andienungstag) → BUY @ lot.close_date.
         Beansprucht zusätzlich die korrespondierenden Cover-Rows in `consumed`.
      2. Long-Close-Anteil: SELL-Rows am Andienungstag mit PnL≠0 → SELL @ Tag.
      3. Restliche Cover-BUYs (PnL≠0, nach Andienungstag) direkt aus trades —
         deckt fehlende UND unvollständige closed_lots ab.
      4. Short-Open-Evidenz (SELL @ Tag, PnL≈0) ohne Cover im Steuerjahr →
         Position offen, PnL unrealisiert → bewusst KEINE Korrektur, kein Fehler.

    Returns (targets, open_short_shares, unresolved_shares):
      targets: [{'shares', 'close_dates', 'target_buysell', 'split_factor'}]
        'shares' in Andienungs-Stücken; 'split_factor' rechnet sie in Stücke
        der Zielzeile um, falls bis zum Cover ein Split lag (Issue #98).
      open_short_shares: Anteil mit offenem Short (→ stillhalter_open_short)
      unresolved_shares: Rest ohne jede Evidenz (→ Anomalie, dropped+Warnung)
    """
    call_dates = sorted({
        (det.get('assignment_date') or '')[:10],
        (det.get('assignment_trade_date') or '')[:10],
    } - {''})
    rest = abs(safe_float(total_shares, 0))
    targets = []
    if rest <= 0 or not call_dates:
        return targets, 0.0, rest

    # Stufe 1: Short-Cover-Lots (autoritativste Quelle). Die OIDs der
    # korrespondierenden Cover-Rows wandern mit ins Target, damit das Apply
    # exakt diese Rows trifft (und Stufe 3 anderer Details sie nicht doppelt
    # vergibt).
    option_currency = det.get('currency')
    det_raw_underlying = (det.get('underlyingSymbol') or '').strip() \
        or _symbol_root(det.get('symbol'))
    for match in _call_assignment_short_lot_matches(closed_lots, det, underlying,
                                                    rest, consumed=consumed,
                                                    alias_map=alias_map,
                                                    review=review):
        row_oids = _claim_stock_rows_for_date(trades, underlying,
                                              match['close_date'],
                                              match['lot_shares'], consumed,
                                              buysell='BUY', alias_map=alias_map,
                                              option_currency=option_currency,
                                              raw_underlying=det_raw_underlying)
        targets.append({'shares': match['shares'],
                        'close_dates': [match['close_date']],
                        'target_buysell': 'BUY',
                        'row_oids': row_oids or None,
                        'split_factor': match['split_factor'],
                        'split_events': match['split_events'],
                        'symbol': match['symbol']})
        rest -= match['shares']

    # Stufe 2: Long-Close-Anteil am Andienungstag (BookTrade-Rows bevorzugt —
    # fremde ExchTrades am selben Tag dürfen die Korrektur nicht erhalten).
    if rest > 0:
        long_qty, long_oids = _consume_assignment_day_stock_sells(
            trades, underlying, call_dates, rest, consumed, realized=True,
            alias_map=alias_map, option_currency=option_currency,
            raw_underlying=det_raw_underlying)
        if long_qty > 0:
            targets.append({'shares': long_qty,
                            'close_dates': call_dates,
                            'target_buysell': 'SELL',
                            'row_oids': long_oids or None})
            rest -= long_qty

    # Stufe 3: restliche Covers aus trades (closed_lots fehlt oder ist lückenhaft).
    stage3_review = []
    if rest > 0:
        for match in _call_short_cover_candidates_from_trades(
                trades, underlying, call_dates, rest, consumed=consumed,
                alias_map=alias_map, option_currency=option_currency,
                raw_underlying=det_raw_underlying, split_index=split_index,
                review=stage3_review, closed_lots=closed_lots):
            targets.append({'shares': match['shares'],
                            'close_dates': [match['close_date']],
                            'target_buysell': 'BUY',
                            'row_oids': {match['oid']},
                            'split_factor': match['split_factor'],
                            'split_events': match['split_events'],
                            'symbol': match['symbol']})
            rest -= match['shares']

    # Ein Cover mit unbelegtem Split-Verhältnis schließt den Short zwar,
    # lässt sich aber nicht umrechnen: der Rest ist Prüffall (über `review`),
    # weder offener Short (Stufe 4) noch SELL-Fallback.
    if stage3_review:
        if review is not None:
            review.extend(stage3_review)
        return targets, 0.0, 0.0

    # Stufe 4: offener Short (Short-Open-Evidenz, kein Cover im Steuerjahr).
    open_short = 0.0
    if rest > 0:
        open_short, _open_oids = _consume_assignment_day_stock_sells(
            trades, underlying, call_dates, rest, consumed, realized=False,
            alias_map=alias_map, option_currency=option_currency,
            raw_underlying=det_raw_underlying)
        rest -= open_short

    return targets, open_short, rest


def _correction_matches_row(corr, row):
    """Gate: Darf diese pending-Korrektur auf diese debug_row angewendet werden?

    Drei Stufen, stärkste zuerst:
    1. `row_oids`: Der Resolver hat die Ziel-Row bereits identifiziert — nur
       exakt diese Row darf die Korrektur erhalten (fremde Same-Day-Trades
       bleiben unberührt).
    2. `close_dates` (+ optional `target_buysell`): Fallback ohne Row-Identität
       (z.B. unresolved-Anomalie) — Datum + Richtung.
    3. `close_date` (Put-Pfad ohne OIDs): einzelnes Datum gegen das erste
       nicht-leere Row-Datum. ACHTUNG: bewusst first-nonempty (reportDate vor
       dateTime), NICHT Set-Schnitt wie Stufe 2 — delayed bookings (1a13795)
       würden sonst zusätzlich über dateTime matchen. `target_buysell` gilt
       wie in Stufe 2: eine BUY-getargete Korrektur (gedeckter Short) darf
       nicht auf eine Same-Date-SELL-Row ausweichen.
    """
    corr_oids = corr.get('row_oids')
    if corr_oids is not None:
        return row.get('_trade_oid') in corr_oids
    target_bs = corr.get('target_buysell', '')
    if target_bs and (row.get('buySell') or '').upper() != target_bs:
        return False
    if corr.get('close_dates') is not None:
        row_dates = {(row.get('reportDate') or '')[:10],
                     (row.get('dateTime') or '')[:10]} - {''}
        return bool(row_dates & set(corr.get('close_dates')))
    corr_close_date = corr.get('close_date') or ''
    row_close_date = (row.get('reportDate') or row.get('dateTime') or '')[:10]
    return not corr_close_date or corr_close_date == row_close_date


def _put_assignment_basis_correction_per_share(
        det, actual_cost_per_share, default_per_share,
        restore_full_basis=False):
    """Return the per-share correction for a put-assigned stock lot.

    IBKR may reduce the stock basis by the embedded short-put premium.  For an
    InvStG fund, the foreign basis can be reduced further (for example after a
    Return-of-Capital classification) even though the distribution remains an
    Ausschüttung in the German KAP-INV calculation.  The source export does not
    identify that reduction reliably.  For an unambiguous fund assignment the
    gross acquisition basis is nevertheless known from the put strike, so the
    complete gap to the strike is restored.  Other instruments retain the
    established premium-only correction; Issue #58 (ordinary-stock/REIT ROC)
    is deliberately untouched.
    """
    if det.get('putCall') != 'P':
        return default_per_share

    strike = safe_float(det.get('strike'), 0)
    actual_cost_per_share = abs(safe_float(actual_cost_per_share, 0))
    default_per_share = abs(safe_float(default_per_share, 0))
    if strike <= 0 or actual_cost_per_share <= 0:
        return default_per_share

    reduction_per_share = strike - actual_cost_per_share
    tolerance_per_share = max(0.01, default_per_share * 0.05)
    if reduction_per_share <= tolerance_per_share:
        return 0.0
    if restore_full_basis:
        return reduction_per_share
    return default_per_share


def _put_assignment_match_basis_corrections(
        det, matches, default_per_share, restore_full_basis=False):
    """Choose exact strike restores only for a material aggregate extra gap.

    Several CLOSED_LOTs can belong to one assignment.  Their individual IBKR
    basis gaps may sit above or below the assignment's average premium merely
    because IBKR distributed that premium differently across partial lots.
    Treating every positive per-lot difference as a foreign basis reduction
    creates false positives (and needlessly rewrites otherwise unchanged
    rows).  We therefore switch from the established premium-only correction
    to exact strike bases only if the *aggregate* exact correction exceeds the
    established correction by at least one cent.  That excess is then allocated
    across the positive lot gaps for audit/display purposes; the actual
    correction remains exact per lot.
    """
    evaluated = []
    for match in matches:
        shares = abs(safe_float(match.get('shares'), 0))
        if shares <= 0:
            continue
        actual_cost_per_share = safe_float(match.get('cost'), 0) / shares
        standard = _put_assignment_basis_correction_per_share(
            det, actual_cost_per_share, default_per_share,
            restore_full_basis=False,
        )
        exact = standard
        if restore_full_basis and not match.get('is_short_lot'):
            exact = _put_assignment_basis_correction_per_share(
                det, actual_cost_per_share, default_per_share,
                restore_full_basis=True,
            )
        evaluated.append({
            'match': match,
            'shares': shares,
            'standard': standard,
            'exact': exact,
        })

    standard_total = sum(
        item['standard'] * item['shares'] for item in evaluated
    )
    exact_total = sum(item['exact'] * item['shares'] for item in evaluated)
    additional_total = max(0.0, exact_total - standard_total)
    use_exact = restore_full_basis and additional_total >= 0.01
    positive_gap_total = sum(
        max(0.0, item['exact'] - item['standard']) * item['shares']
        for item in evaluated
    )

    result = {}
    for item in evaluated:
        correction = item['exact'] if use_exact else item['standard']
        extra_raw = 0.0
        if use_exact and positive_gap_total > 0:
            positive_gap = max(
                0.0, item['exact'] - item['standard']
            ) * item['shares']
            extra_raw = additional_total * positive_gap / positive_gap_total
        result[id(item['match'])] = {
            'correction_per_share_raw': correction,
            'invstg_basis_extra_per_share_raw': (
                extra_raw / item['shares'] if item['shares'] else 0.0
            ),
        }
    return result


def _apply_stillhalter_row_correction(row, total_correction_raw, base_currency,
                                      usd_to_eur_rates, cost_change=None):
    """Wendet eine Stillhalter-Prämien-Korrektur auf eine Stock-Trade-Row an.

    Gemeinsamer Kern des Same-Year- und des Cross-Year-Apply-Loops: stellt die
    von IBKR um die Prämie reduzierte Kostenbasis wieder her (beide Vorzeichen),
    zieht die Prämie aus fifoPnlRealized, rechnet pnl_eur zum Row-FX neu
    (EUR-Base direkt, USD-Base mit Tageskurs des Trade-Datums) und markiert die
    Row als stillhalter_adjusted. Mutiert ausschließlich die übergebene Row.
    ``cost_change``: Änderung der Kostenbasis, wenn die Prämie sie nicht
    gemindert hat. Beim Short aus einer Call-Andienung hat sie sie erhöht,
    beim Short, den eine Put-Andienung deckt, steckt sie im Rückkaufpreis.

    Returns correction_eur = pnl_eur vor der Korrektur minus pnl_eur danach.
    """
    original_pnl_eur = row['pnl_eur']
    # IBKR reduced absolute cost by premium → restore it
    if cost_change is None:
        cost_change = math.copysign(total_correction_raw, row['cost'])
    row['cost'] += cost_change
    row['fifoPnlRealized'] -= total_correction_raw
    row['stillhalter_adjustment_raw'] = (
        safe_float(row.get('stillhalter_adjustment_raw'), 0.0)
        + total_correction_raw
    )
    fx = row.get('fxRateToBase', 1.0)
    if base_currency == 'EUR':
        recalculated_pnl_eur = row['fifoPnlRealized'] * fx
    else:
        d = parse_date(row.get('dateTime', ''))
        r_eur = get_rate_for_date(d, usd_to_eur_rates)
        recalculated_pnl_eur = row['fifoPnlRealized'] * fx * r_eur
    # TTAX bleibt ein separates EUR-Feld, weil StmtFunds bei EUR-Basiskonten
    # bereits BaseCurrency liefert. Eine nachfolgende Stillhalter-Neuberechnung
    # darf die zuvor angewandte Transaktionssteuer nicht wieder ueberschreiben.
    row['pnl_eur'] = round(
        recalculated_pnl_eur
        + safe_float(row.get('transaction_tax_eur'), 0.0),
        5,
    )
    row['stillhalter_adjusted'] = True
    return original_pnl_eur - row['pnl_eur']


def _split_stillhalter_correction(correction_eur, original_pnl_eur, row_cls,
                                  is_etf_isin):
    """Brutto-Split und Pool-Zuordnung einer Stillhalter-Korrektur.

    Gemeinsame Klassifikations-Logik des Same-Year- und Cross-Year-Apply-Loops
    (Issue #23-Pattern): der EUR-Korrekturbetrag wird zuerst gegen den
    urspruenglichen Gewinn gebucht, der Rest gegen den Verlust-Bucket.

    Returns (bucket, from_gain, from_loss) mit bucket in
    ('anlage_so', 'etf', 'no_invstg', 'partnership', 'stk'). Der Aufrufer wendet die Betraege
    auf seine jeweiligen Akkumulatoren an.
    """
    if original_pnl_eur > 0:
        from_gain = min(correction_eur, original_pnl_eur)
        from_loss = correction_eur - from_gain
    else:
        from_gain = 0.0
        from_loss = correction_eur
    if is_etf_isin and row_cls == 'anlage_so':
        bucket = 'anlage_so'
    elif is_etf_isin and row_cls == 'personengesellschaft':
        bucket = 'partnership'
    elif is_etf_isin and row_cls not in ('no_invstg', 'personengesellschaft', 'anlage_so'):
        bucket = 'etf'
    elif row_cls == 'no_invstg':
        bucket = 'no_invstg'
    else:
        bucket = 'stk'
    return bucket, from_gain, from_loss


def _option_key(t):
    """Series-Key einer Options-Row: (assetCategory, underlying, strike, expiry, putCall)."""
    return (t.get('assetCategory'), t.get('underlyingSymbol', ''),
            t.get('strike'), t.get('expiry'), t.get('putCall'))


def _occ_family_key(key):
    """Familien-Key fuer OCC-adjusted Serien (MMM1-Fix, TC33-35).

    OCC-adjusted Serien nach Kapitalmassnahmen (Spinoff/Merger) haengen eine
    Ziffer an das Underlying an (MMM -> MMM1), strike/expiry/putCall bleiben
    identisch. IBKRs eigenes FIFO verknuepft Close und Open ueber die
    Umbenennung hinweg (fifoPnlRealized enthaelt die Praemie) — ohne
    Familien-Matching gilt der Original-SELL faelschlich als offen und die
    Praemie wird doppelt erfasst (Zufluss + Rueckkauf-PnL). Nur fuer OPT:
    FOP-Underlyings (z.B. ESZ4) tragen legitime Ziffern-Suffixe.
    """
    if key[0] != 'OPT':
        return key
    und = key[1] or ''
    root = und.rstrip('0123456789')
    return (key[0], root or und, key[2], key[3], key[4])


def _option_match_identity(t):
    """Stabile Matching-Identitaet fuer Stillhalter-Events.

    Bei Aktienoptionen ist IBKRs conid die belastbarste Serienidentitaet:
    sie bleibt auch dann gleich, wenn ein Split Strike und Kontraktzahl
    veraendert. Ohne conid bleibt das bisherige OCC-Familien-Matching aktiv.
    accountId verhindert account-uebergreifende FIFO-Verknuepfungen.
    """
    category = t.get('assetCategory')
    conid = str(t.get('conid') or '').strip()
    if category == 'OPT' and conid:
        return ('CONID', str(t.get('accountId') or '').strip(), category, conid)
    return ('FAMILY',) + _occ_family_key(_option_key(t))


def _option_contract_terms_equal(open_trade, close_trade):
    """True bei reinem Tickerwechsel ohne geaenderte Kontrakt-Terme."""
    open_key = _option_key(open_trade)
    close_key = _option_key(close_trade)
    if open_key[0] != close_key[0] or open_key[2:] != close_key[2:]:
        return False
    open_mult = safe_float(open_trade.get('multiplier'), 0.0)
    close_mult = safe_float(close_trade.get('multiplier'), 0.0)
    return (
        open_mult <= 0
        or close_mult <= 0
        or abs(open_mult - close_mult) <= 0.0000001
    )


def _option_split_terms_compatible(open_trade, close_trade):
    """Konservative Plausibilitaet fuer conid-Matches mit geaenderten Terms."""
    if _option_match_identity(open_trade) != _option_match_identity(close_trade):
        return False
    open_key = _option_key(open_trade)
    close_key = _option_key(close_trade)
    if open_key == close_key:
        return True
    # Reiner Underlying-Tickerwechsel: Series-Terme sind unveraendert, die
    # identische Options-conid reicht als stabile Identitaet. Ein cost-Feld ist
    # dafuer nicht erforderlich (BookTrades enthalten es nicht immer).
    if open_key[0] == close_key[0] == 'OPT' \
            and _option_contract_terms_equal(open_trade, close_trade):
        return True
    if not (open_trade.get('cost') and close_trade.get('cost')):
        return False
    return (
        open_trade.get('assetCategory') == 'OPT'
        and open_trade.get('expiry') == close_trade.get('expiry')
        and open_trade.get('putCall') == close_trade.get('putCall')
        and abs(safe_float(open_trade.get('cost'))) > 0.0000001
        and abs(safe_float(close_trade.get('cost'))) > 0.0000001
    )


def _option_sort_key(t):
    """Chronologischer Sortier-Key: dateTime > tradeDate > reportDate."""
    return t.get('dateTime') or t.get('tradeDate') or t.get('reportDate') or ''


def _open_close_parts(t):
    """IBKRs openCloseIndicator als Menge: {'O'}, {'C'}, {'C', 'O'} oder leer."""
    return {p.strip().upper()
            for p in (t.get('openCloseIndicator') or '').split(';')} - {''}


def _annotate_close_open_lot_quantities(trades, closed_lots):
    """Hängt an C;O-Options-Ausführungen die Stückzahl ihrer CLOSED_LOTs.

    Die Extraktion verknüpft jedes Lot mit seiner schließenden Ausführung
    (closingTransactionID); die Lot-Summe ist IBKRs eigene Angabe, wie viele
    Kontrakte die Ausführung geschlossen hat. Internes Feld
    `_lot_closed_quantity`, gelesen von _close_open_closing_quantity.
    """
    closed_by_execution = defaultdict(float)
    for lot in closed_lots:
        execution = lot.get('closingTransactionID')
        if execution:
            closed_by_execution[execution] += abs(safe_float(lot.get('quantity')))
    for t in trades:
        execution = t.get('transactionID')
        if (t.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
                and _open_close_parts(t) == {'C', 'O'}
                and execution in closed_by_execution):
            t['_lot_closed_quantity'] = closed_by_execution[execution]


def _close_open_closing_quantity(t):
    """Schließender Anteil einer C;O-Ausführung in Kontrakten, sonst None.

    Bei C;O schließt eine Ausführung die bestehende Position und eröffnet
    den Rest in Gegenrichtung. Primärquelle sind die CLOSED_LOTs der
    Ausführung (_annotate_close_open_lot_quantities). Ohne Lots (z.B.
    Vorjahres-Trades aus --history): IBKR weist `cost` und
    `fifoPnlRealized` nur für den schließenden Teil aus; dessen Nettobetrag
    (Erlös bzw. Rückkaufkosten) geteilt durch den Nettobetrag je Kontrakt
    ergibt die geschlossene Menge. Die Provision verteilt IBKR dabei nicht
    immer genau anteilig (SVOL: 1,99914 statt 2), deshalb die Toleranz.
    Nicht ganzzahlig oder nicht echt zwischen 0 und Menge → None.
    """
    qty = abs(safe_float(t.get('quantity')))
    if qty <= 0:
        return None
    lot_closed = t.get('_lot_closed_quantity')
    if lot_closed is not None:
        closing = lot_closed
    else:
        price = abs(safe_float(t.get('tradePrice')))
        mult = abs(safe_float(t.get('multiplier'), 0))
        if price <= 0 or mult <= 0:
            return None
        commission_per_contract = safe_float(t.get('ibCommission'), 0) / qty
        cost = safe_float(t.get('cost'))
        pnl = safe_float(t.get('fifoPnlRealized'))
        if t.get('buySell') == 'SELL':
            # Long geschlossen: cost = −Anschaffungskosten des Long.
            closed_value = -cost + pnl
            per_contract = price * mult + commission_per_contract
        else:
            # Short geschlossen: cost = Nettoerlös des Short (bei Penny-
            # Optionen mit hoher Provision auch negativ).
            closed_value = cost - pnl
            per_contract = price * mult - commission_per_contract
        if per_contract <= 0:
            return None
        closing = closed_value / per_contract
    rounded = round(closing)
    if abs(closing - rounded) > 0.01 or not 0 < rounded < qty:
        return None
    return float(rounded)


def _option_opening_closing_quantities(t):
    """(eröffnende, schließende) Kontrakte einer Options-Ausführung.

    Quelle ist IBKRs openCloseIndicator (O, C, C;O). Ein Rückkauf oder
    Long-Verkauf zum Einstand (Ergebnis 0) ist nach dem Kennzeichen eine
    Schließung, keine Eröffnung. Eine C;O-Ausführung ohne belegbare
    Aufteilung zählt ganz als Schließung (Prüffall
    `option_close_open_unresolved`). Nur ohne Kennzeichen gilt die frühere
    Ergebnis-Regel: realisiertes Ergebnis = Schließung, sonst Eröffnung.
    """
    qty = abs(safe_float(t.get('quantity')))
    parts = _open_close_parts(t)
    if parts == {'O'}:
        return qty, 0.0
    if parts == {'C'}:
        return 0.0, qty
    if parts == {'C', 'O'}:
        closing = _close_open_closing_quantity(t)
        if closing is None:
            return 0.0, qty
        return qty - closing, closing
    if abs(safe_float(t.get('fifoPnlRealized'))) >= 0.01:
        return 0.0, qty
    return qty, 0.0


def _daily_conversion_rates(rows, base, inverse=True):
    """Exact daily rates to base, optionally including inverse quotes.

    Booked EUR values use direct quotes only (``toCurrency == 'EUR'``). On a
    USD-base account IBKR quotes EUR -> USD; inverting that row would put
    IBKR rates next to the ECB rates of the booked values (Issue #34).
    """
    rates = {}
    for row in rows:
        src, dst = row.get('fromCurrency'), row.get('toCurrency')
        value = safe_float(row.get('rate'))
        if (not src or not dst or not row.get('reportDate') or src == dst
                or not math.isfinite(value) or value <= 0 or base not in (src, dst)
                or (not inverse and dst != base)):
            continue
        currency = src if dst == base else dst
        key = (currency, row.get('reportDate'))
        if dst == base:
            rates[key] = value
        else:
            rates.setdefault(key, 1 / value)
    return rates


def _option_day(t):
    return (t.get('tradeDate') or t.get('dateTime') or t.get('reportDate') or '')[:10]


def _open_long_option_bases(trades, base, usd_rates, eur_rates, transfers=()):
    """Reconstruct remaining FIFO purchases. The snapshot must confirm both
    quantity and original-currency cost before a basis can be used.

    ``transfers``: incoming long transfers (TransferIn BUY, original opening
    day and cost) and outgoing ones (TransferOut SELL) from
    _option_transfer_events. Ein Eingang zählt erst ab dem Übertrag und
    reiht sich dann nach seinem Eröffnungstag in den Bestand ein.
    """
    inventory = defaultdict(deque)
    options = (t for t in list(trades) + list(transfers)
               if t.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
               and t.get('currency') != 'EUR' and t.get('conid')
               and t.get('transactionType') in (
                   'ExchTrade', 'BookTrade', 'TransferIn', 'TransferOut'))

    def order(t):
        transfer = t.get('_transfer_in')
        if transfer:
            arrived = transfer['available_from'] or ''
            day = parse_date(arrived)
            return (day.isoformat() if day else _option_day(t), arrived)
        return (_option_day(t), t.get('dateTime') or '')

    for t in sorted(options, key=order):
        key = (t['assetCategory'], t['conid'], t.get('currency'))
        lots = inventory[key]
        opening, closing = _option_opening_closing_quantities(t)
        if t.get('buySell') == 'SELL':
            if t.get('transactionType') in ('BookTrade', 'TransferOut'):
                closing = abs(safe_float(t.get('quantity')))
            while lots and closing > 0:
                used = min(lots[0][0], closing)
                lots[0][0] -= used
                closing -= used
                if not lots[0][0]:
                    lots.popleft()
        elif (t.get('buySell') == 'BUY' and opening > 0
              and t.get('transactionType') in ('ExchTrade', 'TransferIn')):
            position = len(lots)
            if t.get('_transfer_in'):
                while position and _option_day(lots[position - 1][1]) > _option_day(t):
                    position -= 1
            lots.insert(position, [opening, t])

    bases = []
    for (category, conid, currency), lots in inventory.items():
        if not lots:
            continue
        cost = cost_eur = quantity = 0.0
        last_day = ''
        for remaining, t in lots:
            day = _option_day(t)
            rate = eur_rates.get((currency, day))
            if rate is None:
                rate = safe_float(t.get('fxRateToBase'))
                if _source_base_currency(t, base) == 'USD':
                    # Same USD/EUR series and holiday rule as booked values.
                    try:
                        rate *= _usd_to_eur_rate(parse_date(day), usd_rates)
                    except FxCurrencyError:
                        rate = 0
            size = abs(safe_float(t.get('quantity')))
            # IBKR cost on C;O describes the closed part only.
            basis = safe_float(t.get('cost')) if _open_close_parts(t) != {'C', 'O'} else 0
            if not basis:
                basis = (safe_float(t.get('tradePrice')) * safe_float(t.get('multiplier'))
                         * size - safe_float(t.get('ibCommission')))
            if not day or not size or basis <= 0 or rate <= 0 or not math.isfinite(basis * rate):
                break
            quantity += remaining
            cost += remaining * basis / size
            cost_eur += remaining * basis / size * rate
            last_day = max(last_day, day)
        else:
            bases.append(dict(category=category, conid=conid, currency=currency,
                              quantity=quantity, cost=cost, cost_eur=cost_eur, date=last_day))
    return bases


def _option_opens(t):
    """Eröffnet die Ausführung (ganz oder teilweise)? Auch ohne Stückzahl."""
    parts = _open_close_parts(t)
    if parts == {'C', 'O'}:
        return _close_open_closing_quantity(t) is not None
    if parts:
        return parts == {'O'}
    return abs(safe_float(t.get('fifoPnlRealized'))) < 0.01


def _option_is_sell_open(t):
    """Börsen-Verkauf, der (ganz oder teilweise) einen Short eröffnet."""
    return (t.get('transactionType') == 'ExchTrade' and t.get('buySell') == 'SELL'
            and _option_opens(t))


def _option_sell_open_quantity(t):
    """Eröffnete Short-Kontrakte einer Börsen-Ausführung (0 = keine Eröffnung)."""
    if not _option_is_sell_open(t):
        return 0.0
    return _option_opening_closing_quantities(t)[0]


def _option_sell_open_basis(t, opening_qty):
    """FIFO-Basis der eröffneten Short-Kontrakte (Betrag, ohne Vorzeichen).

    Bei reinen Eröffnungen ist das IBKRs `cost`. Bei C;O beschreibt `cost`
    den geschlossenen Teil; die Eröffnung trägt dann ihren Anteil am
    Nettoerlös.
    """
    qty = abs(safe_float(t.get('quantity')))
    if qty <= 0 or opening_qty >= qty:
        return abs(safe_float(t.get('cost')))
    proceeds = abs(safe_float(t.get('proceeds'))) or (
        abs(safe_float(t.get('tradePrice')))
        * abs(safe_float(t.get('multiplier'), 0)) * qty)
    net_proceeds = proceeds + safe_float(t.get('ibCommission'), 0)
    return max(0.0, net_proceeds) * opening_qty / qty


def _option_is_exch_buy_close(t):
    """Börsen-Kauf, der (ganz oder teilweise) einen Short schließt."""
    if t.get('transactionType') != 'ExchTrade' or t.get('buySell') != 'BUY':
        return False
    parts = _open_close_parts(t)
    if parts:
        return 'C' in parts
    return abs(safe_float(t.get('fifoPnlRealized'))) >= 0.01


def _option_buy_close_quantity(t):
    """Geschlossene Short-Kontrakte eines Kaufs (Rückkauf, Verfall, Andienung)."""
    if t.get('buySell') != 'BUY':
        return 0.0
    if t.get('transactionType') == 'ExchTrade':
        return _option_opening_closing_quantities(t)[1]
    return abs(safe_float(t.get('quantity')))


def _option_buy_close_is_realized(t):
    """Schließung mit steuerwirksamem Ergebnis: Rückkauf oder Verfall.

    Ein Börsen-Rückkauf zählt nach openCloseIndicator, auch mit Ergebnis 0.
    BookTrades tragen für Verfall und Andienung beide 'C'; dort trennt das
    Ergebnis (Andienung: IBKR verschiebt die Prämie in den Basiswert, 0).
    """
    if t.get('buySell') != 'BUY':
        return False
    if t.get('transactionType') == 'ExchTrade':
        return _option_is_exch_buy_close(t)
    return abs(safe_float(t.get('fifoPnlRealized'))) >= 0.01


def _option_close_open_unresolved(trades, tax_year):
    """C;O-Verkäufe bis Steuerjahresende ohne belegbare Aufteilung.

    Sie zählen ganz als Schließung des Long; ein dabei eröffneter Short
    fehlt dann im Zufluss (Prüffall). Ein C;O-Kauf ohne Aufteilung bleibt
    folgenlos: er schließt alle offenen Shorts und eröffnet einen Long.
    """
    unresolved = []
    for t in trades:
        if (t.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP')
                or t.get('transactionType') != 'ExchTrade'
                or t.get('buySell') != 'SELL'
                or _open_close_parts(t) != {'C', 'O'}):
            continue
        rd = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
        if not rd or rd.year > tax_year:
            continue
        if _close_open_closing_quantity(t) is None:
            unresolved.append({
                'symbol': t.get('symbol') or t.get('description') or '',
                'date': str(rd),
                'quantity': abs(safe_float(t.get('quantity'))),
                'transactionID': t.get('transactionID', ''),
            })
    return unresolved


def _option_transfer_rate(currency, day, base_currency, to_base):
    """Kurs Handelswährung → Basis am Tag oder bis zu sieben Tage davor.

    Ohne Währung kein Kurs: eine stille 1:1-Umrechnung wäre bei einem
    Fremdwährungskontrakt falsch.
    """
    if not currency:
        return None
    if currency == base_currency:
        return 1.0
    for back in range(8):
        rate = to_base.get((currency, (day - timedelta(days=back)).isoformat()))
        if rate and math.isfinite(rate) and rate > 0:
            return rate
    return None


def _option_transfer_events(rows, account_id, base_currency, to_base, tax_year,
                            currency_by_conid=None, account_by_conid=None,
                            conid_by_symbol=None):
    """Optionsüberträge zwischen Konten als Ereignisse dieses Kontos.

    Ein übertragener Short wurde beim abgebenden Konto verkauft; dort ist die
    Prämie zugeflossen (§11 EStG, BMF Rn. 25). IBKR führt die Kostenbasis
    fort, ein Rückkauf im empfangenden Konto enthält die Prämie im Ergebnis
    (fifoPnlRealized) deshalb noch einmal.

    Eingang: Quelle je Lot sind die TransferLot-Zeilen (Eröffnungstag,
    Kostenbasis). Fehlen sie, fehlt ein Feld oder decken sie die Menge der
    Transfer-Zeilen nicht, gilt die Transfer-Zeile mit dem Übertragstag als
    Eröffnung (``open_estimated``). Kurs: ConversionRate des Eröffnungstags
    oder der sieben Tage davor, sonst der Kurs der Übertragszeile
    (``fx_estimated``), aber nur, wenn die Zeile aus einem Export derselben
    Basis stammt. Fehlt die Währung, gilt die der Trades derselben conid
    (``currency_by_conid``); ohne beides fehlt der Kurs (``fx_missing``).
    Kontraktnummer und Konto der Ereignisse folgen den Trades derselben conid
    (``conid_by_symbol``, ``account_by_conid``), damit Übertrag und
    Ausführungen auch bei reduzierten Feldsets im selben FIFO landen.
    Ausgang: die Transfer-Zeile zum Übertragszeitpunkt.

    Reine Funktion. Rückgabe dict mit Zeilen im Schema von trades.csv:
      - ``shorts_in``: Verkäufe (``transactionType='TransferIn'``,
        ``_transfer_in``) für den Zufluss-FIFO,
      - ``longs_in``: Käufe für die Kostenbasis der Steuervorschau,
      - ``outs``: abgehende Positionen (``transactionType='TransferOut'``,
        ``_transfer_out``), Short als BUY, Long als SELL.
    Sie gehören nie in ``trades``: kein Ergebnis, keine Tageskurs-Korrektur.
    """
    def own(row):
        return (row.get('direction') in ('IN', 'OUT')
                and row.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
                and (not account_id or not row.get('accountId')
                     or row.get('accountId') == account_id)
                and safe_float(row.get('quantity')) != 0)

    def position(row):
        # TransferLot: Menge des Lots (Short negativ). Transfer: Änderung
        # im eigenen Konto, beim Ausgang also mit umgekehrtem Vorzeichen.
        qty = safe_float(row.get('quantity'))
        if (row.get('levelOfDetail') or '') != 'LOT' and row.get('direction') == 'OUT':
            return -qty
        return qty

    def identity(row):
        return (row.get('direction'), row.get('conid') or '',
                row.get('dateTime') or row.get('date') or '', row.get('account') or '')

    def base_event(row, qty):
        event = {
            field: row.get(field, '') for field in (
                'assetCategory', 'subCategory', 'symbol', 'description', 'conid',
                'underlyingSymbol', 'underlyingConid', 'strike', 'expiry',
                'putCall', 'currency', 'isin', 'listingExchange')
        }
        conid = event['conid'] or (conid_by_symbol or {}).get(event['symbol'], '')
        accounts = account_by_conid or {}
        event.update({
            'conid': conid,
            'accountId': (accounts[conid] if conid in accounts
                          else row.get('accountId') or account_id),
            'multiplier': row.get('multiplier') or '100',
            'quantity': str(qty),
            'ibCommission': '0',
            'fifoPnlRealized': '0',
        })
        return event

    transfers, lots = defaultdict(list), defaultdict(list)
    for row in rows:
        if not own(row):
            continue
        level = row.get('levelOfDetail') or ''
        if level == 'LOT':
            lots[identity(row)].append(row)
        elif level in ('TRANSFER', ''):
            transfers[identity(row)].append(row)

    result = {'shorts_in': [], 'longs_in': [], 'outs': []}
    for key in sorted(set(transfers) | set(lots)):
        moved, parts = transfers.get(key, []), lots.get(key, [])
        transfer_time = next((r.get('dateTime') or r.get('date') or r.get('reportDate')
                              for r in moved + parts), '')
        transfer_day = parse_date(transfer_time)
        if not transfer_day or transfer_day.year > tax_year:
            continue
        if key[0] == 'OUT':
            qty = sum(position(r) for r in moved) if moved else sum(
                position(r) for r in parts)
            if not qty:
                continue
            event = base_event(moved[0] if moved else parts[0], abs(qty))
            event.update({
                'buySell': 'BUY' if qty < 0 else 'SELL',
                'openCloseIndicator': 'C',
                'transactionType': 'TransferOut',
                'dateTime': transfer_time,
                'tradeDate': transfer_day.isoformat(),
                'reportDate': transfer_day.isoformat(),
                '_transfer_out': {'to_account': key[3],
                                  'transfer_date': transfer_day.isoformat()},
            })
            result['outs'].append(event)
            continue

        lots_complete = bool(parts) and all(
            row.get('cost') not in ('', None) and parse_date(row.get('openDateTime'))
            for row in parts)
        if lots_complete and moved:
            lots_complete = abs(sum(position(r) for r in parts)
                                - sum(position(r) for r in moved)) < 1e-9
        for row in (parts if lots_complete else (moved or parts)):
            qty = position(row)
            cost_known = row.get('cost') not in ('', None)
            cost = safe_float(row.get('cost')) if cost_known else 0.0
            mult = safe_float(row.get('multiplier'), 0.0) or 100.0
            open_day = parse_date(row.get('openDateTime')) if lots_complete else None
            open_time = row.get('openDateTime') if open_day else transfer_time
            open_day = open_day or transfer_day
            currency = (row.get('currency')
                        or (currency_by_conid or {}).get(row.get('conid') or '')
                        or '')
            fx = _option_transfer_rate(currency, open_day, base_currency, to_base)
            fx_estimated = fx is None and open_day != transfer_day
            if (fx is None and currency
                    and _source_base_currency(row, base_currency) == base_currency):
                row_fx = safe_float(row.get('fxRateToBase'))
                fx = row_fx if math.isfinite(row_fx) and row_fx > 0 else None
            event = base_event(row, qty)
            event.update({
                'currency': currency,
                'buySell': 'SELL' if qty < 0 else 'BUY',
                'openCloseIndicator': 'O',
                'transactionType': 'TransferIn',
                'cost': str(cost) if cost_known else '',
                'proceeds': str(-cost) if cost_known else '',
                'tradePrice': (str(abs(cost) / (abs(qty) * mult)) if cost_known else ''),
                'fxRateToBase': str(fx) if fx else '',
                'dateTime': open_time,
                'tradeDate': open_day.isoformat(),
                'reportDate': open_day.isoformat(),
                '_transfer_in': {
                    'from_account': key[3],
                    'type': row.get('type', ''),
                    'delivering_broker': row.get('deliveringBroker', ''),
                    'transfer_date': transfer_day.isoformat(),
                    'available_from': transfer_time,
                    'open_estimated': not lots_complete,
                    'fx_estimated': fx_estimated,
                    'fx_missing': fx is None,
                    'cost_known': cost_known,
                },
            })
            result['shorts_in' if qty < 0 else 'longs_in'].append(event)
    return result


def _execution_closed_lots(closed_lots, close_event, trades=()):
    """CLOSED_LOT-Zeilen genau einer schließenden Ausführung.

    Zuordnung über ``closingTransactionID``; ohne das Feld nur, wenn genau
    eine Ausführung dieser conid und Seite zur selben Sekunde schließt.
    Reine Funktion; ``None``, wenn die Zuordnung nicht eindeutig ist.
    """
    conid = close_event.get('conid') or ''
    close_time = close_event.get('dateTime') or ''
    transaction = (close_event.get('transactionID') or '').strip()
    rows = [lot for lot in closed_lots
            if transaction
            and (lot.get('closingTransactionID') or '').strip() == transaction]
    if rows:
        return rows
    same_second = [t for t in trades
                   if t.get('conid') == conid and t.get('dateTime') == close_time
                   and t.get('buySell') == close_event.get('buySell')
                   and (_option_buy_close_quantity(t) > 0
                        or t.get('transactionType') == 'BookTrade')]
    if not conid or not close_time or len(same_second) > 1:
        return None
    return [lot for lot in closed_lots
            if lot.get('conid') == conid and lot.get('dateTime') == close_time
            and not (lot.get('closingTransactionID') or '').strip()]


def _transfer_lot_key(lot):
    """Identität einer CLOSED_LOT-Zeile über getrennt geladene Listen hinweg."""
    return tuple((lot.get(field) or '') for field in (
        'closingTransactionID', 'conid', 'dateTime', 'openDateTime', 'cost',
        'quantity'))


def _transfer_close_adjustments(trades, tax_year, transfer_events, closed_lots):
    """Prämie übertragener Shorts in den Schließungen des Steuerjahres.

    IBKR führt beim Übertrag die Kostenbasis fort; Rückkauf oder Verfall im
    empfangenden Konto enthalten im ``fifoPnlRealized`` deshalb die Prämie,
    die beim abgebenden Konto zugeflossen ist. Sie wird wie bei der
    FOP-Andienung an der schließenden Ausführung abgezogen, bevor das
    Ergebnis in Gewinn oder Verlust einsortiert wird, und der übertragene Lot
    geht mit dieser Basis in die Tageskurs-Korrektur. Im empfangenden Konto
    zählt so nur der Rückkaufpreis zum Kurs des Rückkauftags.

    Zuordnung wie im Zufluss-FIFO (_run_zufluss_fifo). Betrag je verbrauchtem
    Lot-Anteil: die fortgeführte Kostenbasis aus der CLOSED_LOT-Zeile der
    Schließung (eröffnet bis zum Übertragstag; mit Lot-Angaben des Übertrags
    zusätzlich gleicher Eröffnungstag und gleiche Kostenbasis je Kontrakt).
    Fehlt sie, gilt die Kostenbasis der Übertragszeile; sonst
    IncompleteReportError. Ohne Lot-Angaben des Übertrags und mit eigenen
    Verkäufen derselben Serie bis zum Übertragstag ist die CLOSED_LOT-Zeile
    nicht eindeutig und wird nicht genutzt.

    Reine Funktion. Rückgabe dict:
      - ``pnl_raw``: id(Schließung) -> Abzug in Handelswährung,
      - ``lot_raw``: _transfer_lot_key -> [Abzug je Lot-Anteil, ...],
      - ``matches``: je Lot-Anteil Schließung, Übertrag, Menge, Abzug,
        Eröffnungstag, Beleg (``closed_lot``/``transfer_lot``) und
        ``lot_unmatched`` (CLOSED_LOT vorhanden oder die Ausführung nicht
        eindeutig, aber kein passender Lot).
    """
    result = {'pnl_raw': defaultdict(float), 'lot_raw': defaultdict(list),
              'matches': []}
    if not any(t.get('_transfer_in') and t.get('buySell') == 'SELL'
               for t in transfer_events):
        return result
    series_events, _ = _collect_option_series_events(
        trades, tax_year, transfer_events)
    found = []
    _run_zufluss_fifo(
        series_events, tax_year,
        on_prior_close=lambda *args: None,
        on_current_open=lambda *args: None,
        on_transfer_close=lambda key, sell, take, close: found.append(
            (key, sell, take, close)))

    executions, ambiguous, lot_sums = {}, set(), {}
    for key, sell, take, close in found:
        transfer = sell['_transfer_in']
        transfer_day = parse_date(transfer['transfer_date'])
        if id(close) not in executions:
            rows = _execution_closed_lots(closed_lots, close, trades)
            if rows is None:
                ambiguous.add(id(close))
            executions[id(close)] = [
                [lot, abs(safe_float(lot.get('quantity')))] for lot in rows or []]
        entries = executions[id(close)]
        lot_qty = abs(safe_float(sell.get('quantity')))
        hint_day = (None if transfer['open_estimated']
                    else parse_date(sell.get('tradeDate')))
        hint_cost = (abs(safe_float(sell.get('cost'))) / lot_qty
                     if transfer['cost_known'] and lot_qty else None)
        identity = _option_match_identity(sell)
        own_before = any(
            _option_match_identity(t) == identity and _option_is_sell_open(t)
            and (parse_date(_option_day(t)) or transfer_day) <= transfer_day
            for t in trades)

        def usable(lot):
            open_day = parse_date(lot.get('openDateTime'))
            qty = abs(safe_float(lot.get('quantity')))
            if (not open_day or not transfer_day or open_day > transfer_day
                    or lot.get('cost') in ('', None) or not qty):
                return False
            if hint_day and hint_cost is not None:
                return (open_day == hint_day and abs(
                    abs(safe_float(lot.get('cost'))) / qty - hint_cost) <= 0.01)
            return not own_before

        candidates = sorted(
            (entry for entry in entries if entry[1] > 1e-9 and usable(entry[0])),
            key=lambda entry: entry[0].get('openDateTime') or '')
        parts = []
        if sum(entry[1] for entry in candidates) + 1e-9 >= take:
            need = take
            for entry in candidates:
                part = min(entry[1], need)
                if part <= 1e-9:
                    continue
                entry[1] -= part
                need -= part
                parts.append((entry[0], part))
                if need <= 1e-9:
                    break
        if parts:
            premium_raw, open_day = 0.0, None
            for lot, part in parts:
                amount = -safe_float(lot.get('cost')) * part / abs(
                    safe_float(lot.get('quantity')))
                lot_sums[id(lot)] = lot_sums.get(id(lot), 0.0) + amount
                premium_raw += amount
                lot_day = parse_date(lot.get('openDateTime'))
                open_day = min(open_day, lot_day) if open_day else lot_day
            evidence, lot_unmatched = 'closed_lot', False
        elif transfer['cost_known'] and lot_qty:
            premium_raw = abs(safe_float(sell.get('cost'))) * take / lot_qty
            open_day = parse_date(sell.get('tradeDate'))
            evidence = 'transfer_lot'
            lot_unmatched = bool(entries) or id(close) in ambiguous
        else:
            raise IncompleteReportError(
                f"Übertragene Short-Option {sell.get('symbol')} (Übertrag am "
                f"{transfer['transfer_date']}) wurde geschlossen, aber weder der "
                "Übertrag noch die Closed Lots der Schließung belegen ihre "
                "Kostenbasis. Die vom abgebenden Konto vereinnahmte Prämie lässt "
                "sich so nicht aus dem Ergebnis herausrechnen. Bitte die Flex "
                "Query mit den Sektionen Transfers und Trades samt Closed Lots "
                "für den gesamten Zeitraum neu exportieren.")
        result['pnl_raw'][id(close)] += premium_raw
        result['matches'].append({
            'key': key, 'sell': sell, 'close': close, 'quantity': take,
            'premium_raw': premium_raw, 'open_day': open_day,
            'evidence': evidence, 'lot_unmatched': lot_unmatched,
            'open_estimated': evidence == 'transfer_lot' and transfer['open_estimated'],
        })
    # Je Zeilenvorkommen genau ein Abzug, in der Reihenfolge der Datei; gleiche
    # Zeilen bleiben getrennt (der Tageskurs-Pfad verbraucht sie der Reihe nach).
    for lot in closed_lots:
        if id(lot) in lot_sums:
            result['lot_raw'][_transfer_lot_key(lot)].append(lot_sums[id(lot)])
    return result


def conversion_rates_to_eur(rows, base_currency, usd_to_eur_rates=None):
    """{(Währung, ISO-Tag): Kurs nach EUR} aus ConversionRate-Zeilen.

    Bei USD-Basis führt der Weg über die USD/EUR-Reihe; Tage ohne USD/EUR-Kurs
    fehlen dann.
    """
    if base_currency == 'EUR':
        return _daily_conversion_rates(rows, 'EUR', inverse=False)
    to_base = _daily_conversion_rates(rows, base_currency)
    usd = {d.isoformat(): r for d, r in (usd_to_eur_rates or {}).items()}
    rates = {('USD', day): rate for day, rate in usd.items()}
    for (currency, day), rate in to_base.items():
        if currency not in ('USD', 'EUR') and day in usd:
            rates[currency, day] = rate * usd[day]
    return rates


def ecb_opening_rate(currency, day):
    """EZB-Referenzkurs nach EUR am Tag oder bis zu sieben Tage davor.

    Rückgabe ``(Kurs, Kurstag)``; ``None`` für andere Währungen als USD und
    für Tage, die die eingebettete Tabelle (ecb_rates.py) nicht abdeckt. Nach
    ihrem Ende gilt nicht ihr letzter Kurs: Dort gab es spätere Kurse, die
    Tabelle kennt sie nur nicht.
    """
    if currency != 'USD':
        return None
    week = [day - timedelta(days=back) for back in range(8)]
    ecb = {}
    for year in {candidate.year for candidate in week}:
        ecb.update(fetch_ecb_rates(year))
    if not ecb or day > max(ecb):
        return None
    for candidate in week:
        if ecb.get(candidate):
            return ecb[candidate], candidate.isoformat()
    return None


def opening_day_rate(currency, day, eur_rates):
    """Kurs nach EUR am Eröffnungstag einer Position ohne geladene Eröffnung.

    Rangfolge: Tageskurs aus ``eur_rates`` (Kurse der Exporte, bei USD-Basis
    die um EZB-Kurse ergänzte Reihe des Kontos) am Tag oder bis zu sieben Tage
    davor, für USD der EZB-Referenzkurs dieses Tages, sonst der
    zeitlich nächste Tageskurs der Exporte. Rückgabe ``(Kurs, Quelle,
    Kurstag)`` mit Quelle ``daily``, ``ecb`` oder ``substitute`` (nur
    geschätzt); ``None``, wenn es für die Währung gar keinen Kurs gibt.
    """
    if currency == 'EUR':
        return 1.0, 'daily', day.isoformat()
    if not currency:
        return None
    week = [day - timedelta(days=back) for back in range(8)]
    for candidate in week:
        rate = eur_rates.get((currency, candidate.isoformat()))
        if rate and math.isfinite(rate) and rate > 0:
            return rate, 'daily', candidate.isoformat()
    ecb = ecb_opening_rate(currency, day)
    if ecb:
        return ecb[0], 'ecb', ecb[1]
    known = [(abs((parse_date(rate_day) - day).days), rate_day, rate)
             for (rate_currency, rate_day), rate in eur_rates.items()
             if rate_currency == currency and parse_date(rate_day)
             and math.isfinite(rate) and rate > 0]
    if not known:
        return None
    _, rate_day, rate = min(known)
    return rate, 'substitute', rate_day


def _reconstruct_prior_openings(trades, closed_lots, tax_year, eur_rates,
                                base_currency='EUR', transfers_in=()):
    """Eröffnungsverkäufe früherer Jahre aus den Closed Lots des Steuerjahrs.

    Ohne Vorjahres-XML fehlt der Verkauf eines Shorts, der im Steuerjahr
    zurückgekauft wurde, verfallen ist oder angedient wurde. Die CLOSED_LOT-
    Zeile der Schließung belegt ihn trotzdem: Eröffnungszeitpunkt
    (``openDateTime``), Menge und Kosten, beim Short die vereinnahmte
    Nettoprämie. Daraus entsteht je Lot eine Verkaufszeile im Schema von
    trades.csv; sie läuft durch dieselben Pfade wie ein Verkauf aus dem
    Vorjahres-XML (Zufluss-FIFO, Andienung, Future-Lieferung). Es entsteht
    kein Ergebnis und kein Tageskurs der Kursreihe.

    Rekonstruiert wird nur, was die geladenen Trades nicht enthalten: Die
    ``transactionID`` des Lots ist die der Eröffnung. Fehlt sie im Lot oder im
    Verkauf, zählt ein Verkauf derselben Sekunde und conid, bei Zeilen ohne
    conid derselben Kontraktdaten. Per Depotübertrag eingegangene Shorts (``transfers_in``)
    bleiben beim Übertragspfad: alle Lots ihres Eröffnungstags, ohne belegten
    Eröffnungstag alle Lots der conid.

    Geschätzt ist höchstens der Kurs des Eröffnungstags (opening_day_rate).
    Er steht als ``_open_rate_eur`` auf der Zeile, und die Tageskurs-Korrektur
    des Lots nutzt denselben Kurs. Mit Tageskurs-Methode hebt er sich deshalb
    im Ergebnis auf, und es bleibt der Rückkaufpreis zum Kurs des Rückkaufs.

    Fehlen dem Lot Kosten, Menge, Kontraktdaten oder jeder Kurs, bleibt die
    Schließung ein Prüffall (``zufluss_unmatched``). Reine Funktion.
    Rückgabe ``(Zeilen, Kurse je _transfer_lot_key, Belege fürs Audit)``.
    """
    options = [t for t in trades if t.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')]
    by_transaction = {(t.get('transactionID') or '').strip(): t for t in options}
    sells = [t for t in options if t.get('buySell') == 'SELL']

    def terms(row):
        return (row.get('dateTime'), safe_float(row.get('strike')),
                row.get('expiry'), row.get('putCall'))

    def sold_at(rows):
        return ({(t.get('dateTime'), t['conid']) for t in rows if t.get('conid')}
                | {terms(t) for t in rows if not t.get('conid')})

    sold = sold_at(sells)
    sold_without_id = sold_at(
        [t for t in sells if not (t.get('transactionID') or '').strip()])
    transferred = {
        (t.get('conid'), None if t['_transfer_in']['open_estimated']
         else parse_date(t.get('tradeDate')))
        for t in transfers_in}

    def opening_order(lot):
        # Reihenfolge der Verkäufe, nicht der Schließungen im Export: Bei
        # gleicher Sekunde entscheidet IBKRs fortlaufende Transaktionsnummer.
        opener = (lot.get('transactionID') or '').strip()
        return (lot.get('openDateTime') or '',
                int(opener) if opener.isdigit() else 0, opener)

    rows, rates, evidence = [], {}, []
    for lot in sorted(closed_lots, key=opening_order):
        opened = parse_date(lot.get('openDateTime'))
        closed = parse_date(lot.get('reportDate') or lot.get('dateTime'))
        if (lot.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP')
                or lot.get('buySell') != 'BUY'
                or not opened or opened.year >= tax_year
                or not closed or closed.year != tax_year
                or (lot.get('conid'), None) in transferred
                or (lot.get('conid'), opened) in transferred):
            continue
        opener = (lot.get('transactionID') or '').strip()
        closing = (lot.get('closingTransactionID') or '').strip()
        close = by_transaction.get(closing, {}) if closing else {}
        row = {field: lot.get(field) or close.get(field) or '' for field in (
            'accountId', 'assetCategory', 'subCategory', 'symbol', 'description',
            'conid', 'underlyingSymbol', 'underlyingConid', 'strike', 'expiry',
            'putCall', 'multiplier', 'currency', 'isin', 'listingExchange')}
        row['dateTime'] = lot['openDateTime']
        same_time = {(row['dateTime'], row['conid']), terms(row)}
        if (opener and opener in by_transaction
                or same_time & (sold_without_id if opener else sold)):
            continue
        qty = abs(safe_float(lot.get('quantity')))
        mult = safe_float(row['multiplier'])
        premium = -safe_float(lot.get('cost'))
        if (lot.get('cost') in ('', None) or qty <= 0 or mult <= 0
                or not math.isfinite(premium) or not row['strike']
                or not row['expiry'] or not row['putCall']):
            continue
        rate = opening_day_rate(row['currency'], opened, eur_rates)
        base_rate = opening_day_rate(base_currency, opened, eur_rates)
        if rate is None:
            # Export ganz ohne Tageskurse: Kurs der Schließung.
            to_base = safe_float(lot.get('fxRateToBase'))
            base_rate = opening_day_rate(base_currency, closed, eur_rates)
            if not (base_rate and row['currency'] and to_base > 0
                    and math.isfinite(to_base)):
                continue
            rate = to_base * base_rate[0], 'substitute', closed.isoformat()
        rate_eur, source, rate_day = rate
        row.update({
            'transactionID': opener, 'buySell': 'SELL', 'openCloseIndicator': 'O',
            'transactionType': 'ExchTrade', 'levelOfDetail': 'EXECUTION',
            # Preis je Einheit nach Provision, nur zur Anzeige: Die Prämie
            # liest _premium_components_for_consumed_sell aus proceeds.
            'quantity': str(-qty), 'tradePrice': repr(premium / (qty * mult)),
            'ibCommission': '0', 'cost': repr(-premium), 'proceeds': repr(premium),
            'fifoPnlRealized': '0',
            'fxRateToBase': repr(rate_eur / base_rate[0] if base_rate else rate_eur),
            'tradeDate': opened.isoformat(), 'reportDate': opened.isoformat(),
            '_open_rate_eur': rate_eur,
        })
        rows.append(row)
        rates[_transfer_lot_key(lot)] = rate_eur
        evidence.append({
            'account_id': row['accountId'], 'symbol': row['symbol'] or row['description'],
            'underlyingSymbol': row['underlyingSymbol'], 'strike': row['strike'],
            'expiry': row['expiry'], 'putCall': row['putCall'],
            'open_date': opened.isoformat(), 'close_date': closed.isoformat(),
            # Andienung: keine Tageskurs-Korrektur auf dem Options-Lot.
            'assigned': (close.get('transactionType') == 'BookTrade'
                         and not _option_buy_close_is_realized(close)),
            'quantity': qty, 'premium_raw': premium, 'currency': row['currency'],
            'premium_eur': premium * rate_eur, 'fx_to_eur': rate_eur,
            'fx_source': source, 'fx_day': rate_day,
        })
    return rows, rates, evidence


def _collect_option_series_events(trades, tax_year, transfer_events=()):
    """Sammelt die Zufluss-FIFO-relevanten Options-Events pro Series-Key.

    Drei Event-Klassen bis einschliesslich Steuerjahresende: SELL-to-open
    (ExchTrade SELL mit eröffnendem Anteil laut openCloseIndicator),
    ExchTrade-BUY-Close (schließender Anteil) und BookTrade-BUY
    (Assignment ODER Verfall — die Unterscheidung trifft erst die FIFO-Loop
    anhand des PnL). Dazu Short-Überträge (_option_transfer_events):
    ein Eingang zählt wie eine Eröffnung, deren Prämie beim abgebenden Konto
    zugeflossen ist, ein Ausgang wie eine Schließung ohne Ergebnis. Reine
    Funktion: liefert
    (series_events: dict key -> [rows in trades-Reihenfolge],
     all_sell_open_keys: Set der Keys mit mindestens einem SELL-to-open).
    """
    series_events = defaultdict(list)
    all_sell_open_keys = set()
    for t in transfer_events:
        key = _option_key(t)
        if t.get('_transfer_in') and t.get('buySell') == 'SELL':
            all_sell_open_keys.add(key)
        elif not (t.get('_transfer_out') and t.get('buySell') == 'BUY'):
            continue
        series_events[key].append(t)
    for t in trades:
        if t.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP'):
            continue
        rd = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
        if not rd or rd.year > tax_year:
            continue
        key = _option_key(t)
        if _option_is_sell_open(t):
            series_events[key].append(t)
            all_sell_open_keys.add(key)
        elif (_option_is_exch_buy_close(t)
              or (t.get('transactionType') == 'BookTrade' and t.get('buySell') == 'BUY')):
            series_events[key].append(t)
    return series_events, all_sell_open_keys


def _detect_zufluss_unmatched(trades, tax_year, all_sell_open_keys, transfer_events=()):
    """Erkennt Glattstellungen ohne Eroeffnungs-SELL (fehlendes Vorjahres-XML).

    Close-Definition identisch zu is_buy_close im Zufluss-FIFO
    (_option_buy_close_is_realized): Börsen-Rückkauf laut openCloseIndicator
    oder BookTrade-Verfall; Assignments (PnL ≈ 0) zählen nicht.
    Familien-Check analog zum FIFO: ein Close unter einer OCC-umbenannten Serie (MMM1) gilt als gematcht, wenn
    die Original-Serie (MMM) einen Eroeffnungs-SELL hat. Ein eingehender
    Short-Übertrag zählt wie ein Eroeffnungs-SELL, aber erst für
    Schließungen nach dem Übertrag. Ohne Vorjahres-XML
    bleibt die Praemie doppelt versteuert — deshalb die Warnung.

    Reine Funktion: liefert die Liste der Warn-Eintraege (dedupliziert pro
    Serie, Reihenfolge = trades-Reihenfolge).
    """
    zufluss_unmatched = []
    all_sell_open_family_keys = {_occ_family_key(k) for k in all_sell_open_keys}
    open_sells_by_identity = defaultdict(list)
    for t in transfer_events:
        if t.get('_transfer_in') and t.get('buySell') == 'SELL':
            open_sells_by_identity[_option_match_identity(t)].append(t)
    for t in trades:
        if t.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP'):
            continue
        rd = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
        if not rd or rd.year > tax_year:
            continue
        if _option_is_sell_open(t):
            open_sells_by_identity[_option_match_identity(t)].append(t)

    def _available(open_trade, close):
        # Ein übertragener Short belegt erst Schließungen nach dem Übertrag.
        transfer = open_trade.get('_transfer_in')
        return (not transfer
                or _option_sort_key(close) >= transfer['available_from'])

    for t in trades:
        if t.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP'):
            continue
        if not _option_buy_close_is_realized(t):
            continue  # Opening BUY oder Assignment, not a taxable close
        rd = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
        if not rd or rd.year != tax_year:
            continue
        key = (t.get('assetCategory'), t.get('underlyingSymbol', ''),
               t.get('strike'), t.get('expiry'), t.get('putCall'))
        identity = _option_match_identity(t)
        if identity[0] == 'CONID':
            matched = any(
                _option_split_terms_compatible(open_trade, t)
                and _available(open_trade, t)
                for open_trade in open_sells_by_identity.get(identity, [])
            )
        else:
            matched = (
                key in all_sell_open_keys
                or _occ_family_key(key) in all_sell_open_family_keys
            )
        if not matched:
            symbol = t.get('symbol') or t.get('description') or f"{key[1]} {key[2]} {key[3]} {key[4]}"
            # Avoid duplicate warnings for same instrument
            if not any(u.get('underlyingSymbol', '') == key[1]
                       and u['strike'] == key[2]
                       and u['expiry'] == key[3]
                       and u['putCall'] == key[4]
                       for u in zufluss_unmatched):
                zufluss_unmatched.append({
                    'symbol': symbol,
                    'underlyingSymbol': key[1],
                    'strike': key[2],
                    'expiry': key[3],
                    'putCall': key[4],
                    'quantity': abs(int(safe_float(t.get('quantity')))),
                })
    return zufluss_unmatched


def _build_tageskurs_put_adjustments(same_year_lots, xy_tageskurs_lots,
                                     alias_map=None):
    """Merge the exact put-basis corrections already proven by CLOSED_LOTs.

    Earlier this function rebuilt every adjustment from the option premium and
    could therefore diverge from the trade-row correction: a strike-basis lot
    was corrected twice, while an InvStG lot with an additional foreign basis
    reduction was corrected only by the premium.  Both same- and cross-year
    callers now pass the quantity-capped correction derived from the matched
    CLOSED_LOT.  This keeps trade PnL and the Tageskurs cost on one basis.

    Input shape per symbol: ``{date_str, close_date, shares,
    correction_per_share_raw, premium_per_share_raw,
    invstg_basis_extra_per_share_raw, currency}``. ``close_date`` (optional)
    bindet den Snapshot an das Schlussdatum seines Lots: nach einem Split
    tragen Lots derselben Andienung verschiedene Stückwerte (Issue #98).
    """
    put_adj = {}
    for source in (same_year_lots or {}, xy_tageskurs_lots or {}):
        for sym, snap_lots in source.items():
            canonical_sym = _canon_symbol(sym, alias_map)
            if not canonical_sym:
                continue
            for snap in snap_lots:
                shares = safe_float(snap.get('shares'), 0)
                correction_per_share = safe_float(
                    snap.get('correction_per_share_raw'), 0)
                if shares <= 0 or correction_per_share <= 0:
                    continue
                put_adj.setdefault(canonical_sym, deque()).append({
                    'date': (snap.get('date_str') or '')[:10],
                    'close_date': (snap.get('close_date') or '')[:10],
                    'shares_remaining': shares,
                    'correction_per_share_raw': correction_per_share,
                    'premium_per_share_raw': safe_float(
                        snap.get('premium_per_share_raw'), 0),
                    'invstg_basis_extra_per_share_raw': safe_float(
                        snap.get('invstg_basis_extra_per_share_raw'), 0),
                    'currency': snap.get('currency', ''),
                })
    # Sort each symbol's lots by date (FIFO)
    for sym in put_adj:
        put_adj[sym] = deque(sorted(put_adj[sym], key=lambda x: x['date']))
    return put_adj


def _tageskurs_close_timestamp(row):
    """Normalisierter Close-Timestamp (YYYY-MM-DD HH:MM:SS) einer Trade-/Lot-Row."""
    value = normalize_ibkr_datetime(
        row.get('dateTime') or row.get('reportDate') or '')
    return value[:19]


def _closing_quantity_by_execution(closed_lots):
    """Geschlossene Stücke je schließender Ausführung (closingTransactionID).

    Eine Ausführung kann schließen und zugleich eröffnen (IBKR-Code C;O,
    z.B. Andienung über einen Short hinaus). Ihr realisiertes Ergebnis und
    alle Korrekturen darauf gehören dann allein zu den geschlossenen Lots.
    """
    totals = defaultdict(float)
    for lot in closed_lots or []:
        execution = (lot.get('closingTransactionID') or '').strip()
        if execution:
            totals[execution] += abs(safe_float(lot.get('quantity'), 0.0))
    return dict(totals)


def _tbill_maturity_lots(corporate_actions, tax_year):
    """Kauf-Tranchen der im Steuerjahr fälligen T-Bills als CLOSED_LOTs.

    Ein bis zur Fälligkeit gehaltenes T-Bill hat keine schließende
    Trade-Zeile. IBKR bucht die Rückzahlung als Kapitalmaßnahme vom Typ TM:
    eine DETAIL-Zeile (Rückzahlungsbetrag) und je Kauf-Tranche eine
    CLOSED_LOT-Zeile mit Kaufzeitpunkt (dateTime), costBasis und
    fifoPnlRealized. Die Einlösung gilt als Veräußerung (§20 Abs. 2 S. 2
    EStG); Anschaffungskosten und Rückzahlung werden je zum Kurs ihres
    Tages umgerechnet (§20 Abs. 4 S. 1 EStG). Die Tranchen stehen deshalb
    im Schema von closed_lots.csv und laufen durch dieselbe
    Tageskurs-Korrektur wie vor Fälligkeit verkaufte T-Bills.

    Kurstag der Rückzahlung ist der Fälligkeitstag (reportDate): der
    Zeitstempel der DETAIL-Zeile liegt am ET-Abend davor, fxRateToBase ist
    in allen echten Exporten die ConversionRate des reportDate. Schließende
    Ausführung ist die DETAIL-Zeile mit gleicher actionID und conid.
    Fälligkeiten anderer Kategorien (BOND) kommen in keinem echten Export
    vor und bleiben im Differenzpfad des PnL-Summary-Fallbacks, ebenso
    Rückzahlungen, bei denen einer Tranche costBasis, fifoPnlRealized,
    fxRateToBase oder dateTime fehlt.
    """
    def is_tbill_maturity(row, level):
        return (row.get('type') == 'TM'
                and row.get('assetCategory') == 'BILL'
                and row.get('levelOfDetail') == level)

    def key(row):
        return ((row.get('actionID') or '').strip(),
                (row.get('conid') or '').strip())

    details = {}
    incomplete = set()
    for row in corporate_actions or []:
        if is_tbill_maturity(row, 'DETAIL'):
            details.setdefault(key(row), row)
        elif is_tbill_maturity(row, 'CLOSED_LOT') and not all(
                (row.get(field) or '').strip() for field in
                ('costBasis', 'fifoPnlRealized', 'fxRateToBase', 'dateTime')):
            # Fehlt einer Tranche ein Rechenfeld, bleibt die ganze
            # Rückzahlung im pnl_summary-Differenzpfad (wie vorher); eine
            # halb übernommene Rückzahlung verteilte sich auf zwei
            # Pool-Zeilen und verfälschte Zeile 22.
            incomplete.add(key(row))
    lots = []
    for row in corporate_actions or []:
        if not is_tbill_maturity(row, 'CLOSED_LOT') or key(row) in incomplete:
            continue
        maturity_day = (row.get('reportDate') or '')[:10]
        maturity = parse_date(maturity_day)
        if maturity is None or maturity.year != tax_year:
            continue
        action = (row.get('actionID') or '').strip()
        conid = (row.get('conid') or '').strip()
        detail = details.get((action, conid), {})
        closing_tx = ((detail.get('transactionID') or '').strip()
                      or f'TM:{action}:{conid}')
        lots.append({
            'assetCategory': 'BILL',
            'subCategory': row.get('subCategory', ''),
            'symbol': row.get('symbol', ''),
            'description': row.get('description', ''),
            'isin': row.get('isin', ''),
            'conid': conid,
            'currency': row.get('currency', ''),
            'underlyingSymbol': row.get('underlyingSymbol', ''),
            'quantity': row.get('quantity', ''),
            'buySell': 'SELL',
            'cost': row.get('costBasis', ''),
            'fifoPnlRealized': row.get('fifoPnlRealized', ''),
            'fxRateToBase': row.get('fxRateToBase', ''),
            'openDateTime': row.get('dateTime', ''),
            'transactionID': row.get('transactionID', ''),
            'dateTime': detail.get('dateTime') or maturity_day,
            'tradeDate': maturity_day,
            'reportDate': maturity_day,
            'closingTransactionID': closing_tx,
            'tbill_maturity': True,
        })
    return lots


def _build_tageskurs_pnl_adjustment_maps(debug_rows, alias_map=None,
                                        field='stillhalter_adjustment_raw',
                                        closing_quantities=None):
    """Baut die Per-Share-Korrektur-Maps fuer die Tageskurs-Bruttozuordnung.

    Gross gain/loss buckets muessen die tatsaechlich auf die Trade-Row
    angewandte Stillhalter-Korrektur nutzen (stillhalter_adjustment_raw) —
    Cost-Basis-Restore ist verwandt, aber nicht identisch. Die Entries werden
    unter zwei Keys abgelegt: exakter Timestamp (Symbol, Timestamp, Side) und
    Same-Day (Symbol, Datum, Side) fuer konsolidierte CLOSED_LOTs. Beide Maps
    teilen DIESELBEN Entry-Objekte — ein exakter Slice kann darum nicht
    doppelt konsumiert werden.

    ``field='transaction_tax_eur'`` liefert stattdessen die bereits im
    Trade-Ergebnis enthaltene Transaktionssteuer (EUR, vorzeichenbehaftet,
    alle Kategorien), damit die Bruttozuordnung vom selben Ergebnis ausgeht
    wie die Pools.

    ``closing_quantities`` (_closing_quantity_by_execution): Schließt eine
    Ausführung weniger Stücke, als sie handelt, verteilt sich die Korrektur
    nur auf die geschlossenen Stücke; sonst bliebe ein Teil in keinem Lot
    und die Bruttozuordnung ginge nicht vom Ergebnis der Pool-Zeile aus.

    Returns (adj_exact, adj_date).
    """
    stillhalter = field == 'stillhalter_adjustment_raw'
    adj_exact = {}
    adj_date = {}
    for row in debug_rows:
        adjustment_raw = safe_float(row.get(field), 0.0)
        if row.get('source') != 'trades':
            continue
        if stillhalter and (row.get('assetCategory') != 'STK'
                            or adjustment_raw <= 0):
            continue
        if not stillhalter and abs(adjustment_raw) < 1e-12:
            continue
        quantity = abs(safe_float(row.get('quantity'), 0.0))
        execution = (row.get('_transaction_id') or '').strip()
        closing_quantity = (closing_quantities or {}).get(execution, 0.0)
        if 0 < closing_quantity < quantity:
            quantity = closing_quantity
        symbol = (_tageskurs_instrument_key(row) if not stillhalter else
                  _canon_symbol(_stock_symbol_for_matching(row, alias_map),
                                alias_map))
        close_timestamp = _tageskurs_close_timestamp(row)
        side = (row.get('buySell') or '').upper()
        if quantity <= 0 or not symbol or not close_timestamp:
            continue
        entry = {
            'remaining_shares': quantity,
            'adjustment_per_share_raw': adjustment_raw / quantity,
            'category': row.get('assetCategory') or '',
            'currency': (row.get('currency') or '').strip(),
            'fx': safe_float(row.get('fxRateToBase'), 0.0),
            'execution': execution,
        }
        exact_key = (symbol, close_timestamp, side)
        date_key = (symbol, close_timestamp[:10], side)
        adj_exact.setdefault(exact_key, []).append(entry)
        adj_date.setdefault(date_key, []).append(entry)
    return adj_exact, adj_date


def _tageskurs_instrument_key(row):
    """Instrument-Identität für die TTAX-Map: conid und Währung.

    Das Aktien-Matching-Symbol liefert für Optionen das Underlying; zwei
    Kontrakte auf denselben Basiswert teilten sonst den Tages-Schlüssel.
    """
    conid = (row.get('conid') or row.get('_conid') or '').strip()
    currency = (row.get('currency') or '').strip()
    if conid:
        return ('conid', conid, currency)
    symbol = (row.get('symbol') or '').strip()
    return ('symbol', symbol, currency) if symbol else None


def _tageskurs_adjustment_match(lot, alias_map=None, by_instrument=False):
    """Schlüssel und Gates eines CLOSED_LOTs für die Anpassungs-Maps."""
    quantity_signed = safe_float(lot.get('quantity'), 0.0)
    symbol = (_tageskurs_instrument_key(lot) if by_instrument else
              _canon_symbol(_stock_symbol_for_matching(lot, alias_map),
                            alias_map))
    close_timestamp = _tageskurs_close_timestamp(lot)
    side = (lot.get('buySell') or '').upper()
    if not side:
        side = 'SELL' if quantity_signed >= 0 else 'BUY'
    return {
        'exact_key': (symbol, close_timestamp, side),
        'date_key': (symbol, close_timestamp[:10], side),
        'quantity': abs(quantity_signed),
        'category': lot.get('assetCategory') or '',
        'currency': (lot.get('currency') or '').strip(),
        'fx': safe_float(lot.get('fxRateToBase'), 0.0),
        'execution': (lot.get('closingTransactionID') or '').strip(),
    }


def _tageskurs_execution_counts(trades):
    """Schließende Ausführungen je Instrument, Zeitstempel und Richtung.

    Grundlage des Rückfalls in _tageskurs_closing_trade_key, wenn ein Lot
    keine schließende transactionID trägt (Export ohne Transaction ID).
    Reine Eröffnungen (openCloseIndicator 'O') schließen kein Lot und
    zählen nicht (Codex-Runde 6: ein Short-Verkauf derselben Sekunde ließ
    den eindeutigen Verkauf mehrdeutig erscheinen); ohne Indikator zählt
    die Ausführung vorsichtshalber mit.
    """
    counts = Counter()
    for trade in trades or []:
        indicators = {part.strip().upper() for part in
                      (trade.get('openCloseIndicator') or '').split(';')}
        if indicators == {'O'}:
            continue
        instrument = _tageskurs_instrument_key(trade)
        close_timestamp = _tageskurs_close_timestamp(trade)
        side = (trade.get('buySell') or '').upper()
        if instrument and close_timestamp and side in ('BUY', 'SELL'):
            counts[(instrument, close_timestamp, side)] += 1
    return counts


def _tageskurs_closing_trade_key(lot, topf, execution_counts=None):
    """Schließende Ausführung eines CLOSED_LOTs für die Bruttozuordnung.

    Die Pools führen jede schließende Trade-Zeile als einen Gewinn oder
    Verlust; ein Verkauf schließt aber oft mehrere Lots mit
    unterschiedlichem Vorzeichen (Codex-Befund: Kaufsteuer macht ein Lot
    negativ, der Verkauf bleibt Gewinn). Die Zuordnung läuft deshalb je
    Ausführung über ``closingTransactionID``, das die Extraktion aus der
    XML-Reihenfolge setzt (extract_ibkr_data.closing_transaction_id).
    Instrument, Zeitstempel und Richtung allein reichen nicht: Mehrere
    Ausführungen derselben Sekunde sind in echten Exporten häufig, und
    ihre Summe verwischt die Vorzeichen der einzelnen Pool-Zeilen.
    Ohne das Feld gilt dieser Schlüssel nur, wenn genau eine schließende
    Ausführung dazu passt. Passen mehrere, bleibt jedes Lot für sich unter
    ``(topf, 'unlinked', instrument, zeitstempel, seite, id)``; ob die
    Zuordnung das Ergebnis ändern kann, prüft
    _tageskurs_unlinked_lots_at_risk (Prüffall statt stiller Annahme).
    """
    instrument = _tageskurs_instrument_key(lot)
    closing_transaction = (lot.get('closingTransactionID') or '').strip()
    if instrument and closing_transaction:
        return (topf, instrument, 'execution', closing_transaction)
    close_timestamp = _tageskurs_close_timestamp(lot)
    side = (lot.get('buySell') or '').upper()
    if not side:
        side = 'SELL' if safe_float(lot.get('quantity'), 0.0) >= 0 else 'BUY'
    key = (instrument, close_timestamp, side)
    if not instrument or not close_timestamp:
        return (topf, 'lot', id(lot))
    if execution_counts is not None and execution_counts.get(key, 0) > 1:
        return (topf, 'unlinked') + key + (id(lot),)
    return (topf,) + key


def _tageskurs_unlinked_lots_at_risk(gross_groups, adjusted_keys=(),
                                     tolerance=1e-9):
    """Lots ohne schließende Ausführung, deren Bruttozuordnung offen ist.

    ``gross_groups``: Schlüssel aus _tageskurs_closing_trade_key ->
    [Topf, Ergebnis vor Tageskurs, Tageskurs-Delta]. Lots derselben
    Sekunde, die mehreren Ausführungen zugeordnet sein können, liefern in
    jeder Aufteilung dieselben Gewinn- und Verlustkorrekturen, solange
    alle vor und nach der Korrektur auf derselben Seite liegen (alle
    Gewinn oder alle Verlust). Sonst hängen Zeile 20/22/23 davon ab,
    welches Lot zu welcher Ausführung gehört.
    ``adjusted_keys``: Schlüssel der Lots, die eine Stillhalter- oder
    TTAX-Korrektur einer Trade-Zeile übernommen haben. Ohne Ausführungs-ID
    ist auch diese Verteilung nur angenommen, die Vorzeichen der Lots
    belegen dann nichts (Codex-Runde 7: das erste Lot zog die Steuer des
    zweiten Verkaufs, beide blieben Gewinn, Zeile 20/23 = 20/3 statt
    17/0); solche Gruppen zählen immer. Returns die Anzahl dieser Lots
    (0 = Zuordnung ohne Einfluss).
    """
    adjusted_keys = set(adjusted_keys)
    sets = defaultdict(list)
    for key, (_topf, base, delta) in gross_groups.items():
        if len(key) > 1 and key[1] == 'unlinked':
            sets[key[:5]].append((base, base + delta, key in adjusted_keys))
    at_risk = 0
    for members in sets.values():
        if any(adjusted for _before, _after, adjusted in members):
            at_risk += len(members)
            continue
        gains = all(before >= -tolerance and after >= -tolerance
                    for before, after, _adjusted in members)
        losses = all(before <= tolerance and after <= tolerance
                     for before, after, _adjusted in members)
        if not (gains or losses):
            at_risk += len(members)
    return at_risk


def _consume_tageskurs_entries(entries, remaining, match):
    """Verbraucht Entries quantity-proportional; Returns (Betrag, Rest)."""
    adjustment = 0.0
    category = match['category']
    currency = match.get('currency', '')
    execution = match.get('execution', '')
    lot_fx = match['fx']
    for entry in entries:
        if remaining <= 0:
            break
        available = entry['remaining_shares']
        if available <= 0:
            continue
        if category and entry.get('category') and \
                entry['category'] != category:
            continue
        if currency and entry.get('currency') and \
                entry['currency'] != currency:
            continue
        if execution and entry.get('execution') and \
                entry['execution'] != execution:
            continue
        if lot_fx > 0 and entry.get('fx', 0) > 0 \
                and abs(entry['fx'] - lot_fx) > 1e-9:
            continue
        consumed = min(remaining, available)
        adjustment += consumed * entry['adjustment_per_share_raw']
        entry['remaining_shares'] -= consumed
        remaining -= consumed
    return adjustment, remaining


def _claim_exact_tageskurs_adjustments(lots, adj_exact, alias_map=None,
                                       by_instrument=False):
    """Erster Durchgang: exakte Zeitstempel-Treffer aller Lots.

    Läuft vor jedem Tagesfallback, damit ein Lot ohne eigenen Treffer keine
    Zeile verbraucht, die exakt zu einem später verarbeiteten Lot gehört
    (Codex-Befund: Kaufsteuer des 11-Uhr-Verkaufs landete beim 10-Uhr-Lot,
    Zeile 20/23 hingen von der Lot-Reihenfolge ab). Ein exakter Treffer
    identifiziert die Zeile; deshalb zählen hier auch Lots, die die
    Tageskurs-Schleife später überspringt.
    Returns {id(lot): (Betrag, Reststücke)} für
    _consume_tageskurs_pnl_adjustment(exact_claims=...).
    """
    claims = {}
    for lot in lots:
        match = _tageskurs_adjustment_match(lot, alias_map, by_instrument)
        if match['quantity'] <= 0:
            continue
        claims[id(lot)] = _consume_tageskurs_entries(
            adj_exact.get(match['exact_key'], []), match['quantity'], match)
    return claims


def _consume_tageskurs_pnl_adjustment(lot, adj_exact, adj_date,
                                      alias_map=None, by_instrument=False,
                                      exact_claims=None):
    """Konsumiert die Stillhalter-Korrektur eines CLOSED_LOTs quantity-proportional.

    Exakter Timestamp zuerst; Same-Day-Fallback nur fuer den Rest (IBKR
    konsolidiert mehrere Executions in groessere Lots). Mutiert die
    remaining_shares der geteilten Entry-Objekte in beiden Maps. Mit
    ``exact_claims`` (_claim_exact_tageskurs_adjustments) ist der exakte
    Durchgang für alle Lots schon gelaufen; hier folgt nur der Fallback.
    Entries anderer Asset-Kategorie oder Waehrung zaehlen nie (Options- und
    Aktienzeilen teilen das Underlying-Symbol, ein EUR- und ein USD-Listing
    derselben Aktie den Alias), ebenso Entries einer anderen Ausfuehrung,
    wenn Lot (closingTransactionID) und Zeile sie kennen: Mehrere
    Ausfuehrungen derselben Sekunde teilen den Zeitstempel, die
    Bruttozuordnung laeuft aber je Ausfuehrung. Beide Durchgaenge nehmen nur Zeilen mit
    dem Kurs des Lots (Lot-fxRateToBase = Kurs der schliessenden Zeile):
    Seit der Buchungskurs-Korrektur (#99) wirkt der Betrag auf das
    Nettoergebnis, und eine BookTrade-Zeile (Buchung am Folgetag) darf ihre
    Stillhalter-Korrektur nicht an ein ExchTrade-Lot desselben Tages oder
    derselben Sekunde verlieren. ``by_instrument`` schluesselt wie die
    TTAX-Map nach conid und Waehrung.
    Returns den Roh-Korrekturbetrag fuer diesen Lot.
    """
    match = _tageskurs_adjustment_match(lot, alias_map, by_instrument)
    if match['quantity'] <= 0:
        return 0.0
    if exact_claims is not None and id(lot) in exact_claims:
        adjustment, remaining = exact_claims.pop(id(lot))
    else:
        adjustment, remaining = _consume_tageskurs_entries(
            adj_exact.get(match['exact_key'], []), match['quantity'], match)
    if remaining > 0:
        fallback, remaining = _consume_tageskurs_entries(
            adj_date.get(match['date_key'], []), remaining, match)
        adjustment += fallback
    return adjustment


def _run_zufluss_fifo(series_events, tax_year, on_prior_close, on_current_open,
                       on_consume=None, on_prior_open=None,
                       on_transfer_close=None, on_transfer_open=None,
                       on_transfer_out=None):
    """FIFO ueber die vollstaendige Series-Historie bis zum Steuerjahresende.

    Aktuelle Rueckkaeufe verbrauchen zuerst noch offene Vorjahres-Sells; so
    werden aktuelle Sells nicht faelschlich als geschlossen behandelt und
    Vorjahrespraemien nur fuer tatsaechlich im Steuerjahr geschlossene Lots
    korrigiert. OPT-Serien mit conid laufen ueber diese stabile IBKR-Identitaet.
    Bei durch Splits geaenderten Terms wird nach FIFO-Kostenbasis statt nach
    Kontraktzahl konsumiert (z.B. 1x P88 -> 2x P44). Ohne conid bleibt die
    bisherige OCC-Familie mit Exact-Key-Prioritaet aktiv.

    Event-Klassifikation innerhalb der Loop:
      - ExchTrade SELL mit eröffnendem Anteil (openCloseIndicator O bzw.
        der eröffnende Teil von C;O) → neuer offener Lot
      - steuerwirksame Schliessung (_option_buy_close_is_realized: Buyback
        laut openCloseIndicator, auch mit Ergebnis 0, ODER BookTrade-Verfall);
        konsumiert Vorjahres-Lots im Steuerjahr via
        on_prior_close(key, sell_trade, qty)
      - BookTrade-BUY mit PnL ≈ 0 (Assignment) → konsumiert Lots OHNE
        on_prior_close (Cross-Year-Praemie erfasst
        _build_stillhalter_details_for_assignment separat, sonst
        Doppelkorrektur)
    Lots, die am Jahresende offen bleiben und im Steuerjahr verkauft wurden,
    melden on_current_open(key, sell_trade, remaining_qty) (Zufluss, §11 EStG).
    on_prior_open meldet Restbestände aus Vorjahren nur zum Bestandsabgleich.

    Eingehende Short-Überträge (``_transfer_in``) eröffnen einen Lot, dessen
    Prämie beim abgebenden Konto zugeflossen ist, gleich in welchem Jahr.
    Erst nach dem Übertrag kann ihn eine Schließung verbrauchen. Eine
    steuerwirksame Schließung im Steuerjahr meldet on_transfer_close, ein am
    Jahresende offener Rest on_transfer_open; nie Zufluss in diesem Konto.
    on_transfer_close erhält zusätzlich die schließende Ausführung.
    Ein abgehender Übertrag (``_transfer_out``) verbraucht Lots ohne
    Ergebnis. War der Verkauf im Steuerjahr, meldet on_transfer_out den
    Zufluss, der sonst erst am Jahresende über on_current_open käme
    (mit dem abgehenden Übertrag als viertem Argument).

    Effekte laufen ueber die Callbacks. on_consume erhaelt fuer jeden FIFO-
    Verbrauch (SELL, Close, alte und neue Kontraktmenge, Exact-Key-Flag);
    damit kann der Assignment-Pfad dieselbe Split-Zuordnung wiederverwenden.
    Rueckgabewert
    ist occ_rename_matches (Transparenz-Tracking fuer OCC-Umbenennungen und
    conid-basierte Split-Zuordnungen in Konsole/GUI).
    """
    event_groups = defaultdict(list)
    for key, events in series_events.items():
        for event in events:
            event_groups[_option_match_identity(event)].append((key, event))

    occ_rename_matches = []
    epsilon = 0.0000001

    for identity, events in event_groups.items():
        conid_group = identity[0] == 'CONID'
        open_lots = []
        for k, ev in sorted(events, key=lambda pair: _option_sort_key(pair[1])):
            ev_date = parse_date(ev.get('reportDate') or ev.get('dateTime') or ev.get('tradeDate'))
            if not ev_date:
                continue
            if ev.get('buySell') == 'SELL':
                transfer = ev.get('_transfer_in')
                qty = (abs(safe_float(ev.get('quantity'))) if transfer
                       else _option_sell_open_quantity(ev))
                if qty > 0:
                    basis = (abs(safe_float(ev.get('cost'))) if transfer
                             else _option_sell_open_basis(ev, qty))
                    open_lots.append({
                        'trade': ev,
                        'remaining': qty,
                        'original_quantity': qty,
                        'remaining_basis': basis,
                        'original_basis': basis,
                        'key': k,
                        'transfer': transfer,
                    })
                continue

            close_qty = _option_buy_close_quantity(ev)
            if close_qty <= 0:
                continue
            is_buy_close = _option_buy_close_is_realized(ev)
            remaining_close = close_qty
            close_basis = abs(safe_float(ev.get('cost')))
            remaining_close_basis = close_basis
            passes = (None,) if conid_group else (True, False)

            for exact_pass in passes:
                for lot in open_lots:
                    if remaining_close <= epsilon:
                        break
                    if lot['remaining'] <= epsilon:
                        continue
                    exact_match = lot['key'] == k
                    if exact_pass is not None and exact_match != exact_pass:
                        continue
                    if conid_group and not exact_match \
                            and not _option_split_terms_compatible(lot['trade'], ev):
                        continue
                    # Eine rekonstruierte Eröffnung gehört zu ihrer belegten
                    # Schließung im Steuerjahr, nie zu einer früheren und nie
                    # zu einem abgehenden Übertrag.
                    if (lot['trade'].get('_open_rate_eur')
                            and (ev_date.year < tax_year or ev.get('_transfer_out'))):
                        continue
                    # Ein übertragener Short liegt erst ab dem Übertrag hier.
                    if (lot['transfer'] and _option_sort_key(ev)
                            < lot['transfer']['available_from']):
                        continue

                    # Ein reiner Tickerwechsel derselben Options-conid hat
                    # unveraenderte Mengen-/Multiplier-Terme und wird normal
                    # nach Kontraktzahl konsumiert. Nur echte Contract-
                    # Adjustments/Splits brauchen den kostenbasierten Ratio-
                    # Match.
                    basis_match = (
                        conid_group
                        and not exact_match
                        and not _option_contract_terms_equal(
                            lot['trade'], ev)
                    )
                    if basis_match:
                        if (lot['remaining_basis'] <= epsilon
                                or remaining_close_basis <= epsilon):
                            continue
                        take_basis = min(lot['remaining_basis'], remaining_close_basis)
                        take_fraction = (
                            take_basis / lot['original_basis']
                            if lot['original_basis'] > epsilon else 0.0
                        )
                        take = lot['original_quantity'] * take_fraction
                        close_take = remaining_close * (
                            take_basis / remaining_close_basis
                        )
                        lot['remaining_basis'] -= take_basis
                        remaining_close_basis -= take_basis
                    else:
                        take = min(lot['remaining'], remaining_close)
                        close_take = take
                        if lot['original_quantity'] > epsilon:
                            lot['remaining_basis'] = max(
                                0.0,
                                lot['remaining_basis']
                                - lot['original_basis']
                                * take / lot['original_quantity'],
                            )
                        if close_qty > epsilon:
                            remaining_close_basis = max(
                                0.0,
                                remaining_close_basis
                                - close_basis * close_take / close_qty,
                            )

                    sell_date = parse_date(lot['trade'].get('reportDate') or lot['trade'].get('dateTime') or lot['trade'].get('tradeDate'))
                    if on_consume is not None:
                        on_consume(
                            lot['trade'], ev, take, close_take, exact_match
                        )
                    if lot['transfer']:
                        # Prämie beim abgebenden Konto zugeflossen, gleich
                        # in welchem Jahr der Verkauf lag.
                        if (is_buy_close and ev_date.year == tax_year
                                and on_transfer_close is not None):
                            on_transfer_close(lot['key'], lot['trade'], take, ev)
                    elif ev.get('_transfer_out'):
                        if (sell_date and sell_date.year == tax_year
                                and on_transfer_out is not None):
                            on_transfer_out(lot['key'], lot['trade'], take, ev)
                    elif is_buy_close and ev_date.year == tax_year and sell_date and sell_date.year < tax_year:
                        on_prior_close(lot['key'], lot['trade'], take)
                    if not exact_match:
                        ratio = close_take / take if take > epsilon else 0.0
                        if conid_group:
                            match_type = (
                                'split'
                                if abs(ratio - 1.0) > epsilon
                                else 'contract_adjustment'
                            )
                        else:
                            match_type = 'occ_rename'
                        occ_rename_matches.append({
                            'match_type': match_type,
                            'conid': identity[3] if conid_group else '',
                            'sell_symbol': lot['trade'].get('symbol', ''),
                            'sell_underlying': lot['key'][1],
                            'sell_date': str(sell_date) if sell_date else '',
                            'sell_strike': lot['key'][2],
                            'close_symbol': ev.get('symbol', ''),
                            'close_underlying': k[1],
                            'close_date': str(ev_date),
                            'close_strike': k[2],
                            'strike': k[2],
                            'expiry': k[3],
                            'putCall': k[4],
                            'quantity': take,
                            'close_quantity': close_take,
                            'ratio': ratio,
                        })
                    lot['remaining'] -= take
                    remaining_close -= close_take
                if remaining_close <= epsilon:
                    break

        for lot in open_lots:
            if lot['remaining'] <= epsilon:
                continue
            if lot['transfer']:
                if on_transfer_open is not None:
                    on_transfer_open(lot['key'], lot['trade'], lot['remaining'])
                continue
            sell_date = parse_date(lot['trade'].get('reportDate') or lot['trade'].get('dateTime') or lot['trade'].get('tradeDate'))
            if sell_date and sell_date.year == tax_year:
                on_current_open(lot['key'], lot['trade'], lot['remaining'])
            elif sell_date and sell_date.year < tax_year and on_prior_open:
                on_prior_open(lot['key'], lot['trade'], lot['remaining'])

    return occ_rename_matches


def _collect_assignment_fifo_matches(trades, tax_year, include_prior=False):
    """Ermittelt splitfaehige FIFO-Slices fuer Andienungen bis zum Steuerjahr.

    Der Zufluss-FIFO kennt bereits Buybacks, Verfaelle und fruehere
    Andienungen. Durch Wiederverwendung desselben Konsum-States kann eine
    Andienung nach Kapitalmassnahme nicht dieselben Original-SELLs erneut
    beanspruchen. Rueckgabe:
      - {id(assignment_row): [{sell, sell_quantity, assignment_quantity}]}
      - Set der conid-Identitaeten, deren Terms sich im Verlauf geaendert haben.
    """
    series_events, _ = _collect_option_series_events(trades, tax_year)
    keys_by_identity = defaultdict(set)
    for key, events in series_events.items():
        for event in events:
            keys_by_identity[_option_match_identity(event)].add(key)
    adjusted_identities = {
        identity for identity, keys in keys_by_identity.items()
        if identity[0] == 'CONID' and len(keys) > 1
    }

    assignment_matches = defaultdict(list)

    def _record_assignment_consume(sell, close, sell_qty, assignment_qty,
                                   exact_match):
        close_date = parse_date(
            close.get('reportDate')
            or close.get('dateTime')
            or close.get('tradeDate')
        )
        is_assignment = (
            close.get('transactionType') == 'BookTrade'
            and close.get('buySell') == 'BUY'
            and abs(safe_float(close.get('fifoPnlRealized'))) < 0.01
            and close_date is not None
            and (close_date.year <= tax_year if include_prior
                 else close_date.year == tax_year)
        )
        if not is_assignment:
            return
        assignment_matches[id(close)].append({
            'sell': sell,
            'sell_quantity': sell_qty,
            'assignment_quantity': assignment_qty,
            'exact_match': exact_match,
        })

    _run_zufluss_fifo(
        series_events,
        tax_year,
        on_prior_close=lambda _key, _sell, _qty: None,
        on_current_open=lambda _key, _sell, _qty: None,
        on_consume=_record_assignment_consume,
    )
    return dict(assignment_matches), adjusted_identities


def _future_assignment_values_close(actual, expected):
    """Enge Rundungstoleranz fuer unabhaengige Future-Basisbelege."""
    tolerance = max(0.05, abs(expected) * 0.0001)
    return abs(actual - expected) <= tolerance


def _future_assignment_row_matches(left, right, *, option_to_future=False):
    """Striktes FUT-Identity-Matching ohne Aktien-Symbolheuristiken."""
    left_account = (left.get('accountId') or '').strip()
    right_account = (right.get('accountId') or '').strip()
    if (not left_account or not right_account
            or left_account != right_account):
        return False
    left_currency = (left.get('currency') or '').strip()
    right_currency = (right.get('currency') or '').strip()
    if (not left_currency or not right_currency
            or left_currency != right_currency):
        return False

    if option_to_future:
        left_conid = str(left.get('underlyingConid') or '').strip()
        left_symbol = (left.get('underlyingSymbol') or '').strip()
    else:
        left_conid = str(left.get('conid') or '').strip()
        left_symbol = (left.get('symbol') or '').strip()
    right_conid = str(right.get('conid') or '').strip()
    right_symbol = (right.get('symbol') or '').strip()
    if left_conid and right_conid:
        return left_conid == right_conid
    return bool(left_symbol and right_symbol and left_symbol == right_symbol)


def _future_delivery_lot_transaction_matches(future, lot):
    """Nutzt IBKRs Opening-Transaktions-ID, wenn beide Seiten sie liefern."""
    future_transaction_id = str(
        future.get('transactionID') or '').strip()
    lot_opening_transaction_id = str(
        lot.get('origTransactionID') or lot.get('transactionID') or '').strip()
    return (
        not future_transaction_id
        or not lot_opening_transaction_id
        or future_transaction_id == lot_opening_transaction_id
    )


def _future_assignment_review(assignment, reason, amount_raw=0.0,
                              quantity=0.0, future=None):
    future = future or {}
    return {
        'underlying': (
            future.get('symbol')
            or assignment.get('underlyingSymbol')
            or assignment.get('symbol')
            or ''
        ),
        'leftover_shares': quantity,
        'leftover_raw': amount_raw,
        'reason': reason,
        'asset_category': assignment.get('assetCategory', ''),
        'assignment_date': normalize_ibkr_datetime(
            assignment.get('dateTime')
            or assignment.get('tradeDate')
            or assignment.get('reportDate')
            or ''
        ),
    }


# Nutzerlesbare Erklaerungen der Prueffall-Codes aus dem Stillhalter-Apply
# (Aktien) und dem FUT-Resolver. Single Source fuer GUI (Rechenwege) und
# Textbericht; unbekannte Codes fallen auf den Rohcode zurueck.
STILLHALTER_REVIEW_REASON_LABELS = {
    'put_cover_uncorrected': (
        'Put-Andienung deckt einen Aktien-Short: Die Prämie lässt '
        'sich nicht aus dem Ergebnis der Eindeckung herausrechnen, bitte von '
        'Hand prüfen'),
    'prior_call_short_uncorrected': (
        'Short aus einer Call-Andienung eines Vorjahres: Die Prämie lässt '
        'sich nicht aus dem Ergebnis der Eindeckung herausrechnen, bitte von '
        'Hand prüfen'),
    'long_put_exercise_pnl_mismatch': (
        'Long-Put-Ausübung erkannt, aber der Cover-PnL des Aktien-Shorts '
        'trägt die Prämie nicht; Korrektur verweigert'),
    'future_assignment_history_missing': (
        'Vorjahres-Andienung ohne Optionsverkauf in der Historie: Prämie '
        'nicht belegbar, Future-Ergebnis bleibt unkorrigiert'),
    'future_assignment_terms_missing': (
        'Kontraktdaten der Andienung (Multiplikator oder Zeitstempel) fehlen'),
    'future_assignment_partial_short_match': (
        'Nur ein Teil der angedienten Kontrakte lässt sich einem '
        'Optionsverkauf zuordnen'),
    'future_assignment_premium_evidence_mismatch': (
        'Prämie laut Optionsverkauf passt nicht zur Kostenbasis der '
        'Andienungszeile'),
    'future_assignment_delivery_missing_or_ambiguous': (
        'Keine eindeutige Future-Lieferung zum Andienungszeitpunkt gefunden'),
    'future_assignment_direct_close_mismatch': (
        'Sofortiger Future-Close trägt die Prämie nicht in erwarteter Höhe'),
    'future_assignment_mixed_open_close': (
        'Future-Lieferung ist weder als Eröffnung noch als Schließung '
        'gekennzeichnet'),
    'future_assignment_delivery_terms_missing': (
        'Lieferpreis oder Multiplikator des gelieferten Futures fehlen'),
    'future_assignment_lot_basis_mismatch': (
        'Kostenbasis des geschlossenen Future-Lots enthält die Prämie nicht '
        'in erwarteter Höhe'),
    'future_assignment_close_missing_or_ambiguous': (
        'Kein eindeutiger Future-Close zum Schlusszeitpunkt des Lots'),
    'future_assignment_close_unproven': (
        'Future im Steuerjahr geschlossen, aber ohne CLOSED_LOT-Beleg für '
        'die Andienungsposition'),
    'stock_split_ratio_unknown': (
        'Split zwischen Andienung und Verkauf ohne belegtes Verhältnis: '
        'Stückzahlen nicht vergleichbar, Korrektur nicht angewendet; Betrag '
        '= Prämie der gesamten Andienung als Obergrenze'),
    'put_lot_basis_above_strike': (
        'Aktien-Lot passt zeitlich zur Put-Andienung, seine Kostenbasis liegt '
        'aber über dem Strike (z.B. Split ohne Kapitalmaßnahmen-Daten oder am '
        'selben Tag zugekauft); Korrektur nicht angewendet'),
}


def get_stillhalter_review_reason_label(reason):
    """Erklaerung eines Prueffall-Codes; leerer Code = fehlende Verkaufszeile."""
    if not reason:
        return 'Keine passende Basiswert-Verkaufszeile für die Korrektur'
    return STILLHALTER_REVIEW_REASON_LABELS.get(reason, reason)


_FUTURE_EPSILON = 0.0000001


class _FutureRowView:
    """Vorberechnete Sicht auf eine FUT-Trade- oder CLOSED_LOT-Zeile.

    Zeitstempel, Datum, Multiplikator und Menge werden genau einmal
    normalisiert statt in jeder Matching-Schleife erneut geparst. ``row``
    bleibt die Originalzeile, ``oid`` ihre Identitaet fuer Konsum-Zaehler
    und fuer ``future_assignment_adjustments`` (dort per ``id(trade)``).
    """
    __slots__ = ('row', 'oid', 'ts', 'sort_ts', 'open_ts', 'report_date',
                 'mult', 'qty_abs', 'qty_signed', 'side', 'open_close',
                 'transaction_type')

    def __init__(self, row, kind):
        self.row = row
        self.oid = id(row)
        self.ts = normalize_ibkr_datetime(row.get('dateTime') or '')
        self.sort_ts = normalize_ibkr_datetime(
            row.get('dateTime') or row.get('reportDate') or '')
        self.open_ts = normalize_ibkr_datetime(row.get('openDateTime') or '')
        if kind == 'lot':
            self.report_date = parse_date(
                row.get('reportDate') or row.get('dateTime'))
        else:
            self.report_date = parse_date(
                row.get('reportDate') or row.get('dateTime')
                or row.get('tradeDate'))
        self.mult = safe_float(row.get('multiplier'), 0.0)
        self.qty_signed = safe_float(row.get('quantity'), 0.0)
        self.qty_abs = abs(self.qty_signed)
        self.side = row.get('buySell')
        self.open_close = (row.get('openCloseIndicator') or '').strip()
        self.transaction_type = row.get('transactionType')


class _FutureAssignmentCase:
    """Eine FOP/FSFOP-Andienung mit ihren vorab berechneten Kontraktdaten."""
    __slots__ = ('row', 'matches', 'qty', 'mult', 'ts', 'date', 'put_call',
                 'delivery_side', 'close_side', 'strike', 'commission')

    def __init__(self, row, matches):
        self.row = row
        self.matches = matches
        self.qty = abs(safe_float(row.get('quantity'), 0.0))
        self.mult = safe_float(row.get('multiplier'), 0.0)
        self.ts = normalize_ibkr_datetime(row.get('dateTime') or '')
        self.date = parse_date(
            row.get('reportDate') or row.get('dateTime')
            or row.get('tradeDate'))
        self.put_call = row.get('putCall')
        # Put-Andienung liefert einen Long-Future (BUY), Call einen Short (SELL).
        self.delivery_side = 'BUY' if self.put_call == 'P' else 'SELL'
        self.close_side = 'SELL' if self.delivery_side == 'BUY' else 'BUY'
        self.strike = safe_float(row.get('strike'), 0.0)
        # Andienungsgebuehr (negativ). IBKR rechnet sie in die Future-Basis;
        # steuerlich sind es Anschaffungsnebenkosten des Termingeschaefts.
        self.commission = safe_float(row.get('ibCommission'), 0.0)

    def lot_direction_ok(self, lot):
        return lot.qty_signed > 0 if self.put_call == 'P' else lot.qty_signed < 0


class _FutureAssignmentContext:
    """Zustand des FUT-Resolvers: vorgefilterte Zeilen und Konsum-Zaehler.

    Konsum-Zaehler sind ueber alle Andienungen geteilt, damit zwei
    Andienungen desselben Futures nie denselben Lot- oder Close-Anteil
    doppelt beanspruchen.
    """

    def __init__(self, trades, closed_lots, tax_year):
        self.tax_year = tax_year
        self.fut_trades = [
            _FutureRowView(row, 'trade') for row in trades
            if row.get('assetCategory') == 'FUT'
        ]
        self.fut_lots = [
            _FutureRowView(row, 'lot') for row in (closed_lots or [])
            if row.get('assetCategory') == 'FUT'
        ]
        self.claimed_deliveries = set()
        self.claimed_lot_qty = defaultdict(float)
        self.claimed_target_qty = defaultdict(float)
        self.adjustments = {}
        self.audit_details = []
        self.review_items = []

    def in_tax_year(self, view):
        return bool(view.report_date) and view.report_date.year == self.tax_year

    def review(self, case, reason, amount_raw=0.0, quantity=0.0, future=None):
        self.review_items.append(_future_assignment_review(
            case.row, reason, amount_raw, quantity,
            future.row if future is not None else None))

    def record_adjustment(self, target, correction_raw, cost_raw, case,
                          future, mode, quantity, fee_raw):
        entry = self.adjustments.setdefault(target.oid, {
            'pnl_raw': 0.0,
            'cost_raw': 0.0,
            'details': [],
        })
        detail = {
            'assignment_symbol': case.row.get('symbol', ''),
            'future_symbol': future.row.get('symbol', ''),
            'assignment_date': case.ts,
            'realization_date': target.ts,
            'putCall': case.put_call,
            'quantity': quantity,
            'amount_raw': correction_raw,
            'cost_adjustment_raw': cost_raw,
            # Anteil der Andienungsgebuehr (negativ), der als
            # Anschaffungsnebenkosten im Future-Ergebnis verbleibt.
            'assignment_commission_raw': fee_raw,
            'currency': target.row.get('currency', ''),
            'mode': mode,
            'target_trade_id': (
                target.row.get('transactionID')
                or target.row.get('tradeID') or ''
            ),
        }
        entry['pnl_raw'] += correction_raw
        entry['cost_raw'] += cost_raw
        entry['details'].append(detail)
        self.audit_details.append(detail)


def _future_multiplier_matches(left_mult, right_mult):
    return (left_mult > 0 and right_mult > 0
            and abs(left_mult - right_mult) <= _FUTURE_EPSILON)


def _future_delivery_candidates(ctx, case):
    """FUT-BookTrades, die exakt zur Andienung passen (Zeit, Identitaet,
    Menge, Multiplikator, Lieferpreis = Strike)."""
    if (not case.ts or case.mult <= 0 or case.strike <= 0
            or case.qty <= _FUTURE_EPSILON):
        return []
    candidates = []
    for future in ctx.fut_trades:
        if (future.transaction_type != 'BookTrade'
                or future.side != case.delivery_side
                or future.ts != case.ts
                or not _future_assignment_row_matches(
                    case.row, future.row, option_to_future=True)
                or abs(future.qty_abs - case.qty) > _FUTURE_EPSILON):
            continue
        delivery_price = safe_float(future.row.get('tradePrice'), 0.0)
        if (not _future_multiplier_matches(case.mult, future.mult)
                or delivery_price <= 0
                or abs(case.strike - delivery_price)
                > max(_FUTURE_EPSILON, abs(case.strike) * 0.0000001)):
            continue
        candidates.append(future)
    return candidates


def _future_has_current_realization_evidence(ctx, future, case):
    """True, wenn im Steuerjahr ein nicht anderweitig belegter Close existiert."""
    if future.open_close == 'C' and ctx.in_tax_year(future):
        return True

    for lot in ctx.fut_lots:
        if (ctx.in_tax_year(lot)
                and lot.side == case.close_side
                and lot.open_ts == case.ts
                and _future_assignment_row_matches(future.row, lot.row)
                and _future_delivery_lot_transaction_matches(
                    future.row, lot.row)):
            return True

    for target in ctx.fut_trades:
        if (not ctx.in_tax_year(target)
                or target.side != case.close_side
                or target.open_close != 'C'
                or target.ts <= case.ts
                or not _future_assignment_row_matches(future.row, target.row)
                or not _future_multiplier_matches(target.mult, future.mult)
                or target.qty_abs <= _FUTURE_EPSILON):
            continue
        # Ein exaktes CLOSED_LOT mit anderem Open-Timestamp belegt, dass
        # diese Close-Row einen anderen Future-Lot realisiert hat. Nur ein
        # darueber hinausgehender Anteil bleibt fuer die Assignment-
        # Position ungeklaert.
        explained_qty = 0.0
        for lot in ctx.fut_lots:
            if (lot.side != case.close_side
                    or lot.ts != target.ts
                    or lot.open_ts == case.ts
                    or not _future_assignment_row_matches(future.row, lot.row)):
                continue
            explained_qty += lot.qty_abs
        if target.qty_abs - explained_qty > _FUTURE_EPSILON:
            return True
    return False


def _future_assignment_has_current_lot_evidence(ctx, case):
    """Erkennt aktuelle FUT-Lots auch bei fehlender Delivery-Trade-Row."""
    for lot in ctx.fut_lots:
        if (ctx.in_tax_year(lot)
                and lot.side == case.close_side
                and case.lot_direction_ok(lot)
                and lot.open_ts == case.ts
                and _future_assignment_row_matches(
                    case.row, lot.row, option_to_future=True)
                and _future_multiplier_matches(case.mult, lot.mult)):
            return True
    return False


def _future_unproven_current_realization_qty(ctx, future, case):
    """Menge aktueller Closes ohne bereits zugeordneten Lot-Beleg."""
    unresolved_qty = 0.0
    for target in ctx.fut_trades:
        available_target_qty = max(
            0.0, target.qty_abs - ctx.claimed_target_qty[target.oid])
        if (not ctx.in_tax_year(target)
                or target.side != case.close_side
                or target.open_close != 'C'
                or target.ts <= case.ts
                or not _future_assignment_row_matches(future.row, target.row)
                or not _future_multiplier_matches(target.mult, future.mult)
                or available_target_qty <= _FUTURE_EPSILON):
            continue

        explained_qty = 0.0
        for lot in ctx.fut_lots:
            if (lot.side != case.close_side
                    or lot.ts != target.ts
                    or not _future_assignment_row_matches(future.row, lot.row)
                    or not _future_multiplier_matches(lot.mult, future.mult)):
                continue
            lot_qty = lot.qty_abs
            if lot.open_ts == case.ts:
                if not _future_delivery_lot_transaction_matches(
                        future.row, lot.row):
                    continue
                lot_qty = max(0.0, lot_qty - ctx.claimed_lot_qty[lot.oid])
            explained_qty += lot_qty
        unresolved_qty += max(0.0, available_target_qty - explained_qty)
    return unresolved_qty


def _future_delivery_lots(ctx, future, case):
    """CLOSED_LOTs des gelieferten Futures, chronologisch nach Close."""
    lots = []
    for lot in ctx.fut_lots:
        if (not ctx.in_tax_year(lot)
                or lot.open_ts != case.ts
                or lot.side != case.close_side
                or not case.lot_direction_ok(lot)
                or not _future_assignment_row_matches(future.row, lot.row)
                or not _future_delivery_lot_transaction_matches(
                    future.row, lot.row)
                or not _future_multiplier_matches(lot.mult, future.mult)):
            continue
        lots.append(lot)
    lots.sort(key=lambda lot: lot.sort_ts)
    return lots


def _future_close_targets(ctx, future, case, lot, lot_qty, lot_cost):
    """Trade-Rows, die den Lot-Close tragen; bei Mehrdeutigkeit entscheidet
    die exakte Kostenbasis."""
    targets = []
    for target in ctx.fut_trades:
        if (not ctx.in_tax_year(target)
                or target.side != case.close_side
                or target.ts != lot.sort_ts
                or not _future_assignment_row_matches(future.row, target.row)
                or not _future_multiplier_matches(target.mult, future.mult)
                or (target.qty_abs - ctx.claimed_target_qty[target.oid]
                    + _FUTURE_EPSILON) < lot_qty):
            continue
        targets.append(target)
    if len(targets) > 1:
        cost_targets = [
            target for target in targets
            if _future_assignment_values_close(
                abs(safe_float(target.row.get('cost'), 0.0)), lot_cost)
        ]
        if len(cost_targets) == 1:
            targets = cost_targets
    return targets


def _resolve_future_direct_close(ctx, case, future, expected_raw):
    """Andienung schliesst eine bestehende Future-Position sofort."""
    if not ctx.in_tax_year(future):
        return
    broker_pnl = safe_float(future.row.get('fifoPnlRealized'), 0.0)
    cash_pnl = (
        safe_float(future.row.get('cost'), 0.0)
        + safe_float(future.row.get('proceeds'), 0.0)
        + safe_float(future.row.get('ibCommission'), 0.0)
    )
    observed_raw = broker_pnl - cash_pnl
    if (observed_raw <= 0.01
            or not _future_assignment_values_close(observed_raw, expected_raw)):
        ctx.review(case, 'future_assignment_direct_close_mismatch',
                   expected_raw, case.qty, future)
        return
    # Nur die Netto-Praemie verlaesst das Future-Ergebnis; die
    # Andienungsgebuehr bleibt als Aufwand des Termingeschaefts stehen.
    correction_raw = observed_raw - case.commission
    ctx.record_adjustment(future, correction_raw, 0.0, case, future,
                          'direct_close', case.qty, case.commission)


def _resolve_future_deferred_close(ctx, case, future, expected_raw,
                                   delivery_price):
    """Gelieferter Future wird spaeter geschlossen: Lot-fuer-Lot belegen."""
    remaining_qty = case.qty
    for lot in _future_delivery_lots(ctx, future, case):
        if remaining_qty <= _FUTURE_EPSILON:
            break
        available_qty = max(0.0, lot.qty_abs - ctx.claimed_lot_qty[lot.oid])
        if available_qty <= _FUTURE_EPSILON:
            continue
        lot_qty = min(available_qty, remaining_qty)
        notional = delivery_price * future.mult * lot_qty
        lot_cost = abs(safe_float(lot.row.get('cost'), 0.0))
        if lot_qty < lot.qty_abs and lot.qty_abs > 0:
            lot_cost *= lot_qty / lot.qty_abs
        if case.put_call == 'P':
            observed_raw = notional - lot_cost
        else:
            observed_raw = lot_cost - notional
        expected_slice = expected_raw * lot_qty / case.qty
        if (observed_raw <= 0.01
                or not _future_assignment_values_close(
                    observed_raw, expected_slice)):
            ctx.review(case, 'future_assignment_lot_basis_mismatch',
                       expected_slice, lot_qty, future)
            continue

        targets = _future_close_targets(
            ctx, future, case, lot, lot_qty, lot_cost)
        if len(targets) != 1:
            ctx.review(case, 'future_assignment_close_missing_or_ambiguous',
                       expected_slice, lot_qty, future)
            continue

        target = targets[0]
        ctx.claimed_lot_qty[lot.oid] += lot_qty
        ctx.claimed_target_qty[target.oid] += lot_qty
        remaining_qty -= lot_qty
        # IBKR-Basis = Strike - Netto-Praemie + Andienungsgebuehr. Die
        # Korrektur hebt die Basis auf Strike + Gebuehr: Praemie raus
        # (steht separat als Stillhaltereinkunft), Gebuehr bleibt
        # Anschaffungsnebenkosten des Futures.
        fee_slice = case.commission * lot_qty / case.qty
        correction_raw = observed_raw - fee_slice
        ctx.record_adjustment(target, correction_raw, correction_raw, case,
                              future, 'deferred_close', lot_qty, fee_slice)

    unproven_qty = min(
        remaining_qty,
        _future_unproven_current_realization_qty(ctx, future, case),
    )
    if unproven_qty > _FUTURE_EPSILON:
        ctx.review(case, 'future_assignment_close_unproven',
                   expected_raw * unproven_qty / case.qty, unproven_qty,
                   future)


def _resolve_future_assignment(ctx, case):
    """Evidenzkette einer Andienung pruefen und Korrektur oder Prueffall
    erzeugen. Jede Unsicherheit endet als Prueffall, nie als Korrektur."""
    future_rows = _future_delivery_candidates(ctx, case)
    has_current_realization = (
        any(_future_has_current_realization_evidence(ctx, future, case)
            for future in future_rows)
        or _future_assignment_has_current_lot_evidence(ctx, case)
    )
    is_prior_year = bool(case.date and case.date.year < ctx.tax_year)
    if not case.matches or case.qty <= _FUTURE_EPSILON:
        # Aktuelle fehlende Original-SELLs meldet weiterhin der bestehende
        # stillhalter_unmatched-Pfad. Fuer Vorjahres-Assignments existiert
        # dieser Pfad nicht; ein aktueller FUT-Close darf dort nicht still
        # unkorrigiert bleiben.
        if is_prior_year and has_current_realization:
            ctx.review(case, 'future_assignment_history_missing',
                       quantity=case.qty,
                       future=(future_rows[0] if len(future_rows) == 1
                               else None))
        return

    # Vollstaendig historische FUT-Realisierungen gehoeren weder als
    # Korrektur noch als Evidenzfehler in das aktuelle Steuerjahr. Ein
    # Vorjahres-Assignment bleibt nur relevant, wenn mindestens eine
    # aktuelle Realisierung des gelieferten Futures belegt ist.
    if is_prior_year and not has_current_realization:
        return

    if case.mult <= 0:
        ctx.review(case, 'future_assignment_terms_missing', quantity=case.qty)
        return
    (premium_raw, commission_raw, _fx_weighted, _premium_eur,
     _sells, consumed_qty) = _consume_assignment_fifo_matches(
        case.matches, case.mult or 1.0, raw_only=True)
    if abs(consumed_qty - case.qty) > _FUTURE_EPSILON:
        ctx.review(case, 'future_assignment_partial_short_match',
                   premium_raw + commission_raw, case.qty)
        return

    # expected_raw = Basisreduktion, die IBKR vorgenommen hat: Netto-Praemie
    # abzueglich der Andienungsgebuehr (Gebuehr ist negativ, erhoeht die
    # Basis). Die Evidenzpruefungen vergleichen gegen diesen Wert.
    premium_net_raw = premium_raw + commission_raw
    expected_raw = premium_net_raw + case.commission
    assignment_cost = abs(safe_float(case.row.get('cost'), 0.0))
    if expected_raw <= 0.01:
        return
    if assignment_cost > 0.01:
        cost_evidence = assignment_cost + case.commission
        if not _future_assignment_values_close(cost_evidence, expected_raw):
            ctx.review(case, 'future_assignment_premium_evidence_mismatch',
                       expected_raw, case.qty)
            return

    if not case.ts:
        ctx.review(case, 'future_assignment_terms_missing',
                   expected_raw, case.qty)
        return
    if (len(future_rows) != 1
            or future_rows[0].oid in ctx.claimed_deliveries):
        ctx.review(case, 'future_assignment_delivery_missing_or_ambiguous',
                   expected_raw, case.qty)
        return
    future = future_rows[0]
    ctx.claimed_deliveries.add(future.oid)

    if future.open_close == 'C':
        _resolve_future_direct_close(ctx, case, future, expected_raw)
        return
    if future.open_close != 'O':
        ctx.review(case, 'future_assignment_mixed_open_close',
                   expected_raw, case.qty, future)
        return

    delivery_price = safe_float(future.row.get('tradePrice'), 0.0)
    if future.mult <= 0 or delivery_price <= 0:
        ctx.review(case, 'future_assignment_delivery_terms_missing',
                   expected_raw, case.qty, future)
        return
    _resolve_future_deferred_close(
        ctx, case, future, expected_raw, delivery_price)


def _collect_future_assignment_adjustments(trades, closed_lots, tax_year):
    """Findet belegte FOP/FSFOP-Praemien in realisierten FUT-PnL-Zeilen.

    Der Aktienpfad ist absichtlich ungeeignet: ein Optionskontrakt liefert
    genau einen Future (nicht ``quantity * multiplier``), und bei einem
    sofortigen Close darf die historische Future-Kostenbasis nicht veraendert
    werden. Deshalb werden nur exakte Option->FUT-BookTrade->Closed-Lot-Ketten
    ueber Timestamp, conid, Waehrung, Menge, Multiplikator und Strike genutzt.

    Steuerlich (BMF 14.05.2025 Rn. 26/33 analog): Die Praemie ist eine
    Stillhaltereinkunft zum Zuflusszeitpunkt (§20 Abs. 1 Nr. 11 EStG); der
    gelieferte Future wird zum Strike angeschafft bzw. veraeussert (§20
    Abs. 2 S. 1 Nr. 3 EStG). IBKR bettet die Praemie in die Future-Basis
    ein; die Korrektur hebt die Basis auf Strike plus Andienungsgebuehr.

    Returns ``(adjustments_by_trade_oid, audit_details, review_items)``.
    """
    assignment_matches, _ = _collect_assignment_fifo_matches(
        trades, tax_year, include_prior=True)
    ctx = _FutureAssignmentContext(trades, closed_lots, tax_year)

    assignments = sorted(
        [
            row for row in trades
            if row.get('assetCategory') in ('FOP', 'FSFOP')
            and row.get('transactionType') == 'BookTrade'
            and row.get('buySell') == 'BUY'
            and row.get('putCall') in ('P', 'C')
            and abs(safe_float(row.get('fifoPnlRealized'))) < 0.01
            and (d := parse_date(
                row.get('reportDate')
                or row.get('dateTime')
                or row.get('tradeDate')
            )) is not None
            and d.year <= tax_year
        ],
        key=_option_sort_key,
    )
    for row in assignments:
        _resolve_future_assignment(
            ctx, _FutureAssignmentCase(row, assignment_matches.get(id(row), [])))

    return ctx.adjustments, ctx.audit_details, ctx.review_items


def _collect_option_assignments(trades, tax_year):
    """Detection der Options-Andienungen (BMF Rn. 26 Call / Rn. 33 Put).

    Kriterien: OPT/FOP/FSFOP + BookTrade + BUY (Schliessen einer Short-
    Position) + putCall gesetzt + fifoPnlRealized ≈ 0 (IBKR bucht die Praemie
    beim Assignment in den Aktien-Trade, nicht in den Options-BookTrade) +
    Report-/Trade-Datum im Steuerjahr. Long-Exercises haben denselben
    BookTrade-BUY, aber die Praemie ist dort Anschaffungskosten — sie werden
    ueber die fehlenden offenen SELLs im Matching neutral behandelt.

    Reine Funktion: liefert die gefilterten Trade-Rows in Original-
    Reihenfolge (Aufrufer sortiert fuer den FIFO-Konsum, Issue #53).
    """
    return [t for t in trades
            if t.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
            and t.get('transactionType') == 'BookTrade'
            and t.get('buySell') == 'BUY'      # closing a short position
            and t.get('putCall') in ('C', 'P')  # both call and put assignments
            and abs(safe_float(t.get('fifoPnlRealized'))) < 0.01
            and (d := parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))) is not None
            and d.year == tax_year]             # only assignments in tax year


def _write_trades_debug_csv(debug_rows, ib_tax_dir):
    """Schreibt trades_debug_eur.csv (Diagnose-Export) in den Daten-Ordner.

    Einziger Datei-Write im Berechnungspfad — bewusst als benannte Schalen-
    Funktion isoliert statt inline in calculate_tax. Achtung: wird VOR den
    Stillhalter-Korrekturen aufgerufen; die Rows werden danach in place
    weiter mutiert, die Datei zeigt den Stand vor der Korrektur.
    Unterstrich-Felder (interne Marker wie _trade_oid) bleiben ausgeschlossen.
    """
    debug_path = os.path.join(ib_tax_dir, 'trades_debug_eur.csv')
    with open(debug_path, 'w', newline='', encoding='utf-8') as f:
        export_fields = [k for k in debug_rows[0].keys() if not k.startswith('_')]
        w = csv.DictWriter(f, fieldnames=export_fields, extrasaction='ignore')
        w.writeheader()
        w.writerows(debug_rows)
    return debug_path


def _dedupe_trades(all_trades):
    """Dedupliziert Trade-Rows.

    Nur eine nichtleere tradeID belegt eine Wiederholung. Ohne ID bleiben
    alle Fills erhalten, auch bei identischen Attributen. Dateiuebergreifende
    Wiederholungen behandelt bereits die Extraktion mit Vorkommenszaehlern.
    Reine Funktion: mutiert nichts, liefert (trades, duplicates_count).
    """
    unique_trades_set = set()
    trades = []
    duplicates_count = 0
    for t in all_trades:
        trade_id = (t.get('tradeID') or '').strip()
        if trade_id and trade_id in unique_trades_set:
            duplicates_count += 1
            continue
        if trade_id:
            unique_trades_set.add(trade_id)
        trades.append(t)
    return trades, duplicates_count


def _dedupe_funds(all_funds):
    """Dedupliziert StmtFunds-Rows.

    Key ist (transactionID, activityDescription) — IBKR buendelt mehrere
    Aktivitaeten (z.B. Borrow Fees + SYEP Interest) unter derselben
    transactionID; nur transactionID wuerde legitime Eintraege verwerfen.
    Ohne transactionID zaehlt die komplette Row als Key. Reine Funktion:
    mutiert nichts, liefert (funds, duplicates_count).
    """
    unique_funds_set = set()
    funds = []
    funds_duplicates = 0
    for f in all_funds:
        tid = f.get('transactionID')
        if tid:
            key = (tid, f.get('activityDescription', ''))
        else:
            key = tuple(f.items())
        if key in unique_funds_set:
            funds_duplicates += 1
            continue
        unique_funds_set.add(key)
        funds.append(f)
    return funds, funds_duplicates


def _normalize_ibkr_timestamp(value):
    """Normalisiert ISO- und kompakte IBKR-Timestamps."""
    return normalize_ibkr_datetime(value or '')


def _trade_value_eur(value_raw, trade, base_currency, usd_to_eur_rates):
    """Rechnet ein Trade-Rohfeld (z.B. ``taxes``) nach EUR um."""
    value = safe_float(value_raw, 0.0)
    if not value:
        return 0.0
    fx_to_base = safe_float(trade.get('fxRateToBase'), 1.0)
    if _source_base_currency(trade, base_currency) == 'EUR':
        return value * fx_to_base
    trade_date = (
        parse_date(trade.get('dateTime'))
        or parse_date(trade.get('tradeDate'))
        or parse_date(trade.get('reportDate'))
    )
    if not usd_to_eur_rates:
        return value * fx_to_base * _usd_to_eur_rate(trade_date, usd_to_eur_rates)
    return value * fx_to_base * get_rate_for_booking(
        trade_date, parse_date(trade.get('reportDate')), usd_to_eur_rates)


def _stmtfund_value_eur(row, base_currency, usd_to_eur_rates):
    """Rechnet eine StmtFunds-BaseCurrency-Zeile wie der Funds-Loop um."""
    amount_raw = safe_float(row.get('amount'), 0.0)
    if base_currency == 'EUR':
        return amount_raw
    date = parse_date(row.get('date')) or parse_date(row.get('reportDate'))
    rate_eur = get_rate_for_booking(
        date, parse_date(row.get('reportDate')), usd_to_eur_rates)
    currency = row.get('currency')
    if currency == 'EUR':
        return amount_raw
    if currency == 'USD':
        return amount_raw * rate_eur
    return (
        amount_raw
        * safe_float(row.get('fxRateToBase'), 1.0)
        * rate_eur
    )


def _count_closing_trades(trades, tax_year):
    """Schliessende Trades des Steuerjahres, fuer die IBKR CLOSED_LOTs liefert.

    Grundlage der Sichtbarkeit fehlender Lot-Daten (Issue #89, Folgefall:
    Flex Query ohne "Closed Lots"). CASH ist ausgenommen, die FX-Engine
    arbeitet ohne Lots.
    """
    count = 0
    for trade in trades:
        category = (trade.get('assetCategory') or '').strip()
        if category in KNOWN_UNROUTED_ASSET_CATEGORIES:
            continue
        report_date = parse_date(
            trade.get('reportDate') or trade.get('dateTime')
            or trade.get('tradeDate'))
        if not report_date or report_date.year != tax_year:
            continue
        is_close = (
            'C' in (trade.get('openCloseIndicator') or '').upper()
            or abs(safe_float(trade.get('fifoPnlRealized'))) > 1e-7
        )
        if is_close:
            count += 1
    return count


def _transaction_tax_trade_candidates(row, trades):
    """Liefert konservative Trade-Kandidaten fuer eine TTAX-Tagesbuchung.

    IBKRs TTAX-``tradeID`` ist im belegten Export eine eigene Daily-Charge-ID
    und stimmt nicht mit ``Trades.tradeID`` ueberein. Direkte IDs werden daher
    zuerst versucht; belastbarer Fallback ist genau ein Trade mit derselben
    conid (sonst ISIN/Symbol), Asset-Kategorie und demselben Handelstag.
    """
    row_ids = {
        str(row.get(field) or '').strip()
        for field in ('tradeID', 'relatedTradeID')
        if str(row.get(field) or '').strip()
    }
    direct = []
    if row_ids:
        for trade in trades:
            trade_ids = {
                str(trade.get(field) or '').strip()
                for field in ('tradeID', 'origTradeID', 'relatedTradeID')
                if str(trade.get(field) or '').strip()
            }
            if row_ids & trade_ids:
                direct.append(trade)
    if len(direct) == 1:
        return direct

    row_date = parse_date(row.get('date')) or parse_date(row.get('reportDate'))
    if not row_date:
        return []
    row_category = (row.get('assetCategory') or '').strip()
    row_conid = str(row.get('conid') or '').strip()
    row_isin = (row.get('isin') or '').strip()
    row_symbol = (row.get('symbol') or '').strip()
    candidates = []
    for trade in trades:
        trade_date = parse_date(
            trade.get('tradeDate') or trade.get('dateTime')
            or trade.get('reportDate')
        )
        if trade_date != row_date:
            continue
        if row_category and trade.get('assetCategory') != row_category:
            continue
        if row_conid:
            identity_match = str(trade.get('conid') or '').strip() == row_conid
        elif row_isin:
            identity_match = (trade.get('isin') or '').strip() == row_isin
        else:
            identity_match = bool(
                row_symbol and (trade.get('symbol') or '').strip() == row_symbol
            )
        if identity_match:
            candidates.append(trade)
    return candidates


# Nutzerlesbare Labels fuer TTAX-Status und -Prueffallgruende. Single Source
# fuer GUI (Rechenwege, Prueffall-Notice) und Textbericht.
TRANSACTION_TAX_STATUS_LABELS = {
    'applied_to_close': 'Verkaufssteuer im Schluss-Trade berücksichtigt',
    'applied_via_closed_lot': (
        'Kaufsteuer über CLOSED_LOT im realisierten Ergebnis berücksichtigt'),
    'partially_applied': (
        'teilweise realisiert, Rest entfällt auf die offene Position'),
    'deferred_open_position': (
        'Kaufsteuer auf offene Position, wird beim Verkauf berücksichtigt'),
    'historical_close': 'Schluss im Vorjahr, dort zu berücksichtigen',
    'already_in_trade': (
        'bereits in Trade.taxes enthalten, nicht doppelt abgezogen'),
    'unmatched': 'nicht automatisch zuordenbar (Prüffall)',
}

TRANSACTION_TAX_REASON_LABELS = {
    'kein_eindeutiger_trade': (
        'kein Trade mit gleicher Kontraktnummer am Buchungstag'),
    'mehrere_trades_am_selben_tag': (
        'mehrere Trades am selben Tag ohne konsistentes Tagesaggregat '
        '(Richtung, Eröffnung/Schluss oder Stückzahl weichen ab)'),
    'tagesaggregat_menge_abweichend': (
        'Stückzahl im Buchungstext passt nicht zur Summe der Fills '
        'desselben Tages'),
    'steuerroute_nicht_automatisierbar': (
        'Instrument mit eigenem Rechenweg (Anlage SO)'),
    'trade_taxes_weicht_ab': (
        'Trade.taxes enthält einen abweichenden Steuerbetrag'),
    'schluss_ausserhalb_steuerjahr': (
        'Schluss-Trade liegt außerhalb des Steuerjahres'),
    'schluss_ohne_fifo_pnl': 'Schluss-Trade ohne fifoPnlRealized',
    'trade_nicht_oeffnung_oder_schluss': (
        'Trade ist weder als Eröffnung noch als Schluss gekennzeichnet'),
    'short_option_eroeffnung': (
        'Stillhalter-Eröffnung: Zufluss im Eröffnungsjahr (§11 EStG), '
        'manuell zuordnen'),
    'eroeffnungsmenge_fehlt': 'Eröffnungsmenge fehlt',
    'closed_lot_nicht_eindeutig': (
        'CLOSED_LOT lässt sich keinem eindeutigen Schluss-Trade zuordnen'),
    'closed_lot_abdeckung_unvollstaendig': (
        'Verkauf im Steuerjahr ohne vollständigen CLOSED_LOT-Beleg; die '
        'offene Restmenge ist nicht belegbar'),
    'closed_lot_sektion_fehlt': (
        'Verkauf im Steuerjahr, aber keine CLOSED_LOT-Zeilen im Export; in '
        'der Flex Query unter Trades bei Levels of Detail zusätzlich '
        'Closed Lots aktivieren'),
}


def get_transaction_tax_status_label(status):
    return TRANSACTION_TAX_STATUS_LABELS.get(status, status or '')


def get_transaction_tax_reason_label(reason):
    return TRANSACTION_TAX_REASON_LABELS.get(reason, reason or '')


def _transaction_tax_lot_opening_id(lot):
    """IBKRs Transaktions-ID der EROEFFNUNG, die ein CLOSED_LOT referenziert."""
    return str(lot.get('origTransactionID') or lot.get('transactionID') or '').strip()


def _transaction_tax_open_lots(open_trade, closed_lots, trade_tx_ids=None):
    """Findet CLOSED_LOTs, die exakt aus dem belasteten Opening stammen.

    Basis ist der Eroeffnungszeitstempel plus conid/Symbol. Liegen mehrere
    Eroeffnungen in derselben Sekunde (Teilausfuehrungen), entscheidet die
    ``transactionID`` des Lots, die bei IBKR auf die eroeffnende Transaktion
    zeigt (Realbeleg: bei zwei Kauf-Fills derselben Sekunde verweist jedes
    Lot auf seinen eigenen Fill): Ein Lot,
    dessen ID zu einem ANDEREN bekannten Trade gehoert, wird ausgeschlossen.
    Lots ohne bekannte ID bleiben beim Zeitstempel-Match (aeltere Exporte,
    synthetische Fixtures). ``trade_tx_ids`` ist die Menge aller
    Trade-``transactionID``s.
    """
    open_timestamp = _normalize_ibkr_timestamp(open_trade.get('dateTime'))
    if not open_timestamp:
        return []
    open_conid = str(open_trade.get('conid') or '').strip()
    open_symbol = (open_trade.get('symbol') or '').strip()
    open_tx = str(open_trade.get('transactionID') or '').strip()
    known_ids = trade_tx_ids or set()
    matches = []
    for lot in closed_lots:
        lot_open = _normalize_ibkr_timestamp(
            lot.get('openDateTime') or lot.get('holdingPeriodDateTime')
        )
        if lot_open != open_timestamp:
            continue
        if open_conid:
            identity_match = str(lot.get('conid') or '').strip() == open_conid
        else:
            identity_match = bool(
                open_symbol and (lot.get('symbol') or '').strip() == open_symbol
            )
        if not identity_match:
            continue
        lot_tx = _transaction_tax_lot_opening_id(lot)
        if lot_tx and open_tx and lot_tx != open_tx and lot_tx in known_ids:
            continue  # belegbar aus einer anderen Eroeffnung derselben Sekunde
        matches.append(lot)
    return matches


def _transaction_tax_lot_close_candidates(lot, trades):
    """Ordnet einen CLOSED_LOT seinem realisierten Schluss-Trade zu."""
    close_timestamp = _normalize_ibkr_timestamp(
        lot.get('dateTime') or lot.get('reportDate')
    )
    lot_conid = str(lot.get('conid') or '').strip()
    lot_symbol = (lot.get('symbol') or '').strip()
    candidates = []
    for trade in trades:
        if _normalize_ibkr_timestamp(trade.get('dateTime')) != close_timestamp:
            continue
        if lot_conid:
            identity_match = str(trade.get('conid') or '').strip() == lot_conid
        else:
            identity_match = bool(
                lot_symbol and (trade.get('symbol') or '').strip() == lot_symbol
            )
        if identity_match:
            candidates.append(trade)
    return candidates


def _transaction_tax_split_close_targets(candidates):
    """Schluss-Trade(s) eines Lots als Liste ``(trade, anteil)``.

    Mehrere Schluss-Fills zur selben Sekunde (Realbeleg: zwei Verkaufs-Fills
    derselben Sekunde) werden mengenproportional aufgeteilt. Das ist
    steuerneutral: gleiches Instrument, gleicher Tag, gleiche Richtung, also
    gleicher Topf und gleiches Jahr; nur die Zeilenzuordnung in den
    Trade-Details ist naeherungsweise. Returns None bei unsicherer
    Konstellation (gemischte Richtungen, kein Schluss, fehlender PnL).
    """
    if not candidates:
        return None
    quantities = []
    sides = set()
    for trade in candidates:
        if trade.get('fifoPnlRealized') in (None, ''):
            return None
        if len(candidates) > 1:
            is_close = (
                (trade.get('openCloseIndicator') or '').upper() == 'C'
                or abs(safe_float(trade.get('fifoPnlRealized'))) > 1e-7
            )
            if not is_close:
                return None
        sides.add((trade.get('buySell') or '').upper())
        quantities.append(abs(safe_float(trade.get('quantity'))))
    if len(candidates) == 1:
        return [(candidates[0], 1.0)]
    if len(sides) != 1:
        return None
    total = sum(quantities)
    if total <= 1e-7:
        return None
    return [(trade, qty / total) for trade, qty in zip(candidates, quantities)]


def _transaction_tax_described_quantity(row):
    """Stueckzahl einer TTAX-Tagesbuchung.

    Primaer das Feld ``tradeQuantity`` der StmtFunds-Zeile (Realbelege:
    "French Daily Trade Charge Tax <Symbol> <Stueckzahl>" traegt die
    Stueckzahl auch im Feld, z.B. "… EL 25" tradeQuantity="25"; die
    italienische Derivatesteuer traegt 0). Fallback ist die Zahl am Ende des
    Buchungstexts. None, wenn beides fehlt oder 0 ist (italienische
    Derivatesteuer auf Optionen, Text endet auf " -").
    """
    field_value = abs(safe_float(row.get('tradeQuantity'), 0.0))
    if field_value > 1e-9:
        return field_value
    text = (row.get('activityDescription') or '').strip()
    if not text:
        return None
    token = text.rsplit(None, 1)[-1].replace(',', '.')
    try:
        value = float(token)
    except ValueError:
        return None
    return value if value > 0 else None


def _transaction_tax_is_daily_charge(row):
    """IBKRs tagesaggregierte Finanztransaktionssteuer ("… Daily Trade
    Charge Tax …", belegt fuer FR und ES). Nur fuer diese Zeilen gilt die
    Nettoregel Kaeufe abzueglich Verkaeufe desselben Tages."""
    return 'daily trade charge' in (
        row.get('activityDescription') or '').strip().lower()


def _transaction_tax_row_key(row):
    """Instrument + Buchungstag einer TTAX-Zeile (fuer 'eine Buchung pro Tag')."""
    identity = next((
        str(row.get(field) or '').strip()
        for field in ('conid', 'isin', 'symbol')
        if str(row.get(field) or '').strip()
    ), '')
    row_date = parse_date(row.get('date')) or parse_date(row.get('reportDate'))
    return identity, str(row_date) if row_date else ''


def _transaction_tax_daily_fills(row, candidates, same_day_rows):
    """Verteilt eine Tages-TTAX auf die Teilausfuehrungen desselben Tages.

    IBKR bucht Finanztransaktionssteuern (FR 0,3 %, seit 01.04.2025 0,4 %;
    ES 0,2 %) als EIN Tagesaggregat pro Instrument; die Stueckzahl steht im
    Feld ``tradeQuantity`` und am Ende des Buchungstexts ("French Daily Trade
    Charge Tax HO 170" = Fills 73 + 97). Verteilt wird pro rata nach
    Transaktionswert:

    * "Daily Trade Charge"-Zeile, Stueckzahl = Kaeufe abzueglich Verkaeufe
      desselben Tages (Nettoerwerb: Art. 235 ter ZD CGI, Ley 5/2020 Art. 5)
      und genau eine TTAX-Zeile fuer Instrument und Tag → auf alle Kauf-Fills
      des Tages ("Spanish Daily Trade Charge Tax BSD2 1" bei drei Kaeufen
      und drei Verkaeufen). Ohne Verkaeufe ist das die Summe der Kaeufe.
    * Stueckzahl belegt genau eine homogene Gruppe (gleiche Richtung, gleiche
      Eroeffnungs-/Schluss-Kennung) und es gibt genau eine TTAX-Zeile fuer
      Instrument und Tag → Tagesaggregat auf die Gruppe.
    * Stueckzahl belegt genau einen einzelnen Fill → Einzelsteuer dieses Fills.
    * Keine Stueckzahl, aber alle Fills homogen und genau eine TTAX-Zeile →
      Tagesaggregat.
    * Alles andere bleibt Prueffall (Grund im zweiten Rueckgabewert).

    Die Verteilung auf die Kauf-Fills ist steuerneutral, solange alle Fills
    im selben Jahr realisiert werden; sie kann nur den Zeitpunkt eines
    offen bleibenden Anteils verschieben. Returns
    ``([(trade, anteil), ...], None, modus)`` mit modus in
    ('net', 'group', 'single') oder ``(None, grund, None)``.
    """
    def quantity(trade):
        return abs(safe_float(trade.get('quantity')))

    def side(trade):
        return (trade.get('buySell') or '').upper()

    described = _transaction_tax_described_quantity(row)
    groups = defaultdict(list)
    for trade in candidates:
        groups[(
            side(trade),
            (trade.get('openCloseIndicator') or '').upper(),
        )].append(trade)

    fills, mode = None, None
    if described is not None:
        buys = [t for t in candidates if side(t) == 'BUY']
        sells = [t for t in candidates if side(t) == 'SELL']
        net_bought = (sum(quantity(t) for t in buys)
                      - sum(quantity(t) for t in sells))
        matching_groups = [
            group for group in groups.values()
            if abs(sum(quantity(t) for t in group) - described) <= 1e-7
        ]
        single_fills = [
            t for t in candidates if abs(quantity(t) - described) <= 1e-7
        ]
        if _transaction_tax_is_daily_charge(row):
            # Erwerbssteuer: Verkaufs-Fills tragen nie die Tages-FTT. Eine
            # Stueckzahl, die nur zu Verkaeufen passt, ist ein Widerspruch.
            matching_groups = [
                group for group in matching_groups if side(group[0]) == 'BUY']
            single_fills = [t for t in single_fills if side(t) == 'BUY']
        if (buys and same_day_rows == 1
                and _transaction_tax_is_daily_charge(row)
                and abs(net_bought - described) <= 1e-7):
            fills = buys
            mode = 'net' if sells else 'group'
        elif len(matching_groups) == 1 and same_day_rows == 1:
            fills, mode = matching_groups[0], 'group'
        elif len(single_fills) == 1:
            fills, mode = single_fills, 'single'
        elif matching_groups or single_fills:
            return None, 'mehrere_trades_am_selben_tag', None
        else:
            return None, 'tagesaggregat_menge_abweichend', None
    elif len(groups) == 1 and same_day_rows == 1:
        fills, mode = list(candidates), 'group'
    else:
        return None, 'mehrere_trades_am_selben_tag', None

    if len(fills) == 1:
        return [(fills[0], 1.0)], None, mode
    weights = [abs(safe_float(t.get('proceeds'))) for t in fills]
    if any(weight <= 1e-9 for weight in weights):
        weights = [quantity(t) for t in fills]
    total = sum(weights)
    if total <= 1e-9:
        return None, 'mehrere_trades_am_selben_tag', None
    return [(t, weight / total) for t, weight in zip(fills, weights)], None, mode


def _transaction_tax_has_uncovered_close(open_trade, trades, closed_lots,
                                         tax_year, trade_tx_ids=None):
    """Fehlende Lots sind bei moeglichen Schliessungen kein offener Bestand.

    Auch Schliessungen anderer Anschaffungen sind erlaubt, sofern ihre Lots
    vollstaendig und eindeutig auf vorhandene Eroeffnungen zurueckfuehren.
    Mehrere Schluss-Fills zur selben Sekunde teilen sich ein Lot
    mengenproportional (``_transaction_tax_split_close_targets``). Ohne diesen
    Nachweis bleibt die TTAX-Zuordnung bewusst ein Prueffall.
    """
    open_date = parse_date(
        open_trade.get('dateTime') or open_trade.get('tradeDate')
        or open_trade.get('reportDate'))
    identity_field = next((field for field in ('conid', 'isin', 'symbol')
                           if str(open_trade.get(field) or '').strip()), None)
    if not open_date or not identity_field:
        return True
    identity = str(open_trade[identity_field]).strip()
    open_timestamp = _normalize_ibkr_timestamp(open_trade.get('dateTime'))
    for close_trade in trades:
        if close_trade is open_trade:
            continue
        if close_trade.get('assetCategory') != open_trade.get('assetCategory'):
            continue
        if str(close_trade.get(identity_field) or '').strip() != identity:
            continue
        if (close_trade.get('openCloseIndicator') or '').upper() != 'C' and (
                abs(safe_float(close_trade.get('fifoPnlRealized'))) < 1e-7):
            continue
        if (open_trade.get('buySell') and close_trade.get('buySell')
                and open_trade['buySell'] == close_trade['buySell']):
            continue
        close_date = parse_date(
            close_trade.get('reportDate') or close_trade.get('dateTime')
            or close_trade.get('tradeDate'))
        if not close_date:
            return True
        if close_date.year > tax_year or close_date < open_date:
            continue
        close_timestamp = _normalize_ibkr_timestamp(
            close_trade.get('dateTime'))
        if (open_timestamp and close_timestamp
                and close_timestamp < open_timestamp):
            continue
        covered_quantity = 0.0
        for lot in closed_lots:
            if not _transaction_tax_lot_close_candidates(lot, [close_trade]):
                continue
            targets = _transaction_tax_split_close_targets(
                _transaction_tax_lot_close_candidates(lot, trades))
            if not targets:
                continue
            close_share = next(
                (share for target, share in targets if target is close_trade),
                0.0)
            if close_share <= 0:
                continue
            openings = [
                candidate for candidate in trades
                if (candidate.get('openCloseIndicator') or '').upper() == 'O'
                and _transaction_tax_open_lots(candidate, [lot], trade_tx_ids)
            ]
            if len(openings) == 1:
                covered_quantity += (
                    abs(safe_float(lot.get('quantity'))) * close_share)
        close_quantity = abs(safe_float(close_trade.get('quantity')))
        if (close_quantity <= 1e-7
                or abs(covered_quantity - close_quantity) > 1e-7):
            return True
    return False


def _transaction_tax_fill_outcome(trade, share, amount_eur, trades,
                                  closed_lots, tax_year, base_currency,
                                  usd_to_eur_rates, eligible_trade,
                                  lot_consumed, trade_tx_ids):
    """Wirkung eines TTAX-Anteils auf genau einen Trade (Fill).

    Wendet NICHTS an: Der Aufrufer uebernimmt alle Fills eines Events
    gemeinsam oder verwirft das Event als Prueffall. ``lot_consumed`` ist der
    geteilte Lot-Konsum aller Fills eines Events (Teilausfuehrungen derselben
    Sekunde duerfen ein Lot nicht doppelt beanspruchen).

    Returns dict: ``reason`` (Prueffall-Code oder None), ``kind`` in
    ('embedded', 'historical_close', 'close', 'open'), EUR-Betraege
    ``applied``/``deferred``/``historical`` (positiv = Kostenreduktion des
    PnL) und ``adjustments`` als Liste ``(close_trade, reduction_eur, source)``.
    """
    epsilon = 0.0000001
    fill_amount_eur = amount_eur * share
    reduction_eur = -fill_amount_eur
    result = {'reason': None, 'kind': None, 'applied': 0.0, 'deferred': 0.0,
              'historical': 0.0, 'adjustments': []}

    if eligible_trade is not None and not eligible_trade(trade):
        result['reason'] = 'steuerroute_nicht_automatisierbar'
        return result

    embedded_eur = _trade_value_eur(
        trade.get('taxes'), trade, base_currency, usd_to_eur_rates)
    if abs(embedded_eur) > epsilon:
        tolerance = max(0.0001, abs(fill_amount_eur) * 0.001)
        if abs(embedded_eur - fill_amount_eur) <= tolerance:
            result['kind'] = 'embedded'
        else:
            result['reason'] = 'trade_taxes_weicht_ab'
        return result

    trade_report_date = (
        parse_date(trade.get('reportDate'))
        or parse_date(trade.get('dateTime'))
        or parse_date(trade.get('tradeDate'))
    )
    pnl_value = trade.get('fifoPnlRealized')
    is_close = (
        (trade.get('openCloseIndicator') or '').upper() == 'C'
        or abs(safe_float(pnl_value, 0.0)) > epsilon
    )
    if is_close:
        if trade_report_date and trade_report_date.year < tax_year:
            result['kind'] = 'historical_close'
            result['historical'] = reduction_eur
            return result
        if not trade_report_date or trade_report_date.year != tax_year:
            result['reason'] = 'schluss_ausserhalb_steuerjahr'
            return result
        if pnl_value in (None, ''):
            result['reason'] = 'schluss_ohne_fifo_pnl'
            return result
        result['kind'] = 'close'
        result['applied'] = reduction_eur
        result['adjustments'].append((trade, reduction_eur, 'closing_trade'))
        return result

    if (trade.get('openCloseIndicator') or '').upper() != 'O':
        result['reason'] = 'trade_nicht_oeffnung_oder_schluss'
        return result

    # Bei einem Optionsverkauf entsteht die Stillhalterpraemie bereits im
    # Eroeffnungsjahr (§11 EStG). Dessen TTAX darf deshalb nicht wie die
    # Anschaffungsnebenkosten einer Long-Position bis zum Close getragen
    # werden. Ohne Eingriff in die separate Zufluss-FIFO bleibt der seltene
    # Fall bewusst manuell statt die Steuer ins falsche Jahr zu verschieben.
    if (
        trade.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
        and (trade.get('buySell') or '').upper() == 'SELL'
    ):
        result['reason'] = 'short_option_eroeffnung'
        return result

    open_quantity = abs(safe_float(trade.get('quantity'), 0.0))
    if open_quantity <= epsilon:
        result['reason'] = 'eroeffnungsmenge_fehlt'
        return result

    result['kind'] = 'open'
    open_lots = sorted(
        _transaction_tax_open_lots(trade, closed_lots, trade_tx_ids),
        key=lambda lot: lot.get('reportDate') or lot.get('dateTime') or '',
    )
    remaining_quantity = open_quantity
    for lot in open_lots:
        lot_total = abs(safe_float(lot.get('quantity'), 0.0))
        available = max(0.0, lot_total - lot_consumed.get(id(lot), 0.0))
        lot_quantity = min(remaining_quantity, available)
        if lot_quantity <= epsilon:
            continue
        lot_report_date = (
            parse_date(lot.get('reportDate'))
            or parse_date(lot.get('dateTime'))
        )
        if not lot_report_date:
            result['reason'] = 'closed_lot_nicht_eindeutig'
            return result
        if lot_report_date.year > tax_year:
            continue  # erst nach dem Steuerjahr geschlossen: bleibt offen
        lot_consumed[id(lot)] = lot_consumed.get(id(lot), 0.0) + lot_quantity
        remaining_quantity -= lot_quantity
        lot_reduction = reduction_eur * lot_quantity / open_quantity
        if lot_report_date.year < tax_year:
            result['historical'] += lot_reduction
            continue
        targets = _transaction_tax_split_close_targets(
            _transaction_tax_lot_close_candidates(lot, trades))
        if not targets:
            result['reason'] = 'closed_lot_nicht_eindeutig'
            return result
        for close_trade, close_share in targets:
            if eligible_trade is not None and not eligible_trade(close_trade):
                result['reason'] = 'closed_lot_nicht_eindeutig'
                return result
            result['adjustments'].append(
                (close_trade, lot_reduction * close_share, 'opening_basis'))
        result['applied'] += lot_reduction

    if (remaining_quantity > epsilon
            and _transaction_tax_has_uncovered_close(
                trade, trades, closed_lots, tax_year, trade_tx_ids)):
        # Ohne jede Lot-Zeile ist die Ursache eine Flex-Query-Konfiguration
        # (Trades ohne "Closed Lots"), nicht ein einzelnes fehlendes Lot.
        result['reason'] = (
            'closed_lot_sektion_fehlt' if not closed_lots
            else 'closed_lot_abdeckung_unvollstaendig')
        return result
    result['deferred'] = reduction_eur * remaining_quantity / open_quantity
    return result


def _transaction_tax_event_status(outcomes, applied_eur, deferred_eur,
                                  historical_eur, epsilon=0.0000001):
    kinds = {outcome['kind'] for outcome in outcomes}
    if kinds == {'embedded'}:
        return 'already_in_trade'
    if abs(applied_eur) > epsilon and abs(deferred_eur) > epsilon:
        return 'partially_applied'
    if abs(applied_eur) > epsilon:
        return 'applied_to_close' if kinds == {'close'} else 'applied_via_closed_lot'
    if abs(deferred_eur) > epsilon:
        return 'deferred_open_position'
    if abs(historical_eur) > epsilon or 'historical_close' in kinds:
        return 'historical_close'
    return 'applied_to_close'


def _collect_transaction_tax_adjustments(
        funds, trades, closed_lots, tax_year, base_currency,
        usd_to_eur_rates, eligible_trade=None):
    """Ermittelt TTAX-Korrekturen ohne unsichere Pauschalzuordnung.

    Returns ``(adjustments, resolved_oids, audit)``. ``adjustments`` ist nach
    ``id(close_trade)`` gruppiert und enthaelt EUR-PnL-Reduktionen. Negative
    TTAX-Cashwerte werden positiv als Kostenreduktion des PnL gefuehrt.

    Ein TTAX-Event wird entweder vollstaendig belegt und angewandt (alle
    Fills, alle Lots) oder komplett als Prueffall gemeldet; Teilanwendungen
    gibt es nicht. Tagesaggregate (FR/ES-Finanztransaktionssteuer) werden
    ueber ``_transaction_tax_daily_fills`` auf die Same-Day-Fills verteilt.
    """
    ttax_rows = [
        row for row in funds
        if (row.get('activityCode') or '').strip().upper() == 'TTAX'
    ]
    adjustments = defaultdict(list)
    resolved_oids = set()
    details = []
    audit = {
        'found_count': len(ttax_rows),
        'applied_count': 0,
        'applied_eur': 0.0,
        'deferred_count': 0,
        'deferred_eur': 0.0,
        'already_in_trade_count': 0,
        'historical_count': 0,
        'distributed_count': 0,
        'net_aggregate_count': 0,
        'unmatched_count': 0,
        'details': details,
    }
    epsilon = 0.0000001
    trade_tx_ids = {
        str(trade.get('transactionID') or '').strip() for trade in trades
    } - {''}
    same_day_rows = Counter(_transaction_tax_row_key(row) for row in ttax_rows)

    def add_unmatched(row, amount_eur, reason, fills=1):
        audit['unmatched_count'] += 1
        details.append({
            'status': 'unmatched',
            'reason': reason,
            'symbol': row.get('symbol', ''),
            'date': row.get('date') or row.get('reportDate') or '',
            'amount_eur': amount_eur,
            'applied_eur': 0.0,
            'deferred_eur': 0.0,
            'fills': fills,
        })

    for row in ttax_rows:
        amount_eur = _stmtfund_value_eur(
            row, base_currency, usd_to_eur_rates)
        candidates = _transaction_tax_trade_candidates(row, trades)
        if not candidates:
            add_unmatched(row, amount_eur, 'kein_eindeutiger_trade')
            continue
        fill_mode = 'single'
        if len(candidates) == 1:
            fills = [(candidates[0], 1.0)]
        else:
            fills, reason, fill_mode = _transaction_tax_daily_fills(
                row, candidates, same_day_rows[_transaction_tax_row_key(row)])
            if fills is None:
                add_unmatched(row, amount_eur, reason, len(candidates))
                continue

        lot_consumed = {}
        outcomes = []
        failure = None
        for trade, share in fills:
            outcome = _transaction_tax_fill_outcome(
                trade, share, amount_eur, trades, closed_lots, tax_year,
                base_currency, usd_to_eur_rates, eligible_trade,
                lot_consumed, trade_tx_ids)
            if outcome['reason']:
                failure = outcome['reason']
                break
            outcomes.append(outcome)
        if failure:
            add_unmatched(row, amount_eur, failure, len(fills))
            continue

        for outcome in outcomes:
            for close_trade, reduction, source in outcome['adjustments']:
                adjustments[id(close_trade)].append({
                    'fund_oid': id(row),
                    'reduction_eur': reduction,
                    'source': source,
                })
        resolved_oids.add(id(row))
        applied_eur = sum(o['applied'] for o in outcomes)
        deferred_eur = sum(o['deferred'] for o in outcomes)
        historical_eur = sum(o['historical'] for o in outcomes)
        kinds = {o['kind'] for o in outcomes}
        if abs(applied_eur) > epsilon:
            audit['applied_count'] += 1
            audit['applied_eur'] += applied_eur
        if abs(deferred_eur) > epsilon:
            audit['deferred_count'] += 1
            audit['deferred_eur'] += deferred_eur
        if abs(historical_eur) > epsilon or 'historical_close' in kinds:
            audit['historical_count'] += 1
        if 'embedded' in kinds:
            audit['already_in_trade_count'] += 1
        if len(fills) > 1:
            audit['distributed_count'] += 1
        if fill_mode == 'net':
            audit['net_aggregate_count'] += 1
        details.append({
            'status': _transaction_tax_event_status(
                outcomes, applied_eur, deferred_eur, historical_eur),
            'symbol': row.get('symbol', ''),
            'date': row.get('date') or row.get('reportDate') or '',
            'amount_eur': amount_eur,
            'applied_eur': applied_eur,
            'deferred_eur': deferred_eur,
            'historical_eur': historical_eur,
            'fills': len(fills),
            # Nettoerwerb des Tages (Kaeufe abzueglich Verkaeufe): Steuer
            # den Kauf-Fills zugeordnet, Verkaufs-Fills bleiben unberuehrt.
            'net_aggregate': fill_mode == 'net',
            'distribution': [
                {
                    'tradeID': trade.get('tradeID', ''),
                    'quantity': abs(safe_float(trade.get('quantity'))),
                    'share': share,
                }
                for trade, share in fills
            ] if len(fills) > 1 else [],
        })

    return dict(adjustments), resolved_oids, audit


def calculate_tax(ib_tax_dir, tax_year=None, fx_csv_path=None, anlage_so_overrides=None,
                  fx_margin_correction_enabled=True,
                  dba_wht_beta_enabled=False,
                  no_invstg_overrides=None):
    # 0. Detect base currency and tax year from account_info.csv
    base_currency = 'EUR'  # default — most IBKR accounts for German tax filers are EUR-based
    account_id = ''
    statement_coverage_from = ''  # unbekannt: Exportbeginn nicht belegt
    statement_end = None
    corporate_actions_section = ''  # unbekannt (direkte Aufrufer, Tests)
    xml_has_fx_data = False
    acct_path = os.path.join(ib_tax_dir, 'account_info.csv')
    if os.path.exists(acct_path):
        acct_rows = load_csv(acct_path)
        if acct_rows:
            base_currency = acct_rows[0].get('currency', 'EUR')
            account_id = acct_rows[0].get('accountId', '')
            statement_coverage_from = acct_rows[0].get(
                'statement_coverage_from', '')
            statement_end = parse_date(acct_rows[0].get('statement_coverage_to'))
            corporate_actions_section = acct_rows[0].get(
                'corporate_actions_section', '')
            fx_count = int(acct_rows[0].get('fx_transactions_count', '-1'))
            xml_has_fx_data = fx_count > 0
            if tax_year is None:
                detected = acct_rows[0].get('tax_year', '')
                if detected:
                    tax_year = int(detected)
    if tax_year is None:
        tax_year = 2025  # fallback
    if base_currency and base_currency not in ('EUR', 'USD'):
        # Die Umrechnung kennt nur EUR- und USD-Konten; jede andere Basis
        # wuerde Betraege still als EUR ausgeben.
        raise FxCurrencyError(
            f"Kontobasiswährung {base_currency} wird nicht unterstützt. Der Rechner "
            "verarbeitet Konten mit Basiswährung EUR oder USD. Bitte den Export "
            "mit einer dieser Basiswährungen erstellen.")
    print(f"Base currency: {base_currency}, Steuerjahr: {tax_year}")

    # 1. Load and Deduplicate Trades
    all_trades = load_csv(os.path.join(ib_tax_dir, 'trades.csv'))
    if not all_trades:
        if not os.path.exists(os.path.join(ib_tax_dir, 'trades.csv')):
            print("Hinweis: Keine trades.csv gefunden — die Flex Query XML enthält keine Trades im gewählten Zeitraum. "
                  "Es werden nur Dividenden, Zinsen und Quellensteuern ausgewertet.")

    trades, duplicates_count = _dedupe_trades(all_trades)
    conversion_rows = load_csv(os.path.join(ib_tax_dir, 'conversion_rates.csv'))
    to_eur = _daily_conversion_rates(conversion_rows, 'EUR', inverse=False)
    to_base = (to_eur if base_currency == 'EUR' else
               _daily_conversion_rates(conversion_rows, base_currency))
    # Rows of a prior-year export with another base quote into that base.
    to_base_by_currency = {base_currency: to_base, 'EUR': to_eur}
    for t in trades:
        if t.get('assetCategory') not in ('OPT', 'FOP', 'FSFOP'):
            continue
        currency = t.get('currency')
        fx = safe_float(t.get('fxRateToBase'))
        if fx <= 0 or not math.isfinite(fx):
            row_base = _source_base_currency(t, base_currency)
            if row_base not in to_base_by_currency:
                to_base_by_currency[row_base] = _daily_conversion_rates(
                    conversion_rows, row_base)
            rate = (1.0 if currency == row_base
                    else to_base_by_currency[row_base].get(
                        (currency, _option_day(t))))
            if rate:
                t['fxRateToBase'] = str(rate)
    print(f"Loaded {len(all_trades)} trade rows. Removed {duplicates_count} duplicates. Unique trades: {len(trades)}")

    # Optionsüberträge zwischen Konten (_option_transfer_events): keine
    # Trades, nur Eröffnungen und Abgänge für Zufluss-FIFO und Vorschau.
    option_transfers = _option_transfer_events(
        load_csv(os.path.join(ib_tax_dir, 'transfers.csv')),
        account_id, base_currency, to_base, tax_year,
        currency_by_conid={t.get('conid'): t.get('currency') for t in trades
                           if t.get('conid') and t.get('currency')},
        account_by_conid={t.get('conid'): t.get('accountId') or '' for t in trades
                          if t.get('conid')},
        conid_by_symbol={t.get('symbol'): t.get('conid') for t in trades
                         if t.get('symbol') and t.get('conid')})
    # CLOSED_LOTs der Optionen: Beleg der fortgeführten Kostenbasis
    # übertragener Shorts bei ihrer Glattstellung (_transfer_close_adjustments)
    # und nicht geladener Eröffnungen (_reconstruct_prior_openings).
    all_option_closed_lots = [
        lot for lot in load_csv(os.path.join(ib_tax_dir, 'closed_lots.csv'))
        if lot.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
    ]
    option_closed_lots = (
        all_option_closed_lots if option_transfers['shorts_in'] else [])

    # Detect extended Flex Query (has tradePrice for accurate Stillhalter premium calc)
    has_trade_price = any(t.get('tradePrice', '') not in ('', '0', None) for t in trades)
    if has_trade_price:
        print("Erweiterte Flex Query erkannt (tradePrice verfügbar).")
    else:
        print("Basis-Flex-Query erkannt (kein tradePrice — Stillhalterprämien nutzen closePrice als Näherung).")

    all_funds = load_csv(os.path.join(ib_tax_dir, 'statement_of_funds.csv'))
    funds, funds_duplicates = _dedupe_funds(all_funds)
    print(f"Loaded {len(all_funds)} fund rows. Removed {funds_duplicates} duplicates. Unique funds: {len(funds)}")
    # Exporte ohne Statement of Funds (extract_ibkr_data.funds_gap): Nur dort
    # stehen Dividenden, Zinsen, Quellensteuer und Transaktionssteuern
    # einzeln. Die Summen aus dem Cash Report (Basiswährung) belegen die
    # Lücke im Prüffall 'funds_section_missing'. Sie werden nicht verrechnet:
    # Ohne Einzelbuchung fehlen Tageskurs, Fondszuordnung und die Trennung
    # von Haben- und Sollzinsen.
    funds_gaps = [
        {
            'account_id': row.get('accountId', ''),
            'from_date': row.get('fromDate', ''),
            'to_date': row.get('toDate', ''),
            'currency': row.get('currency', ''),
            'cash_report': row.get('cash_report', ''),
            **{key: safe_float(row.get(key)) for key in (
                'dividends', 'interest', 'withholding_tax',
                'transaction_tax', 'cfd_charges')},
        }
        for row in load_csv(os.path.join(ib_tax_dir, 'funds_gaps.csv'))
    ]
    if funds_gaps:
        print(f"WARNUNG: {len(funds_gaps)} Export(e) ohne Statement of Funds: "
              "Dividenden, Zinsen und Quellensteuer fehlen im Ergebnis.")
    
    # 2. Build Exchange Rates (USD -> EUR) — only needed for USD-based accounts
    usd_to_eur_rates = {}
    ecb_rates_used = False
    fx_rate_parse_failures = {'funds': 0, 'trades': 0}
    if base_currency == 'USD':
        usd_to_eur_rates, fx_rate_parse_failures = get_exchange_rates(trades, funds)
        ibkr_rate_count = len(usd_to_eur_rates)
        print(f"IBKR-Wechselkurse: {ibkr_rate_count} Tageskurse aus Transaktionsdaten.")
        failed_rows = fx_rate_parse_failures['funds'] + fx_rate_parse_failures['trades']
        if failed_rows:
            print(f"WARNUNG: {failed_rows} EUR-Zeilen mit unparsbarem Kurs/Datum "
                  f"nicht in die Wechselkurs-Map uebernommen "
                  f"(funds: {fx_rate_parse_failures['funds']}, "
                  f"trades: {fx_rate_parse_failures['trades']}). "
                  f"Betroffene Tage nutzen EZB-/Vortageskurse.")

        # EZB-Referenzkurse als Ergänzung/Fallback laden (statisch eingebettet, kein Internet nötig)
        ecb_rates = fetch_ecb_rates(tax_year)
        if ecb_rates:
            # EZB-Kurse nur für Tage einfügen, an denen kein IBKR-Kurs vorliegt
            ecb_filled = 0
            for d, rate in ecb_rates.items():
                if statement_end and d > statement_end:
                    continue
                if d not in usd_to_eur_rates:
                    usd_to_eur_rates[d] = rate
                    ecb_filled += 1
            ecb_rates_used = ecb_filled > 0
            print(f"EZB-Referenzkurse:  {len(ecb_rates)} Tageskurse (statisch/offline), {ecb_filled} Lücken gefüllt.")
        # Include historical rates for openings carried into the tax year,
        # and the previous year-end for bookings on 1 January.
        rate_years = {tax_year, tax_year - 1} | {
            day.year for t in trades
            if (day := parse_date(t.get('tradeDate') or t.get('dateTime')))
            and day.year < tax_year
        } | {
            # Übertragene Optionen und ihre Lots können in Jahren eröffnet
            # sein, aus denen dieses Konto keine Trades hat.
            day.year for t in (option_transfers['shorts_in']
                               + option_transfers['longs_in']
                               + option_closed_lots)
            if (day := parse_date(t.get('openDateTime') or t.get('tradeDate')
                                  or t.get('dateTime')))
            and day.year < tax_year
        }
        for year in rate_years:
            if year != tax_year:
                for day, rate in fetch_ecb_rates(year).items():
                    usd_to_eur_rates.setdefault(day, rate)
            for day, rate in usd_conversion_rates(conversion_rows, year).items():
                if statement_end and day > statement_end:
                    continue
                usd_to_eur_rates.setdefault(day, rate)

        print(f"Wechselkurse gesamt: {len(usd_to_eur_rates)} Tageskurse.")

        if not any(day.year == tax_year for day in usd_to_eur_rates):
            raise FxCurrencyError(
                f"Keine USD/EUR-Wechselkurse verfügbar für Steuerjahr {tax_year}. "
                "Bitte in der Flex Query unter General Configuration „Include "
                "Currency Rates?“ auf Yes stellen und neu exportieren."
            )
    else:
        # A USD-base prior-year export (account switched to EUR) quotes its
        # rows to USD: same USD/EUR sources and priority as in that year
        # (its EUR trades, then ECB, then ConversionRates), for those years
        # only. Its StmtFunds are not merged. Without any rate, only a row
        # that needs one fails (_usd_to_eur_rate).
        usd_history_rows = [t for t in trades
                            if _source_base_currency(t, base_currency) == 'USD']
        usd_history_years = {
            day.year for t in usd_history_rows
            if (day := parse_date(t.get('tradeDate') or t.get('dateTime')
                                  or t.get('reportDate')))}
        if usd_history_rows:
            usd_to_eur_rates, _ = get_exchange_rates(usd_history_rows, [])
        for year in sorted(usd_history_years | {y - 1 for y in usd_history_years}):
            for day, rate in fetch_ecb_rates(year).items():
                if day not in usd_to_eur_rates:
                    usd_to_eur_rates[day] = rate
                    ecb_rates_used = True
            for day, rate in usd_conversion_rates(conversion_rows, year).items():
                usd_to_eur_rates.setdefault(day, rate)
        if usd_history_years:
            print(f"Vorjahresexport mit Basis USD: {len(usd_to_eur_rates)} "
                  "USD/EUR-Tageskurse für dessen Zeilen.")
        else:
            print(f"Base currency is {base_currency} — no USD→EUR rate map needed.")

    # Eröffnungen früherer Jahre, die kein geladenes XML enthält. Erst nach
    # den Wechselkursen: Die Zeilen sollen deren Reihen nicht verändern.
    reconstructed_openings, reconstructed_open_rates, prior_openings_from_lots = \
        _reconstruct_prior_openings(
            trades, all_option_closed_lots, tax_year,
            conversion_rates_to_eur(
                conversion_rows, base_currency, usd_to_eur_rates),
            base_currency,
            transfers_in=[t for t in option_transfers['shorts_in'] if t.get('conid')])
    # Kurse des Kontos nur aus geladenen Ausführungen.
    loaded_trades = trades
    if reconstructed_openings:
        trades = trades + reconstructed_openings
        print(f"Closed Lots: {len(reconstructed_openings)} Short-Eröffnung(en) aus "
              "Vorjahren ohne geladenen Verkauf ergänzt.")

    # 2b. Build ETF lookup from financial_instruments.csv
    from etf_classification import (
        ETF_CLASSIFICATION,
        get_etf_info,
        get_foreign_tax_treaty_rate,
        get_routing_classification,
        get_teilfreistellung,
        is_known_etf as _catalog_is_known_etf,
        requires_classification_review,
    )

    anlage_so_overrides_set = set(anlage_so_overrides or ())
    # Manuelle Zuordnung "Kein Investmentfonds" (ETC/ETN als Schuldverschreibung
    # ohne Lieferanspruch, § 20 Abs. 2 S. 1 Nr. 7 EStG -> Topf 2). Gilt nur fuer
    # nicht katalogisierte ISINs: belegte Katalogeintraege gehen vor, eine
    # gleichzeitige Anlage-SO-Zuordnung ebenfalls.
    no_invstg_overrides_set = {
        isin for isin in (no_invstg_overrides or ())
        if isin and isin not in anlage_so_overrides_set
        and get_routing_classification(isin) is None
    }

    def is_known_etf(isin):
        # ETP-Erkennung je ISIN: Katalog ODER manuelle Zuordnung (Anlage SO,
        # Kein Investmentfonds). So greift eine Zuordnung auch in Sektionen,
        # deren Flex-Felder kein subCategory=ETF mitliefern; die Feldauswahl
        # ist in der Flex Query je Sektion frei konfigurierbar.
        return bool(isin) and (
            _catalog_is_known_etf(isin)
            or isin in anlage_so_overrides_set
            or isin in no_invstg_overrides_set
        )

    def _effective_classification(isin):
        # Respects Session-Overrides aus der GUI (Issue #51): Nutzer kann ETFs
        # manuell als Anlage SO markieren, auch wenn sie nicht im Lookup stehen.
        if isin and isin in anlage_so_overrides_set:
            return 'anlage_so'
        if isin and isin in no_invstg_overrides_set:
            return 'no_invstg'
        return get_routing_classification(isin)

    etf_isins = set()  # all ISINs that IBKR marks as ETF (subCategory)
    symbol_to_isin = {}  # for Stillhalter underlying lookup
    fi_path = os.path.join(ib_tax_dir, 'financial_instruments.csv')
    fi_rows = load_csv(fi_path) if os.path.exists(fi_path) else []
    for fi in fi_rows:
        sym = fi.get('symbol', '').strip()
        isin = fi.get('isin', '').strip()
        if sym and isin:
            symbol_to_isin[sym] = isin
        if fi.get('assetCategory') == 'STK' and isin and (fi.get('subCategory') == 'ETF' or is_known_etf(isin)):
            etf_isins.add(isin)
    # Also pick up ETFs from trades themselves
    for t in trades:
        if t.get('assetCategory') == 'STK':
            isin = t.get('isin', '').strip()
            if isin and (t.get('subCategory') == 'ETF' or is_known_etf(isin)):
                etf_isins.add(isin)
    if etf_isins:
        print(f"ETF-Erkennung: {len(etf_isins)} ETF-ISINs gefunden (subCategory=ETF).")

    # Issue #83: Symbol-Aequivalenzklassen fuer das Option↔Aktien-Matching.
    # IBKR fuehrt dieselbe Aktie je nach Row unter verschiedenen Symbolen
    # (Handelsplatz-Suffix 'CONd' vs. Options-Underlying 'CON'; Ticker-Rename
    # NYCB→FLG). Stabile Identitaet: conid/underlyingConid, Fallback ISIN.
    _alias_closed_lots = []
    _alias_cl_path = os.path.join(ib_tax_dir, 'closed_lots.csv')
    if os.path.exists(_alias_cl_path):
        _alias_closed_lots = load_csv(_alias_cl_path)
    # Split zwischen Andienung und Verkauf (Issue #98): Lots stehen danach in
    # Stückzahlen nach dem Split, Andienungen in Stückzahlen davor.
    corporate_action_rows = load_csv(
        os.path.join(ib_tax_dir, 'corporate_actions.csv'))
    stock_split_index = _build_stock_split_index(corporate_action_rows)
    tbill_maturity_lots = _tbill_maturity_lots(corporate_action_rows, tax_year)
    _annotate_lot_split_factors(_alias_closed_lots, stock_split_index)
    # Aktien aus der Put-Andienung eines anderen Kontos (nur im Upload mit
    # mehreren Konten bekannt): Prämie steckt noch im Verkauf, Prüffall.
    other_account_put_assignments = load_csv(
        os.path.join(ib_tax_dir, 'other_account_put_assignments.csv'))
    transferred_assignment_sales = _transferred_assignment_sales(
        _alias_closed_lots, other_account_put_assignments, tax_year, account_id)
    prior_assignments_suspected = _suspected_prior_assignments(
        _alias_closed_lots, loaded_trades, other_account_put_assignments,
        tax_year, account_id)
    # Shorts aus Vorjahres-Call-Andienungen: Prämie steckt in der Eindeckung.
    prior_call_shorts, prior_call_short_review = _prior_call_short_premiums(
        loaded_trades, _alias_closed_lots, tax_year)
    # C;O-Options-Ausführungen: geschlossene Menge aus ihren Lots.
    _annotate_close_open_lot_quantities(trades, _alias_closed_lots)
    # Transparenz: jede Andienungskorrektur, die über einen Split umgerechnet
    # wurde, und jede, die mangels belegtem Verhältnis zum Prüffall wurde.
    stock_split_adjustments = []
    # Sichtbarkeit fehlender CLOSED_LOT-Daten: Ohne Lots entfallen
    # Tageskurs-Korrektur, Kaufsteuer-Zuordnung (TTAX) und die
    # Haltefrist-Pruefung fuer Anlage SO. Notice in ui_model
    # ('closed_lots_missing'), wenn es Schliessungen ohne jede Lot-Zeile gibt.
    closed_lot_coverage = {
        'lot_rows': len(_alias_closed_lots),
        'closing_trades': _count_closing_trades(trades, tax_year),
    }
    # Kontoweise Kennzahl, die den Multi-Account-Merge (Summen) ueberlebt:
    # ein Konto mit Lots darf die fehlende Sektion eines anderen nicht verdecken.
    closed_lot_coverage['closing_trades_without_lots'] = (
        closed_lot_coverage['closing_trades'] if not _alias_closed_lots else 0)
    # Lots, deren Tageskurs-Bruttozuordnung ohne schließende Ausführung offen
    # bleibt (Notice 'closing_execution_unlinked'); gesetzt nach der
    # CLOSED_LOT-Schleife.
    closed_lot_coverage['lots_without_closing_execution'] = 0
    if closed_lot_coverage['closing_trades'] and not _alias_closed_lots:
        print(f"  WARNUNG: {closed_lot_coverage['closing_trades']} schliessende "
              f"Trades im Steuerjahr, aber keine CLOSED_LOT-Zeilen im Export "
              f"(Flex Query: Trades → Levels of Detail → Closed Lots).")
    underlying_alias_map = _build_underlying_alias_map(
        trades, _alias_closed_lots, fi_rows,
        linked_symbols=_split_symbol_links(stock_split_index))
    underlying_symbol_aliases = {}
    for _member, _canon in underlying_alias_map.items():
        if _member != _canon:
            underlying_symbol_aliases.setdefault(_canon, []).append(_member)
    if underlying_symbol_aliases:
        _propagate_alias_isins(symbol_to_isin, underlying_alias_map)
        for _canon, _members in sorted(underlying_symbol_aliases.items()):
            _members.sort()
            print(f"Symbol-Alias erkannt (conid/ISIN-Identitaet): "
                  f"{', '.join(_members)} = {_canon}")

    def _transaction_tax_trade_is_eligible(trade):
        category = trade.get('assetCategory')
        if category in TOPF2_ASSET_CATEGORIES:
            return True
        if category != 'STK':
            return False
        isin = (trade.get('isin') or '').strip()
        subcategory = trade.get('subCategory', '')
        if not isin or not (
                subcategory == 'ETF' or is_known_etf(isin)):
            return True
        # Anlage SO (§23 EStG) hat einen eigenen, nicht aus den KAP-Pools
        # ableitbaren Rechenweg und bleibt Prueffall.
        return _effective_classification(isin) != 'anlage_so'

    transaction_tax_adjustments, transaction_tax_resolved_oids, \
        transaction_tax_audit = _collect_transaction_tax_adjustments(
            funds, trades, _alias_closed_lots, tax_year, base_currency,
            usd_to_eur_rates,
            eligible_trade=_transaction_tax_trade_is_eligible,
        )
    transaction_tax_target_trade_oids = set(transaction_tax_adjustments)

    # 3. Capital Gains (Stocks & Options)
    stocks_gain = 0.0
    stocks_loss = 0.0

    options_gain = 0.0
    options_loss = 0.0

    # Topf 2 breakdown by instrument category (for detailed reporting)
    # Labels/Kategorien: Modul-Level (TOPF2_CAT_LABELS, TOPF2_ASSET_CATEGORIES)
    topf2_by_category = {}  # {label: {'gain': float, 'loss': float}}

    # Realisierte PnL, die in keinen Topf faellt (unbekannte assetCategory)
    unrouted_asset_categories = {}

    def add_topf2_detail(cat_label, amount):
        if cat_label not in topf2_by_category:
            topf2_by_category[cat_label] = {'gain': 0.0, 'loss': 0.0}
        if amount > 0:
            topf2_by_category[cat_label]['gain'] += amount
        else:
            topf2_by_category[cat_label]['loss'] += amount

    # no_invstg ETP tracking (for plausibility check — IBKR counts these as STK/Aktien)
    no_invstg_gain = 0.0
    no_invstg_loss = 0.0
    no_invstg_income_by_isin = {}

    # Auslaendische Personengesellschaften (§ 1 Abs. 3 Nr. 2 InvStG) fallen
    # nicht unter das InvStG. Die realisierten IBKR-Werte werden pragmatisch in
    # Topf 2 (§ 20 EStG) eingerechnet und separat mit K-1/K-3-Pruefhinweis
    # ausgewiesen, damit die Steuerberechnung nicht blockiert.
    partnership_gain = 0.0
    partnership_loss = 0.0
    partnership_ttax_eur = 0.0
    partnership_tax_items = {}

    def ensure_partnership_tax_item(isin):
        if isin not in partnership_tax_items:
            info = get_etf_info(isin) or {}
            evidence = info.get('evidence') or {}
            partnership_tax_items[isin] = {
                'ticker': info.get('ticker', isin[:12]),
                'name': info.get('name', ''),
                'classification': 'personengesellschaft',
                'status': 'included_in_topf2_with_notice',
                'reason': (
                    'Auslaendische Personengesellschaft (§ 1 Abs. 3 Nr. 2 '
                    'InvStG): Die realisierten IBKR-Werte sind pragmatisch in '
                    'Anlage KAP (Topf 2) enthalten; einbehaltene Quellensteuer '
                    'wird wegen § 32d Abs. 5 EStG / US-PTP-Einbehalt nicht '
                    'automatisch auf Zeile 41 angerechnet. Streng nach '
                    'deutschem Recht kann eine Jahresallokation (K-1/K-3) mit '
                    'Ueberleitungsrechnung erforderlich sein.'
                ),
                'required_documents': [
                    f'Fuer K-1-Abgleich / Steuerberater: Schedule K-1/K-3 '
                    f'fuer {tax_year} (z.B. ueber taxpackagesupport.com)',
                    'Ggf. deutsche Ueberleitungsrechnung oder kurzes '
                    'Begleitschreiben ans Finanzamt',
                ],
                'observed_trade_pnl_eur': 0.0,
                'observed_trade_gain_eur': 0.0,
                'observed_trade_loss_eur': 0.0,
                'observed_distributions_eur': 0.0,
                'observed_withholding_tax_eur': 0.0,
                'observed_other_cash_eur': 0.0,
                'observed_tageskurs_delta_eur': 0.0,
                'observed_tageskurs_gain_adj_eur': 0.0,
                'observed_tageskurs_loss_adj_eur': 0.0,
                'observed_transactions': 0,
                'excluded_from_automatic_tax_calculation': False,
                'sources': list(evidence.get('sources') or ()),
            }
        return partnership_tax_items[isin]

    # Anlage SO tracking (§23 EStG — physische Gold-ETCs mit Lieferanspruch)
    # Trades are collected for holding period analysis; gains/losses excluded from KAP entirely
    anlage_so_trades = []  # list of dicts with trade details for holding period check

    # InvStG ETF tracking (KAP-INV)
    etf_invstg_gain = 0.0       # InvStG fund gains (before Teilfreistellung)
    etf_invstg_loss = 0.0       # InvStG fund losses (before Teilfreistellung)
    etf_dividends_eur = 0.0     # InvStG fund dividends
    etf_wht_eur = 0.0           # InvStG fund withholding tax (sum, negative)
    etf_by_isin = {}            # per-ISIN tracking for Teilfreistellung
    etf_wht_event_buckets = {}  # event-level DIV/PIL and WHT/FRTAX matching
    debug_rows = []             # per-trade debug export

    def ensure_etf_fund_entry(isin, classification=None):
        if isin not in etf_by_isin:
            info = get_etf_info(isin)
            etf_by_isin[isin] = {
                'ticker': info['ticker'] if info else isin[:12],
                'name': info['name'] if info else '',
                # Unbekannt bleibt bewusst None. Der 0-%-Wert dient nur als
                # interne Kontrollrechnung; eine KAP-INV-Formularzeile entsteht
                # erst nach einer ausdruecklichen Fondsart-Bestaetigung in der UI.
                'classification': classification,
                'gain': 0.0,
                'loss': 0.0,
                'div': 0.0,
                'div_received': 0.0,
                'div_paid': 0.0,
                'wht': 0.0,
                'wht_events': [],
            }
            if info and info.get('review_required'):
                etf_by_isin[isin]['review_reason'] = info.get(
                    'review_reason', 'Steuerliche Klassifikation nicht belegt.'
                )
        return etf_by_isin[isin]

    def add_etf_distribution(entry, amount_eur, reversal=False):
        # Zugeflossene und gezahlte Betraege getrennt fuehren: gezahlte
        # Dividenden/Ersatzzahlungen auf Short-Positionen sind keine
        # (negativen) Ausschuettungen i.S.d. Anlage KAP-INV.
        # Stornos (IBKR "... - Reversal") mindern dagegen die zugeflossene
        # Ausschuettung: IBKR storniert und bucht neu, ohne Netting waere die
        # Ausschuettung doppelt erfasst.
        entry['div'] += amount_eur
        if reversal and amount_eur < 0:
            entry['div_received'] = entry.get('div_received', 0.0) + amount_eur
        elif amount_eur >= 0:
            entry['div_received'] = entry.get('div_received', 0.0) + amount_eur
        else:
            entry['div_paid'] = entry.get('div_paid', 0.0) + amount_eur

    def get_etf_wht_event(isin, event_date, currency):
        date_key = event_date.isoformat() if event_date else ''
        currency_key = currency or base_currency
        key = (isin, date_key, currency_key)
        if key not in etf_wht_event_buckets:
            etf_wht_event_buckets[key] = {
                'event_key': '|'.join(key),
                'date': date_key,
                'currency': currency_key,
                'gross_distribution_eur': 0.0,
                'tax_withheld_eur': 0.0,
                'tax_refunded_eur': 0.0,
                'transaction_ids': [],
                'descriptions': [],
                'report_dates': [],
            }
        return etf_wht_event_buckets[key]

    def add_etf_wht_source(event, row, report_date):
        transaction_id = (row.get('transactionID') or '').strip()
        description = (row.get('activityDescription') or '').strip()
        report_date_value = report_date.isoformat() if report_date else ''
        if transaction_id and transaction_id not in event['transaction_ids']:
            event['transaction_ids'].append(transaction_id)
        if description and description not in event['descriptions']:
            event['descriptions'].append(description)
        if report_date_value and report_date_value not in event['report_dates']:
            event['report_dates'].append(report_date_value)

    # F1: FOP/FSFOP-Andienungen koennen die Praemie in einer FUT-Zeile
    # weitertragen. Die belegte Korrektur wird vor dem normalen Routing
    # angewandt, damit ein Gewinn-/Verlustwechsel automatisch in allen Topf-2-
    # Summen und in der Futures-Aufschluesselung konsistent bleibt.
    (future_assignment_adjustments,
     future_assignment_corrections,
     future_assignment_review_items) = \
        _collect_future_assignment_adjustments(
            trades, _alias_closed_lots, tax_year)

    # Übertragene Shorts: die beim abgebenden Konto zugeflossene Prämie aus
    # der schließenden Ausführung herausrechnen (_transfer_close_adjustments),
    # ebenfalls vor dem Routing, damit Zeile 22 und die Topf-2-Spalten stimmen.
    transfer_close = _transfer_close_adjustments(
        trades, tax_year,
        option_transfers['shorts_in'] + option_transfers['outs'],
        option_closed_lots)
    transfer_correction_eur_by_trade = {}

    # Belegte STK-Schlussausfuehrungen mit fifoPnlRealized == 0 (Break-even):
    # Ein Verkauf (auch als Call-Andienungs-BookTrade) genau zur um die
    # Stillhalterpraemie geminderten IBKR-Basis zeigt Broker-PnL 0, ergibt nach
    # Praemienabzug aber einen echten Verlust. Reine Eroeffnungen ('O') werden
    # immer ausgeschlossen; der Zeitstempel-Fallback gilt nur fuer ungelinkte
    # Lots (ohne closingTransactionID) und eine eindeutige Ausfuehrung derselben
    # Seite.
    _tax_year_stk_closing_tx_ids = set()
    _tax_year_stk_unlinked_closing_keys = set()
    for _lot in _alias_closed_lots:
        if _lot.get('assetCategory') != 'STK':
            continue
        _lot_rd = parse_date(_lot.get('reportDate') or _lot.get('dateTime'))
        if not _lot_rd or _lot_rd.year != tax_year:
            continue
        _cid = (_lot.get('closingTransactionID') or '').strip()
        if _cid:
            _tax_year_stk_closing_tx_ids.add(_cid)
            continue
        _inst = (
            _lot.get('conid') or _lot.get('isin') or _lot.get('symbol') or ''
        ).strip()
        _dt = (_lot.get('dateTime') or '').strip()
        _side = (_lot.get('buySell') or '').upper()
        if _side not in ('BUY', 'SELL'):
            _side = 'BUY' if safe_float(_lot.get('quantity'), 0) < 0 else 'SELL'
        if _inst and _dt:
            _tax_year_stk_unlinked_closing_keys.add((_inst, _dt, _side))

    _tax_year_stk_non_opening_counts = defaultdict(int)
    for _t in trades:
        if _t.get('assetCategory') != 'STK':
            continue
        _t_rd = parse_date(_t.get('reportDate') or _t.get('dateTime') or _t.get('tradeDate'))
        if not _t_rd or _t_rd.year != tax_year:
            continue
        _inds = [
            p.strip()
            for p in (_t.get('openCloseIndicator') or '').split(';')
            if p.strip()
        ]
        if _inds == ['O']:
            continue
        _inst = (
            _t.get('conid') or _t.get('isin') or _t.get('symbol') or ''
        ).strip()
        _dt = (_t.get('dateTime') or '').strip()
        _side = (_t.get('buySell') or '').upper()
        if _inst and _dt and _side in ('BUY', 'SELL'):
            _tax_year_stk_non_opening_counts[(_inst, _dt, _side)] += 1

    def _is_proven_break_even_stk_close(trade):
        if trade.get('assetCategory') != 'STK':
            return False
        indicators = [
            part.strip()
            for part in (trade.get('openCloseIndicator') or '').split(';')
            if part.strip()
        ]
        # Reine Eroeffnungen (z.B. Short-Eroeffnung in derselben Sekunde wie ein
        # Long-Close oder ein eroeffnendes Put-Assignment-BookTrade) nie zulassen.
        if indicators == ['O']:
            return False
        tx_id = (trade.get('transactionID') or '').strip()
        if tx_id and tx_id in _tax_year_stk_closing_tx_ids:
            return True
        if 'C' in indicators:
            return True
        inst = (
            trade.get('conid') or trade.get('isin') or trade.get('symbol') or ''
        ).strip()
        dt = (trade.get('dateTime') or '').strip()
        side = (trade.get('buySell') or '').upper()
        key = (inst, dt, side)
        if (inst and dt and side in ('BUY', 'SELL')
                and key in _tax_year_stk_unlinked_closing_keys
                and _tax_year_stk_non_opening_counts.get(key) == 1):
            return True
        return False

    for t in trades:
        # Use reportDate for tax year assignment (Settlement/Buchungsdatum)
        # Trades at year boundary (e.g., dateTime=2023-12-29, settlement=2024-01-02)
        # belong to the tax year of settlement
        report_date = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
        date = parse_date(t.get('dateTime') or t.get('tradeDate'))
        if not report_date or report_date.year != tax_year:
            continue

        # Auch reine Eroeffnungskaeufe (fifoPnlRealized=0) einer katalogisierten
        # US-LP im Steuerjahr loesen den K-1/K-3-Pruefhinweis aus;
        # Vorjahres-Historie ohne Aktivitaet/Bestand im Steuerjahr dagegen nicht.
        if t.get('assetCategory') == 'STK':
            _trade_isin = (t.get('isin') or '').strip()
            if (_trade_isin
                    and (t.get('subCategory') == 'ETF' or is_known_etf(_trade_isin))
                    and _effective_classification(_trade_isin) == 'personengesellschaft'):
                ensure_partnership_tax_item(_trade_isin)

        # Check if Realized PnL event
        pnl_str = t.get('fifoPnlRealized')
        has_transaction_tax_adjustment = id(t) in transaction_tax_target_trade_oids
        future_assignment_adjustment = future_assignment_adjustments.get(
            id(t))
        transfer_pnl_correction_raw = transfer_close['pnl_raw'].get(id(t), 0.0)
        is_break_even_stk_close = (
            pnl_str is not None and pnl_str != ''
            and float(pnl_str) == 0
            and _is_proven_break_even_stk_close(t)
        )
        if not pnl_str or (
                float(pnl_str) == 0
                and not has_transaction_tax_adjustment
                and not future_assignment_adjustment
                and not transfer_pnl_correction_raw
                and not is_break_even_stk_close):
            continue

        future_pnl_correction_raw = safe_float(
            (future_assignment_adjustment or {}).get('pnl_raw'), 0.0)
        future_cost_correction_raw = safe_float(
            (future_assignment_adjustment or {}).get('cost_raw'), 0.0)
        original_pnl_raw = float(pnl_str)
        pnl_raw = (original_pnl_raw - future_pnl_correction_raw
                   - transfer_pnl_correction_raw)
        fx_to_base = safe_float(t.get('fxRateToBase'), 1.0)

        if base_currency == 'EUR':
            # EUR base: pnl_raw × fxRateToBase already gives EUR
            pnl_eur = pnl_raw * fx_to_base
            transfer_correction_eur = transfer_pnl_correction_raw * fx_to_base
        else:
            # USD base: two-step conversion (trade currency → USD → EUR)
            pnl_usd = pnl_raw * fx_to_base
            rate_eur = get_rate_for_booking(date, report_date, usd_to_eur_rates)
            pnl_eur = pnl_usd * rate_eur
            transfer_correction_eur = (
                transfer_pnl_correction_raw * fx_to_base * rate_eur)
        if transfer_pnl_correction_raw:
            transfer_correction_eur_by_trade[id(t)] = transfer_correction_eur

        if future_assignment_adjustment:
            for detail in future_assignment_adjustment['details']:
                if base_currency == 'EUR':
                    detail['amount_eur'] = detail['amount_raw'] * fx_to_base
                else:
                    detail['amount_eur'] = (
                        detail['amount_raw'] * fx_to_base * rate_eur)
                detail['target_original_pnl_raw'] = original_pnl_raw
                detail['target_adjusted_pnl_raw'] = pnl_raw

        category = t.get('assetCategory')

        if category == 'STK':
            isin = t.get('isin', '').strip()
            sub = t.get('subCategory', '')
            # Treat as ETF/ETP also when our classification table knows the ISIN even if
            # IBKR does not flag subCategory="ETF" (Spot-Krypto-Trusts wie BSOL etc.).
            if isin and (sub == 'ETF' or is_known_etf(isin)):
                cls = _effective_classification(isin)
                if cls == 'anlage_so':
                    # Physical Gold-ETC with delivery claim → §23 EStG (not §20)
                    # Excluded from KAP entirely; holding period determines taxability
                    info = get_etf_info(isin)
                    anlage_so_trades.append({
                        'isin': isin,
                        'ticker': info['ticker'] if info else isin[:12],
                        'name': info['name'] if info else '',
                        'pnl_eur': pnl_eur,
                        'quantity': safe_float(t.get('quantity'), 0),
                        'dateTime': t.get('dateTime', ''),
                        'reportDate': t.get('reportDate', ''),
                        'buySell': t.get('buySell', ''),
                    })
                elif cls == 'no_invstg':
                    # Crypto/Commodity ETPs: NOT a stock → Topf 2 (§20 Abs. 2 S. 1 Nr. 7 EStG)
                    if pnl_eur > 0:
                        options_gain += pnl_eur
                        no_invstg_gain += pnl_eur
                    else:
                        options_loss += pnl_eur
                        no_invstg_loss += pnl_eur
                    add_topf2_detail('Crypto/Commodity ETPs', pnl_eur)
                elif cls == 'personengesellschaft':
                    # Auslaendische LP/PTP (z.B. USO/UNG): kein InvStG
                    # (§1 Abs. 3 Nr. 2), pragmatisch in Topf 2 (§20 EStG)
                    # mit separatem K-1/K-3-Pruefhinweis.
                    item = ensure_partnership_tax_item(isin)
                    if pnl_eur > 0:
                        options_gain += pnl_eur
                        partnership_gain += pnl_eur
                        item['observed_trade_gain_eur'] += pnl_eur
                    else:
                        options_loss += pnl_eur
                        partnership_loss += pnl_eur
                        item['observed_trade_loss_eur'] += pnl_eur
                    add_topf2_detail(PARTNERSHIP_TOPF2_LABEL, pnl_eur)
                    item['observed_trade_pnl_eur'] += pnl_eur
                    item['observed_transactions'] += 1
                else:
                    # InvStG fund → KAP-INV (not Topf 1)
                    if pnl_eur > 0:
                        etf_invstg_gain += pnl_eur
                    else:
                        etf_invstg_loss += pnl_eur
                    # Per-ISIN tracking
                    ensure_etf_fund_entry(isin, cls)
                    if pnl_eur > 0:
                        etf_by_isin[isin]['gain'] += pnl_eur
                    else:
                        etf_by_isin[isin]['loss'] += pnl_eur
            else:
                # Regular stock
                if pnl_eur > 0:
                    stocks_gain += pnl_eur
                else:
                    stocks_loss += pnl_eur
        elif category in TOPF2_ASSET_CATEGORIES:
            # FSFOP = Flex Single-Stock Futures Options, BILL = Treasury Bills,
            # BOND = Bonds, WAR = Optionsscheine, CFD = Contracts for Difference
            if pnl_eur > 0:
                options_gain += pnl_eur
            else:
                options_loss += pnl_eur
            add_topf2_detail(TOPF2_CAT_LABELS.get(category, category), pnl_eur)
        else:
            # Weder STK noch eine bekannte Topf-2-Kategorie: nicht still
            # verschlucken, sondern als Prueffall melden (CASH ausgenommen,
            # siehe KNOWN_UNROUTED_ASSET_CATEGORIES).
            register_unrouted_category(
                unrouted_asset_categories, category, pnl_eur,
                symbol=t.get('symbol', ''), source='trades',
            )

        # Collect debug row
        sub = t.get('subCategory', '')
        isin = t.get('isin', '').strip()
        if category == 'STK' and isin and (sub == 'ETF' or is_known_etf(isin)):
            cls = _effective_classification(isin)
            if cls == 'anlage_so':
                topf = 'Anlage SO'
            elif cls in ('no_invstg', 'personengesellschaft'):
                topf = 'Topf2'
            else:
                topf = 'KAP-INV'
        elif category == 'STK':
            topf = 'Topf1'
        elif (category in TOPF2_ASSET_CATEGORIES
              or category in KNOWN_UNROUTED_ASSET_CATEGORIES):
            # CASH bleibt Topf2: das Ergebnis wird von der FX-Engine erfasst.
            topf = 'Topf2'
        else:
            # Muss zur Hauptrechnung passen: was dort nicht geroutet wurde,
            # darf im Export nicht als Topf 2 erscheinen.
            topf = 'Nicht zugeordnet'
        debug_rows.append({
            'dateTime': t.get('dateTime', ''),
            'reportDate': t.get('reportDate', ''),
            'symbol': t.get('symbol', ''),
            'description': t.get('description', ''),
            'isin': isin,
            'assetCategory': category,
            'subCategory': sub,
            'buySell': t.get('buySell', ''),
            'openClose': t.get('openCloseIndicator', ''),
            'quantity': t.get('quantity', ''),
            'transactionType': t.get('transactionType', ''),
            'currency': t.get('currency', ''),
            'tradePrice': safe_float(t.get('tradePrice'), 0),
            'cost': (safe_float(t.get('cost'), 0)
                     - future_cost_correction_raw
                     - transfer_pnl_correction_raw),
            'proceeds': safe_float(t.get('proceeds'), 0),
            'fifoPnlRealized': pnl_raw,
            'fxRateToBase': fx_to_base,
            'ibCommission': safe_float(t.get('ibCommission'), 0),
            # Separates signed-cash EUR-Feld: negativ = Steuerbelastung. Der
            # IBKR-Rohwert fifoPnlRealized bleibt zur Abstimmung unveraendert.
            'transaction_tax_eur': 0.0,
            'pnl_eur': round(pnl_eur, 5),
            'topf': topf,
            'strike': t.get('strike', ''),
            'expiry': t.get('expiry', ''),
            'putCall': t.get('putCall', ''),
            'multiplier': t.get('multiplier', ''),
            'underlyingSymbol': t.get('underlyingSymbol', ''),
            'source': 'trades',
            'stillhalter_adjustment_raw': future_pnl_correction_raw,
            'future_assignment_cost_adjustment_raw':
                future_cost_correction_raw,
            'stillhalter_adjusted': bool(future_assignment_adjustment),
            'transfer_adjustment_raw': transfer_pnl_correction_raw,
            'transfer_adjusted': bool(transfer_pnl_correction_raw),
            # Interne Row-Identität (id des Quell-Trades): erlaubt dem
            # Stillhalter-Apply, exakt die vom Resolver konsumierte Row zu
            # treffen statt der ersten Same-Day-Row in Dateireihenfolge.
            # Unterstrich-Felder werden nicht exportiert und nach dem Apply entfernt.
            '_trade_oid': id(t),
            # Interne Instrument-Identität für die TTAX-Bruttozuordnung
            # (zwei Optionskontrakte teilen das Underlying-Symbol).
            '_conid': t.get('conid', ''),
            # Interne Ausführungs-Identität: Lots tragen sie als
            # closingTransactionID (Tageskurs-Maps, Bruttozuordnung).
            '_transaction_id': t.get('transactionID', ''),
        })

    # TTAX wird erst nach dem normalen Trade-Routing angewandt. Dadurch kann
    # ein Kostenbetrag einen Null-/Gewinn-Trade korrekt in den Verlust-Bucket
    # verschieben, ohne Topf 1, Topf 2 und KAP-INV pauschal zu vermischen.
    for row in debug_rows:
        corrections = transaction_tax_adjustments.get(
            row.get('_trade_oid'), [])
        if not corrections:
            continue
        reduction_eur = sum(item['reduction_eur'] for item in corrections)
        old_pnl = safe_float(row.get('pnl_eur'), 0.0)
        new_pnl = old_pnl - reduction_eur
        gain_delta = max(new_pnl, 0.0) - max(old_pnl, 0.0)
        loss_delta = min(new_pnl, 0.0) - min(old_pnl, 0.0)
        row['transaction_tax_eur'] = round(
            safe_float(row.get('transaction_tax_eur'), 0.0) - reduction_eur,
            5,
        )
        row['pnl_eur'] = round(new_pnl, 5)

        topf = row.get('topf')
        category = row.get('assetCategory')
        isin = (row.get('isin') or '').strip()
        if topf == 'Topf1':
            stocks_gain += gain_delta
            stocks_loss += loss_delta
        elif topf == 'Topf2':
            options_gain += gain_delta
            options_loss += loss_delta
            if category == 'STK':
                if isin and _effective_classification(isin) == 'personengesellschaft':
                    partnership_gain += gain_delta
                    partnership_loss += loss_delta
                    partnership_ttax_eur += reduction_eur
                    label = PARTNERSHIP_TOPF2_LABEL
                    p_item = ensure_partnership_tax_item(isin)
                    p_item['observed_trade_pnl_eur'] -= reduction_eur
                    p_item['observed_trade_gain_eur'] += gain_delta
                    p_item['observed_trade_loss_eur'] += loss_delta
                else:
                    no_invstg_gain += gain_delta
                    no_invstg_loss += loss_delta
                    label = 'Crypto/Commodity ETPs'
            else:
                label = TOPF2_CAT_LABELS.get(category, category)
            entry = topf2_by_category.setdefault(
                label, {'gain': 0.0, 'loss': 0.0})
            entry['gain'] += gain_delta
            entry['loss'] += loss_delta
        elif topf == 'KAP-INV' and isin:
            etf_invstg_gain += gain_delta
            etf_invstg_loss += loss_delta
            entry = ensure_etf_fund_entry(
                isin, _effective_classification(isin))
            entry['gain'] += gain_delta
            entry['loss'] += loss_delta

    # Write debug CSV
    if debug_rows:
        debug_path = _write_trades_debug_csv(debug_rows, ib_tax_dir)
        print(f"Debug: {len(debug_rows)} Trades mit EUR-Umrechnung → {debug_path}")

    # --- Stillhalterprämien: separate assigned option premiums from stock PnL ---
    # When a short option is assigned, IBKR bundles the premium into the stock's
    # fifoPnlRealized and shows pnl=0 on the option BookTrade. Per BMF Rn. 26 (Call)
    # and Rn. 33 (Put), the premium is §20 Abs. 1 Nr. 11 income (Topf 2), and is
    # NOT to be considered in the stock gain/loss calculation (Topf 1).
    #
    # Detection: OPT BookTrade BUY with fifoPnlRealized≈0 → assignment
    # Both CALL and PUT assignments need fixing:
    #   - Short call assigned (Rn. 26): premium bundled into stock SALE PnL
    #   - Short put assigned (Rn. 33): premium reduces stock acquisition cost
    #   - Long option exercised: premium is acquisition cost — correct as-is

    stillhalter_premium_eur = 0.0
    stillhalter_count = 0
    stillhalter_unmatched = []
    # FUT-Evidenzfehler nutzen denselben kritischen Prueffall-Kanal wie
    # nicht zuordenbare Aktienkorrekturen.
    stillhalter_corrections_dropped = list(
        future_assignment_review_items)
    stillhalter_open_short = []
    stillhalter_details = []

    opt_assignments = _collect_option_assignments(trades, tax_year)

    # Issue #53: Bei mehreren Andienungen derselben Series werden die Original-Sells
    # FIFO konsumiert (aelteste zuerst), nicht als Durchschnitt verteilt. State pro
    # Series wird zwischen den Iterationen weitergetragen — analog zum Cross-Year-
    # Block (Issue #54). Andienungen werden zeitlich sortiert, damit (a) der Series-
    # State chronologisch konsumiert wird und (b) pending_stk_corrections[underlying]
    # in chronologischer Reihenfolge entsteht — Voraussetzung fuer FIFO-konforme
    # Praemien-Korrektur ueber Stock-Verkaeufe desselben Underlyings (z.B. mehrere
    # SVOL-Series mit unterschiedlichen Strikes). trades.csv ist in IBKR-Flex-Queries
    # NICHT garantiert chronologisch, daher muss explizit sortiert werden.
    opt_assignments_sorted = sorted(
        opt_assignments,
        key=lambda t: (t.get('dateTime', '') or t.get('tradeDate', '') or t.get('reportDate', '') or '')
    )
    _current_year_series_state = {}  # {(a_cat, underlying, strike, expiry, putCall): originals_state}
    _assignment_fifo_matches, _adjusted_assignment_identities = \
        _collect_assignment_fifo_matches(trades, tax_year)
    reconstructed_identities = {
        _option_match_identity(t) for t in reconstructed_openings}

    for a in opt_assignments_sorted:
        strike = a.get('strike')
        expiry = a.get('expiry')
        pc = a.get('putCall')
        a_cat = a.get('assetCategory')
        a_qty = abs(int(safe_float(a.get('quantity'))))
        if not strike or not expiry or not pc or a_qty == 0:
            continue

        # Total assignment qty for this series (all years) to determine open sells.
        # underlyingSymbol einbeziehen — verschiedene Aktien koennen dieselbe
        # strike/expiry-Kombination haben (z.B. KWEB P 30 vs FXI P 30).
        a_underlying = a.get('underlyingSymbol', '')
        canonical_underlying = _canon_symbol(
            a_underlying, underlying_alias_map)
        series_key = (
            a_cat, canonical_underlying, strike, expiry, pc)
        assignment_identity = _option_match_identity(a)
        # Auch bei Eröffnungen aus Closed Lots: Der FIFO weiß, welche davon
        # schon zurückgekauft sind und dass frühere Andienungen aus
        # teilweise geladener Historie sie nicht verbrauchen.
        uses_adjusted_terms = (
            assignment_identity in _adjusted_assignment_identities
            or assignment_identity in reconstructed_identities
        )

        if uses_adjusted_terms:
            fifo_matches = _assignment_fifo_matches.get(id(a), [])
            if not fifo_matches:
                symbol = a.get('symbol', f"{strike} {expiry} {pc}")
                print(f"  Stillhalter: Kein Original-SELL gefunden für {symbol} {expiry} {pc}")
                stillhalter_unmatched.append({
                    'symbol': symbol,
                    'strike': strike,
                    'expiry': expiry,
                    'putCall': pc,
                    'quantity': a_qty,
                    'dateTime': a.get('dateTime', a.get('tradeDate', ''))
                })
                continue

            # Fuer Aktienrouting zaehlt die neue Kontraktmenge der Andienung.
            # Die Praemie selbst wird aus Menge und Multiplikator der alten
            # SELL-Slices rekonstruiert.
            mult_value = safe_float(a.get('multiplier'), 0.0)
            if mult_value <= 0:
                mult_value = safe_float(
                    fifo_matches[0]['sell'].get('multiplier'), 100
                )
            mult = int(mult_value)
            (
                premium_raw,
                commission_raw,
                fx_weighted,
                premium_eur,
                sells_consumed,
                consumed_qty,
            ) = _consume_assignment_fifo_matches(
                fifo_matches,
                mult,
                base_currency,
                usd_to_eur_rates,
            )
            if consumed_qty == 0 or premium_raw == 0:
                continue
            stillhalter_premium_eur += premium_eur
            stillhalter_count += 1
            stillhalter_details.extend(
                _build_stillhalter_details_for_assignment(
                    a, strike, expiry, pc, a_qty, mult, tax_year,
                    sells_consumed, premium_raw, commission_raw, premium_eur,
                    base_currency, usd_to_eur_rates,
                )
            )
            continue

        if series_key not in _current_year_series_state:
            assign_qty_series = sum(
                abs(int(safe_float(t.get('quantity'))))
                for t in trades
                if t.get('assetCategory') == a_cat
                and t.get('transactionType') == 'BookTrade'
                and t.get('buySell') == 'BUY'
                and t.get('strike') == strike
                and t.get('expiry') == expiry
                and t.get('putCall') == pc
                and _symbols_equivalent(
                    t.get('underlyingSymbol', ''), a_underlying,
                    underlying_alias_map)
                and abs(safe_float(t.get('fifoPnlRealized'))) < 0.01
            )
            state = _get_open_option_sells(
                loaded_trades, a_cat, strike, expiry, pc, assign_qty_series,
                underlying=a_underlying, alias_map=underlying_alias_map
            )

            # Issue #61: Pre-consume Vorjahres-Andienungen derselben Series, damit
            # der Same-Year-Block FIFO bei den juengeren OPEN Sells startet. Ohne
            # diesen Schritt konsumiert der Same-Year-Block die aeltesten Sells,
            # die konzeptionell zur Vorjahres-Andienung gehoeren (im Vorjahres-Lauf
            # bereits versteuert). Gilt fuer Calls UND Puts (series_key enthaelt pc).
            prior_assigns = sorted(
                [t for t in trades
                 if t.get('assetCategory') == a_cat
                 and t.get('transactionType') == 'BookTrade'
                 and t.get('buySell') == 'BUY'
                 and t.get('strike') == strike
                 and t.get('expiry') == expiry
                 and t.get('putCall') == pc
                 and _symbols_equivalent(
                     t.get('underlyingSymbol', ''), a_underlying,
                     underlying_alias_map)
                 and abs(safe_float(t.get('fifoPnlRealized'))) < 0.01
                 and (pd_ := parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))) is not None
                 and pd_.year < tax_year],
                key=lambda t: (t.get('dateTime', '') or t.get('tradeDate', '') or t.get('reportDate', '') or '')
            )
            if prior_assigns and state:
                first_open_pre = next((o for o in state if o.get('_open_qty', 0) > 0), None)
                if first_open_pre and safe_float(first_open_pre.get('multiplier')) > 0:
                    mult_pre = int(safe_float(first_open_pre.get('multiplier'), 100))
                else:
                    mult_pre = int(safe_float(prior_assigns[0].get('multiplier'), 100))
                for pa in prior_assigns:
                    pa_qty = abs(int(safe_float(pa.get('quantity'))))
                    if pa_qty <= 0:
                        continue
                    _consume_open_sells_fifo(state, pa_qty, mult_pre, base_currency, usd_to_eur_rates)

            _current_year_series_state[series_key] = state

        originals_state = _current_year_series_state[series_key]

        if not originals_state:
            symbol = a.get('symbol', f"{strike} {expiry} {pc}")
            print(f"  Stillhalter: Kein Original-SELL gefunden für {symbol} {expiry} {pc}")
            stillhalter_unmatched.append({
                'symbol': symbol,
                'strike': strike,
                'expiry': expiry,
                'putCall': pc,
                'quantity': a_qty,
                'dateTime': a.get('dateTime', a.get('tradeDate', ''))
            })
            continue

        # Multiplier aus dem ersten offenen Original-SELL bevorzugen (entspricht dem
        # Kontrakt, dessen Praemie konsumiert wird). Fallback auf BookTrade-Andienung,
        # wenn der Original-SELL keinen mult-Wert hat (FOP/FSFOP koennten abweichen).
        first_open = next((o for o in originals_state if o.get('_open_qty', 0) > 0), None)
        if first_open and safe_float(first_open.get('multiplier')) > 0:
            mult = int(safe_float(first_open.get('multiplier'), 100))
        else:
            mult = int(safe_float(a.get('multiplier'), 100))

        premium_raw, commission_raw, fx_weighted, premium_eur, sells_consumed, consumed_qty = \
            _consume_open_sells_fifo(originals_state, a_qty, mult, base_currency, usd_to_eur_rates)

        if consumed_qty == 0 or premium_raw == 0:
            continue

        stillhalter_premium_eur += premium_eur
        stillhalter_count += 1

        stillhalter_details.extend(_build_stillhalter_details_for_assignment(
            a, strike, expiry, pc, a_qty, mult, tax_year, sells_consumed,
            premium_raw, commission_raw, premium_eur, base_currency, usd_to_eur_rates
        ))

    # Move premiums from Topf 1 (stocks) / KAP-INV to Topf 2 (sonstiges)
    # For CALL assignments: IBKR embeds premium in stock SELL PnL → subtract from stocks_gain
    # For PUT assignments: premium is in stock cost basis → only subtract if stock was sold
    #   in the same tax year (otherwise premium is NOT in stocks_gain yet)
    etf_stillhalter_premium_eur = 0.0
    put_nosell_premium_eur = 0.0
    stk_gain_corr_cy = 0.0
    stk_loss_corr_cy = 0.0
    etf_gain_corr_cy = 0.0
    etf_loss_corr_cy = 0.0
    partnership_gain_corr_cy = 0.0
    partnership_loss_corr_cy = 0.0
    # Exact CLOSED_LOT-proven put-basis restores for the later Tageskurs pass.
    # Kept separate from the option details because KAP-INV can require more
    # than the embedded premium to reach the gross strike basis (Issue #88).
    _cy_tageskurs_put_lots = {}
    invstg_put_basis_adjustments = []
    # A full strike restore needs an unambiguous assignment↔lot link.  Multiple
    # puts of the same underlying on the same day share the same CLOSED_LOT open
    # date; without a stable lot/series identifier their individual basis gaps
    # cannot safely be interpreted as an additional KAP-INV reduction.
    _cy_put_assignment_series = defaultdict(set)
    for _det in stillhalter_details:
        if _det.get('putCall') != 'P':
            continue
        _det_underlying = _detail_underlying_symbol(
            _det, underlying_alias_map
        )
        _det_date = ((_det.get('assignment_date') or '')[:10]
                     or (_det.get('assignment_trade_date') or '')[:10])
        _series_identity = (
            safe_float(_det.get('strike'), 0),
            (_det.get('expiry') or '')[:10],
        )
        _cy_put_assignment_series[
            (_det_underlying, _det_date)
        ].add(_series_identity)
    # Anlage-SO-Overrides (Issue #51): Prämien-Lookup für Lot-Level-Matching im
    # Anlage-SO-Build. Key: (underlying_symbol, assignment_date_YYYY-MM-DD).
    # Wird aus Stillhalter-current-year und prior-put-assignments befüllt — getrennt
    # pro Assignment, damit Mixed-Holding-Period-Fälle pro Lot korrekt zugeordnet werden.
    _so_premium_lookup = {}  # {(symbol, 'YYYY-MM-DD'): {'shares': int, 'premium_eur': float}}
    # Populate aus current-year Puts, wenn Underlying anlage_so ist
    for det in stillhalter_details:
        if det.get('putCall') != 'P':
            continue
        u_sym = _detail_underlying_symbol(det, underlying_alias_map)
        u_isin = symbol_to_isin.get(u_sym, '')
        if not u_isin or _effective_classification(u_isin) != 'anlage_so':
            continue
        a_date_str = (det.get('assignment_date') or '')[:10]
        if not a_date_str:
            continue
        mult = det.get('multiplier', 100)
        shares = det['quantity'] * mult
        if shares <= 0:
            continue
        key = (u_sym, a_date_str)
        _so_premium_lookup.setdefault(key, {'shares': 0, 'premium_eur': 0.0})
        _so_premium_lookup[key]['shares'] += shares
        _so_premium_lookup[key]['premium_eur'] += det.get('premium_eur', 0)

    if stillhalter_premium_eur > 0:
        closed_lots_for_put_basis = []
        _cl_basis_path = os.path.join(ib_tax_dir, 'closed_lots.csv')
        if os.path.exists(_cl_basis_path):
            closed_lots_for_put_basis = load_csv(_cl_basis_path)
            _annotate_lot_split_factors(
                closed_lots_for_put_basis, stock_split_index)

        # Split: check if underlying is an InvStG ETF
        stk_premium = 0.0
        etf_premium = 0.0
        future_option_premium = 0.0
        put_nosell_premium = 0.0  # put assignment premiums where stock was NOT sold
        # Geteilter Lot-Konsum-State pro Schleife: ohne ihn claimen zwei Same-Day-
        # Andienungen desselben Underlyings denselben Lot-Slice (F3 / Codex P2).
        # Key-Invariante (gilt auch fuer _correction_lot_claims): closed_lots
        # claimen für Puts per id(lot), für Calls per (id(lot), 'C'): Ein Short
        # aus einer Call-Andienung, den eine Put-Andienung deckt, trägt beide
        # Prämien; trades-Rows claimen seitengetrennt per
        # (id(trade), 'P'/'C') — dieselbe Row traegt im Wheel-Fall beide Praemien.
        _routing_lot_claims = {}
        # Aktien-Shorts, die eine Put-Andienung deckt: exakt belegt und deshalb
        # vor der Zuordnung nach dem Andienungstag; ihre Lots sind vergeben.
        put_covers, put_cover_review = _put_cover_premiums(
            stillhalter_details, trades, closed_lots_for_put_basis)
        _put_cover_lot_claims = defaultdict(float)
        for cover in [c for covers in put_covers.values() for c in covers]:
            _put_cover_lot_claims[id(cover['lot'])] += cover['shares']
        _routing_lot_claims.update(_put_cover_lot_claims)
        for det in stillhalter_details:
            if det.get('assetCategory') in ('FOP', 'FSFOP'):
                # Die Praemie geht wie jede Stillhalterpraemie in Topf 2; die
                # Gegenkorrektur laeuft jedoch ausschliesslich ueber den
                # FUT-spezifischen Resolver, niemals ueber STK-Lots.
                future_option_premium += det['premium_eur']
                continue
            # Kanonisches Aktien-Symbol (Issue #83): Options-Underlying 'CON'
            # muss die STK-Rows 'CONd' treffen.
            underlying = _detail_underlying_symbol(
                det, underlying_alias_map)
            underlying_isin = symbol_to_isin.get(underlying, '')
            source_premium_eur = det['premium_eur']

            # Put assignment: only subtract from stocks/ETF if stock was sold in tax_year
            # (if not sold, premium is in cost basis only — not yet in stocks_gain)
            if det['putCall'] == 'P':
                total_shares = det['quantity'] * det.get('multiplier', 100)
                cover_shares = sum(c['shares'] for c in put_covers[id(det)])
                matched_shares = cover_shares + sum(
                    m['shares'] for m in _put_assignment_closed_lot_matches(
                        closed_lots_for_put_basis, det, underlying,
                        total_shares - cover_shares,
                        consumed=_routing_lot_claims,
                        alias_map=underlying_alias_map
                    )
                )
                if matched_shares <= 0:
                    put_nosell_premium += det['premium_eur']
                    continue
                matched_ratio = min(1.0, matched_shares / total_shares) if total_shares else 0.0
                source_premium_eur = det['premium_eur'] * matched_ratio
                put_nosell_premium += det['premium_eur'] - source_premium_eur

            if underlying_isin and underlying_isin in etf_isins:
                cls = _effective_classification(underlying_isin)
                # anlage_so-Underlyings nicht als KAP-INV-Prämie zählen (Issue #51):
                # Optionsprämie bleibt §20 Abs. 1 Nr. 11 EStG (Topf 2), aber nicht KAP-INV.
                if cls not in ('no_invstg', 'personengesellschaft', 'anlage_so'):
                    etf_premium += source_premium_eur
                    continue
            stk_premium += source_premium_eur

        # NOTE: stocks_gain/etf_invstg_gain are NOT subtracted here.
        # The per-trade gain/loss split happens below in pending_stk_corrections,
        # same pattern as cross-year (Issue #23).
        etf_stillhalter_premium_eur = etf_premium
        put_nosell_premium_eur = put_nosell_premium
        options_gain += stillhalter_premium_eur  # total premium always to Topf 2
        add_topf2_detail('Stillhalterprämien', stillhalter_premium_eur)

        # Stillhalter: add premium rows to Topf 2 and correct stock trade debug_rows
        # Instead of separate Korrektur rows, we directly fix the stock trade's
        # cost/fifoPnlRealized/pnl_eur so the Excel shows the correct per-trade values.
        pending_stk_corrections = {}  # underlying_symbol → list of corrections
        # Eigener Konsum-State für diese Schleife (gleiche det-Reihenfolge und
        # Lot-Sortierung wie oben → identische Zuordnung wie das Routing).
        _correction_lot_claims = dict(_put_cover_lot_claims)
        _long_put_short_claims = {}
        # Lots, die zeitlich zur Put-Andienung passen, deren Basis die Prämie
        # aber nicht erkennbar enthält (vorher stilles `continue`).
        _put_lots_above_strike = []
        for det in stillhalter_details:
            is_future_option = det.get('assetCategory') in ('FOP', 'FSFOP')
            underlying_raw = (
                (det.get('underlyingSymbol') or '').strip()
                or _symbol_root(det.get('symbol'))
            )
            underlying = _canon_symbol(underlying_raw, underlying_alias_map)
            u_isin = symbol_to_isin.get(underlying, '')
            pc_label = 'Call' if det['putCall'] == 'C' else 'Put'
            # Determine source topf
            total_shares_for_put = det['quantity'] * det.get(
                'multiplier', 100) - sum(c['shares'] for c in put_covers[id(det)])
            put_lot_matches = []
            if det['putCall'] == 'P' and not is_future_option:
                _split_review = []
                put_lot_matches = _put_assignment_closed_lot_matches(
                    closed_lots_for_put_basis, det, underlying, total_shares_for_put,
                    consumed=_correction_lot_claims,
                    alias_map=underlying_alias_map,
                    review=_split_review,
                )
                _record_split_review(
                    _split_review, det, underlying, total_shares_for_put,
                    stillhalter_corrections_dropped, stock_split_adjustments)
            long_put_short_openings = []
            if det['putCall'] == 'P' and not is_future_option:
                long_put_short_openings = \
                    _long_put_exercise_short_openings(
                        trades, det, underlying, underlying_alias_map
                    )
            if is_future_option:
                source_topf = 'Topf2'
            elif det['putCall'] == 'P' and not put_lot_matches:
                source_topf = 'Topf2'  # put_nosell: premium only in Topf 2, no subtraction
            elif u_isin and u_isin in etf_isins and _effective_classification(u_isin) == 'anlage_so':
                source_topf = 'Anlage SO'
            elif (u_isin and u_isin in etf_isins
                  and _effective_classification(u_isin) == 'personengesellschaft'):
                source_topf = 'Personengesellschaft'
            elif u_isin and u_isin in etf_isins and _effective_classification(u_isin) not in ('no_invstg', 'personengesellschaft', 'anlage_so'):
                source_topf = 'KAP-INV'
            else:
                source_topf = 'Topf1'
            # Stillhalterprämie row → always Topf 2
            debug_rows.append({
                'dateTime': det['assignment_date'], 'reportDate': det['assignment_date'],
                'symbol': det['symbol'], 'description': f'Stillhalterprämie ({pc_label}, BMF Rn. {"26" if det["putCall"] == "C" else "33"})',
                'isin': u_isin,
                'assetCategory': det.get('assetCategory') or 'OPT',
                'subCategory': '',
                'buySell': '', 'quantity': str(det['quantity']),
                'transactionType': 'Stillhalter', 'currency': '',
                'tradePrice': 0, 'cost': 0, 'proceeds': 0,
                'fifoPnlRealized': 0, 'fxRateToBase': 0,
                'pnl_eur': round(det['premium_eur'], 5),
                'topf': 'Topf2',
                'strike': det['strike'], 'expiry': det['expiry'],
                'putCall': det['putCall'], 'multiplier': '',
                'underlyingSymbol': underlying,
                'source': 'stillhalter_korrektur',
            })
            for cover in put_covers[id(det)]:
                fill = cover['fill']
                if _effective_classification(
                        (fill.get('isin') or '').strip()) == 'anlage_so':
                    # Der Anlage-SO-Teil kennt nur angediente Käufe.
                    put_cover_review.append(_uncorrected_put_cover(det, cover))
                    continue
                claim = (id(fill), 'P')
                _correction_lot_claims[claim] = (
                    _correction_lot_claims.get(claim, 0.0) + cover['shares'])
                symbol = _canon_symbol(_stock_symbol_for_matching(
                    fill, underlying_alias_map), underlying_alias_map)
                pending_stk_corrections.setdefault(symbol, []).append({
                    'premium_per_share_raw': cover['premium_per_share_raw'],
                    'remaining_shares': cover['shares'],
                    'side': 'P',
                    'target_buysell': 'BUY',
                    'row_oids': {id(fill)},
                    'cost_neutral': True,
                    'raw_underlying': underlying_raw,
                    'currency': det.get('currency', ''),
                })
            # Queue stock trade correction (skip put_nosell — no stock trade to fix)
            if source_topf == 'Topf2':
                continue
            mult = det.get('multiplier', 100)
            total_shares = det['quantity'] * mult
            if total_shares > 0:
                premium_per_share_raw = det['premium_raw'] / total_shares
                if det['putCall'] == 'P':
                    basis_corrections = \
                        _put_assignment_match_basis_corrections(
                            det, put_lot_matches, premium_per_share_raw,
                            restore_full_basis=(
                                source_topf == 'KAP-INV'
                                and len(_cy_put_assignment_series.get((
                                    underlying,
                                    ((det.get('assignment_date') or '')[:10]
                                     or (det.get(
                                         'assignment_trade_date') or '')[:10]),
                                ), ())) == 1
                            ),
                        )
                    for match in put_lot_matches:
                        basis_correction = basis_corrections.get(id(match), {})
                        match_premium_per_share_raw = basis_correction.get(
                            'correction_per_share_raw'
                        )
                        exercise_backed_shares = \
                            _claim_long_put_exercise_short_shares(
                                match, long_put_short_openings,
                                _long_put_short_claims
                            )
                        correction_shares = match['shares']
                        if not match_premium_per_share_raw:
                            # Bei Ratio-/Debit-Spreads kann die Long-Put-Prämie
                            # die Lot-Basis über den Short-Put-Strike anheben.
                            # Nur der zeit- und mengengenau belegte Short-Anteil
                            # darf dann die normale Kostenheuristik übersteuern.
                            correction_shares = exercise_backed_shares
                            if correction_shares <= 0:
                                # Basis zum Strike bleibt still, eine Basis
                                # deutlich darüber wird Prüffall.
                                review_item = _put_lot_above_strike_review(
                                    det, underlying, match,
                                    premium_per_share_raw)
                                if review_item:
                                    _put_lots_above_strike.append(review_item)
                                continue
                            if not _short_cover_pnl_carries_premium(
                                    match, det, premium_per_share_raw):
                                # Exercise-Beleg vorhanden, aber der Lot-PnL
                                # trägt die Prämie nicht → kein Override, die
                                # Prämie bleibt eingebettet. Sichtbarer
                                # Prüffall statt stillem Doppelabzug.
                                stillhalter_corrections_dropped.append({
                                    'underlying': underlying,
                                    'leftover_shares': correction_shares,
                                    'leftover_raw': premium_per_share_raw
                                    * correction_shares,
                                    'reason': 'long_put_exercise_pnl_mismatch',
                                })
                                print(f"  (!) WARNUNG: Long-Put-Exercise-Beleg für "
                                      f"{underlying} passt nicht zum realisierten "
                                      f"Cover-PnL des Short-Lots. Korrektur nicht "
                                      f"angewendet, Prämie bleibt ggf. im Aktien-PnL "
                                      f"eingebettet — bitte Trades pruefen.")
                                continue
                            match_premium_per_share_raw = premium_per_share_raw
                        invstg_basis_extra_per_share_raw = (
                            safe_float(basis_correction.get(
                                'invstg_basis_extra_per_share_raw'), 0.0)
                        )
                        match_cost = match.get('cost')
                        if match_cost is not None and match['shares'] > 0:
                            match_cost *= correction_shares / match['shares']
                        _record_split_adjustment(
                            stock_split_adjustments, det, underlying,
                            dict(match, shares=correction_shares),
                            match_premium_per_share_raw, 'same_year')
                        # Ab hier Stücke der Verkaufszeile: nach einem Split
                        # (Issue #98) verteilt sich dieselbe Korrektur auf
                        # mehr bzw. weniger Aktien.
                        split_factor = match.get('split_factor', 1.0)
                        row_correction_shares = correction_shares * split_factor
                        row_premium_per_share_raw = (
                            match_premium_per_share_raw / split_factor)
                        row_invstg_extra_per_share_raw = (
                            invstg_basis_extra_per_share_raw / split_factor)
                        # Row-Identität der Zielzeile: Long-Lots werden per SELL,
                        # gedeckte Short-Lots per BUY realisiert. cost-präferiert
                        # bleiben fremde Same-Day-Trades unangetastet.
                        put_row_oids = _claim_stock_rows_for_date(
                            trades, underlying, match['close_date'],
                            row_correction_shares, _correction_lot_claims,
                            buysell=match.get('target_buysell', 'SELL'),
                            prefer_cost=match_cost,
                            claim_side='P', alias_map=underlying_alias_map,
                            option_currency=det.get('currency'),
                            raw_underlying=underlying_raw,
                            prefer_transaction_id=match.get(
                                'closing_transaction_id') or None,
                            allow_zero_pnl_filter=_is_proven_break_even_stk_close,
                        )
                        pending_stk_corrections.setdefault(underlying, []).append({
                            'premium_per_share_raw': row_premium_per_share_raw,
                            'remaining_shares': row_correction_shares,
                            'close_date': match['close_date'],
                            'side': 'P',
                            'invstg_basis_extra_per_share_raw':
                                row_invstg_extra_per_share_raw,
                            'row_oids': put_row_oids or None,
                            'target_buysell': match.get('target_buysell', 'SELL'),
                            'raw_underlying': underlying_raw,
                            'currency': det.get('currency', ''),
                        })
                        _cy_tageskurs_put_lots.setdefault(
                            underlying, []).append({
                                'date_str': match.get('open_date', ''),
                                'close_date': match.get('close_date', ''),
                                'shares': row_correction_shares,
                                'correction_per_share_raw':
                                    row_premium_per_share_raw,
                                'premium_per_share_raw':
                                    premium_per_share_raw / split_factor,
                                'invstg_basis_extra_per_share_raw':
                                    row_invstg_extra_per_share_raw,
                                'currency': det.get('currency', ''),
                            })
                else:
                    # Anteilige Quellen-Kaskade statt binärer Gates (Audit F1 +
                    # Codex-Findings 1–3): Jede Call-Andienung wird quantity-genau
                    # in Ziele aufgelöst; offene Shorts sind kein Fehler.
                    _split_review = []
                    call_targets, open_short_shares, unresolved_shares = \
                        _resolve_call_assignment_targets(
                            trades, closed_lots_for_put_basis, det, underlying,
                            total_shares, consumed=_correction_lot_claims,
                            alias_map=underlying_alias_map,
                            split_index=stock_split_index,
                            review=_split_review,
                        )
                    _record_split_review(
                        _split_review, det, underlying, total_shares,
                        stillhalter_corrections_dropped, stock_split_adjustments)
                    for tgt in call_targets:
                        _record_split_adjustment(
                            stock_split_adjustments, det, underlying, tgt,
                            premium_per_share_raw, 'same_year')
                        # Stücke der Zielzeile (Split zwischen Andienung und
                        # Cover, Issue #98).
                        split_factor = tgt.get('split_factor', 1.0)
                        pending_stk_corrections.setdefault(underlying, []).append({
                            'premium_per_share_raw':
                                premium_per_share_raw / split_factor,
                            'remaining_shares': tgt['shares'] * split_factor,
                            'close_dates': tgt['close_dates'],
                            'side': 'C',
                            'target_buysell': tgt['target_buysell'],
                            'row_oids': tgt.get('row_oids'),
                            'raw_underlying': underlying_raw,
                            'currency': det.get('currency', ''),
                        })
                    if open_short_shares > 0:
                        stillhalter_open_short.append({
                            'underlying': underlying,
                            'shares': open_short_shares,
                            'premium_raw': premium_per_share_raw * open_short_shares,
                            'assignment_date': (det.get('assignment_date') or '')[:10],
                        })
                        print(f"  (i) Stillhalter {underlying}: Short aus Call-Andienung "
                              f"({open_short_shares:g} Stück) am Jahresende noch offen — "
                              f"Aktien-PnL unrealisiert, keine Korrektur nötig. Beim "
                              f"Folgejahr-Lauf dieses XML per --history laden, damit die "
                              f"Prämie dort nicht doppelt versteuert wird.")
                    if unresolved_shares > 0:
                        # Keine Evidenz in Lots ODER trades (Anomalie) → bisheriger
                        # SELL-Fallback; läuft kontrolliert in dropped + Warnung.
                        call_dates = sorted({
                            (det.get('assignment_date') or '')[:10],
                            (det.get('assignment_trade_date') or '')[:10],
                        } - {''})
                        pending_stk_corrections.setdefault(underlying, []).append({
                            'premium_per_share_raw': premium_per_share_raw,
                            'remaining_shares': unresolved_shares,
                            'close_dates': call_dates,
                            'side': 'C',
                            'target_buysell': 'SELL',
                            'raw_underlying': underlying_raw,
                            'currency': det.get('currency', ''),
                        })

        if _put_lots_above_strike:
            # Kein Abzug, aber auch kein stilles Übergehen: ein am selben Tag
            # zugekauftes Lot kann das Andienungs-Lot verdrängen, ein Reverse
            # Split ohne Kapitalmaßnahmen-Daten die Stückzahlen verfälschen
            # (Issue #98). Beides gehört in den Prüffall.
            stillhalter_corrections_dropped.extend(_put_lots_above_strike)
            for item in _put_lots_above_strike:
                _warn_put_lot_above_strike(item)
        for item in put_cover_review:
            print(f"  (!) WARNUNG: {item['underlying']}: Put-Andienung vom "
                  f"{item['assignment_date']} deckt einen Aktien-Short, Prämie "
                  f"nicht herausgerechnet; bitte prüfen.")
        stillhalter_corrections_dropped.extend(put_cover_review)

        # Apply pending corrections to stock trade debug_rows
        # IBKR embeds the premium in the stock's cost basis → cost too low, G/V too high.
        # We add the premium back to cost and subtract from fifoPnlRealized.
        # Also track gain/loss split per trade (same pattern as cross-year, Issue #23).
        stk_gain_corr_cy = 0.0
        stk_loss_corr_cy = 0.0
        etf_gain_corr_cy = 0.0
        etf_loss_corr_cy = 0.0
        nv_gain_corr_cy = 0.0  # no_invstg ETP correction → Topf 2
        nv_loss_corr_cy = 0.0
        partnership_gain_corr_cy = 0.0  # LP/PTP correction → Topf 2
        partnership_loss_corr_cy = 0.0
        _etf_by_isin_corr_cy = {}

        for row in debug_rows:
            if row.get('source') != 'trades' or row.get('assetCategory') != 'STK':
                continue
            row_symbol_raw = _stock_symbol_for_matching(
                row, underlying_alias_map)
            row_symbol = _canon_symbol(row_symbol_raw, underlying_alias_map)
            if not row_symbol or row_symbol not in pending_stk_corrections:
                continue
            qty = abs(safe_float(row.get('quantity', '0'), 0))
            if qty <= 0:
                continue
            original_pnl_eur = row['pnl_eur']
            total_correction_raw = 0.0
            total_invstg_basis_extra_raw = 0.0
            # Put- (Kostenbasis-) und Call-Korrekturen (Erlösseite) zählen getrennte
            # Quantity-Budgets: dieselben Shares tragen legitim BEIDE Prämien, wenn
            # die Aktie per Put-Andienung gekauft und per Call-Andienung verkauft
            # wurde (Audit-Finding F1b, IWM-Fall).
            remaining_by_side = {'P': qty, 'C': qty}
            cost_neutral_raw = 0.0
            for corr in pending_stk_corrections[row_symbol]:
                side = corr.get('side', 'P')
                if corr['remaining_shares'] <= 0 or remaining_by_side[side] <= 0:
                    continue
                if not _correction_matches_row(corr, row):
                    continue
                # Review F1: OID-lose Korrekturen duerfen ueber die Alias-
                # Bruecke keine Row in fremder Waehrung treffen (Praemie ist
                # in Options-Waehrung; Roh-Feld-Mathe waere ein Waehrungsmix).
                if (corr.get('row_oids') is None
                        and row_symbol_raw != corr.get('raw_underlying', row_symbol_raw)
                        and not _alias_currency_ok(row.get('currency'), corr.get('currency'))):
                    continue
                shares = min(remaining_by_side[side], corr['remaining_shares'])
                total_correction_raw += corr['premium_per_share_raw'] * shares
                if corr.get('cost_neutral'):
                    cost_neutral_raw += corr['premium_per_share_raw'] * shares
                total_invstg_basis_extra_raw += safe_float(
                    corr.get('invstg_basis_extra_per_share_raw'), 0.0
                ) * shares
                corr['remaining_shares'] -= shares
                remaining_by_side[side] -= shares
            if total_correction_raw > 0:
                correction_eur = _apply_stillhalter_row_correction(
                    row, total_correction_raw, base_currency, usd_to_eur_rates,
                    cost_change=math.copysign(
                        total_correction_raw - cost_neutral_raw, row['cost']))
                if total_invstg_basis_extra_raw > 0:
                    row['invstg_basis_adjustment_raw'] = (
                        safe_float(row.get('invstg_basis_adjustment_raw'), 0.0)
                        + total_invstg_basis_extra_raw
                    )
                    invstg_put_basis_adjustments.append({
                        'symbol': row.get('symbol', ''),
                        'isin': row.get('isin', ''),
                        'report_date': (row.get('reportDate')
                                        or row.get('dateTime') or '')[:10],
                        'amount_raw': total_invstg_basis_extra_raw,
                        'amount_eur': correction_eur * (
                            total_invstg_basis_extra_raw
                            / total_correction_raw
                        ),
                        'source': 'same_year_put',
                    })

                # Per-trade gain/loss split (Issue #23 pattern)
                row_isin = row.get('isin', '')
                _row_cls = _effective_classification(row_isin) if row_isin else None
                bucket, from_gain, from_loss = _split_stillhalter_correction(
                    correction_eur, original_pnl_eur, _row_cls,
                    bool(row_isin and row_isin in etf_isins))
                if bucket == 'anlage_so':
                    # Anlage-SO-Override (Issue #51): Keine Aggregation auf
                    # stocks/ETF-Pools. Die debug_row ist bereits korrigiert
                    # (Zeilen oben); Anlage-SO-PnL-Korrektur läuft per Lot im
                    # Anlage-SO-Build via _so_premium_lookup.
                    pass
                elif bucket == 'etf':
                    etf_gain_corr_cy += from_gain
                    etf_loss_corr_cy += from_loss
                    if row_isin not in _etf_by_isin_corr_cy:
                        _etf_by_isin_corr_cy[row_isin] = {'gain': 0.0, 'loss': 0.0}
                    _etf_by_isin_corr_cy[row_isin]['gain'] += from_gain
                    _etf_by_isin_corr_cy[row_isin]['loss'] += from_loss
                elif bucket == 'no_invstg':
                    # no_invstg-ETNs/Schuldverschreibungen wurden im Trade-Loop in
                    # options_gain/loss gebucht (Topf 2). Der Prämie-Zusatz oben
                    # addiert die Prämie erneut zu options_gain → hier raus-
                    # korrigieren, sonst wäre Topf 2 doppelt erfasst und ohne
                    # Zweig würde fälschlich Topf 1 (stocks) belastet.
                    nv_gain_corr_cy += from_gain
                    nv_loss_corr_cy += from_loss
                elif bucket == 'partnership':
                    partnership_gain_corr_cy += from_gain
                    partnership_loss_corr_cy += from_loss
                    p_item = ensure_partnership_tax_item(row_isin)
                    p_item['observed_trade_pnl_eur'] -= correction_eur
                    p_item['observed_trade_gain_eur'] -= from_gain
                    p_item['observed_trade_loss_eur'] -= from_loss
                else:
                    stk_gain_corr_cy += from_gain
                    stk_loss_corr_cy += from_loss

        # Nicht zugeordnete Korrekturen sichtbar machen (Audit-Finding F1c): die
        # Prämie ist bereits in Topf 2 gebucht, aber im Aktien-/ETF-PnL noch
        # eingebettet → ohne Gegen-Korrektur Doppelversteuerung. Niemals still
        # verwerfen.
        for _underlying, _corrs in pending_stk_corrections.items():
            _leftover_raw = sum(c['premium_per_share_raw'] * c['remaining_shares']
                                for c in _corrs if c['remaining_shares'] > 0)
            if _leftover_raw > 0.01:
                _leftover_shares = sum(c['remaining_shares'] for c in _corrs
                                       if c['remaining_shares'] > 0)
                stillhalter_corrections_dropped.append({
                    'underlying': _underlying,
                    'leftover_shares': _leftover_shares,
                    'leftover_raw': _leftover_raw,
                })
                print(f"  (!) WARNUNG: Stillhalter-Korrektur für {_underlying} nicht "
                      f"vollständig zugeordnet: {_leftover_raw:,.2f} (Handelswährung) auf "
                      f"{_leftover_shares:g} Stück ohne passende Verkaufszeile. Die Prämie "
                      f"bleibt im Aktien-PnL eingebettet (potenzielle Doppelversteuerung) — "
                      f"bitte Trades des Underlyings prüfen.")

        # Apply per-trade gain/loss split (replaces old pauschal: stocks_gain -= stk_premium)
        stocks_gain -= stk_gain_corr_cy
        stocks_loss -= stk_loss_corr_cy
        etf_invstg_gain -= etf_gain_corr_cy
        etf_invstg_loss -= etf_loss_corr_cy
        options_gain -= nv_gain_corr_cy + partnership_gain_corr_cy
        options_loss -= nv_loss_corr_cy + partnership_loss_corr_cy
        # Shadow-Tracking (Plausibilitätscheck + Topf-2-Aufschlüsselung) synchron halten:
        # no_invstg_gain/loss und partnership_gain/loss speisen den
        # GUI-Plausibilitätscheck gegen pnl_summary.csv, topf2_by_category die
        # „Aufschlüsselung Topf 2" im Report. Ohne diese Sync zeigt die
        # Aufschlüsselung eine Summe, die den Topf-2-Saldo übersteigt.
        no_invstg_gain -= nv_gain_corr_cy
        no_invstg_loss -= nv_loss_corr_cy
        partnership_gain -= partnership_gain_corr_cy
        partnership_loss -= partnership_loss_corr_cy
        if 'Crypto/Commodity ETPs' in topf2_by_category:
            topf2_by_category['Crypto/Commodity ETPs']['gain'] -= nv_gain_corr_cy
            topf2_by_category['Crypto/Commodity ETPs']['loss'] -= nv_loss_corr_cy
        if PARTNERSHIP_TOPF2_LABEL in topf2_by_category:
            topf2_by_category[PARTNERSHIP_TOPF2_LABEL]['gain'] -= partnership_gain_corr_cy
            topf2_by_category[PARTNERSHIP_TOPF2_LABEL]['loss'] -= partnership_loss_corr_cy
        for _isin, _adj in _etf_by_isin_corr_cy.items():
            if _isin in etf_by_isin:
                etf_by_isin[_isin]['gain'] -= _adj['gain']
                etf_by_isin[_isin]['loss'] -= _adj['loss']

        price_source = "tradePrice" if has_trade_price else "closePrice (Näherung)"
        parts = []
        if stk_premium > 0:
            parts.append(f"{stk_premium:,.2f} von Aktien")
        if etf_premium > 0:
            parts.append(f"{etf_premium:,.2f} von ETF/KAP-INV")
        if future_option_premium > 0:
            parts.append(f"{future_option_premium:,.2f} von Future-Optionen")
        if put_nosell_premium > 0:
            parts.append(f"{put_nosell_premium:,.2f} Put-Andienung (Aktie nicht verkauft)")
        print(f"Stillhalterprämien: {stillhalter_count} Assignments, {stillhalter_premium_eur:,.2f} EUR → Topf 2 ({', '.join(parts)}) (Quelle: {price_source}).")
    if stillhalter_unmatched:
        print(f"  (!) WARNUNG: {len(stillhalter_unmatched)} Assignment(s) — der ursprüngliche Optionsverkauf "
              f"(ExchTrade SELL) wurde nicht gefunden. Vermutlich in einem Vorjahr eröffnet. "
              f"Ohne diesen kann die Stillhalterprämie nicht berechnet und von Topf 1 (Aktien) "
              f"nach Topf 2 (Sonstiges) verschoben werden. Vorjahres-XMLs per --history laden.")

    # --- Stillhalter-Zufluss: SELL-to-open Prämien (§11 EStG, BMF Rn. 25) ---
    # When a short option is SOLD to open, the premium is taxable income (Zufluss)
    # in the year of sale — regardless of when the position is closed.
    # IBKR shows fifoPnlRealized=0 for opening trades; the PnL only appears at close.
    # We detect unclosed SELL-to-open positions and add their premiums as Zufluss income.
    # Positions closed in the same year are already captured via fifoPnlRealized on the close.

    zufluss_premium_eur = 0.0
    zufluss_count = 0
    zufluss_details = []
    prior_zufluss_details = []

    transfer_events = option_transfers['shorts_in'] + option_transfers['outs']
    series_events, all_sell_open_keys = _collect_option_series_events(
        trades, tax_year, transfer_events)

    current_zufluss_by_key = {}
    open_short_lots = []
    transfer_zufluss_details = []
    option_transfer_assignments = []

    def _record_transfer_assignment(sell, close, take, _close_take, _exact):
        # Andienung eines übertragenen Shorts: IBKR bucht die fortgeführte
        # Kostenbasis (die beim abgebenden Konto zugeflossene Prämie) in den
        # Basiswert. Ohne den Verkauf in diesem Konto bleibt das ein Prüffall.
        transfer = sell.get('_transfer_in')
        close_day = parse_date(close.get('reportDate') or close.get('dateTime')
                               or close.get('tradeDate'))
        if (not transfer or close.get('transactionType') != 'BookTrade'
                or _option_buy_close_is_realized(close)
                or not close_day or close_day.year != tax_year):
            return
        option_transfer_assignments.append({
            'account_id': account_id,
            'symbol': sell.get('symbol') or sell.get('description') or '',
            'conid': sell.get('conid', ''),
            'quantity': take,
            'date': str(close_day),
            'trade_date': (close.get('dateTime') or close.get('tradeDate') or '')[:10],
            'close_symbol': close.get('symbol', ''),
            'strike': close.get('strike', ''), 'expiry': close.get('expiry', ''),
            'putCall': close.get('putCall', ''),
            'from_account': transfer['from_account'],
            'transfer_date': transfer['transfer_date'],
        })

    def _record_open_short(key, sell, open_qty, premium_eur=0.0):
        # Evidence for the preview, including prior-year sales. No second
        # reconstruction from net trades or position cost basis.
        lot = {
            'account_id': account_id, 'conid': sell.get('conid'),
            'currency': sell.get('currency'), 'category': key[0],
            'date': sell.get('reportDate') or sell.get('tradeDate'),
            'quantity': open_qty, 'premium_eur': premium_eur,
        }
        transfer = sell.get('_transfer_in')
        if transfer:
            # Prämie beim abgebenden Konto zugeflossen, nicht hier.
            lot.update(transferred=True, from_account=transfer['from_account'],
                       transfer_date=transfer['transfer_date'])
        open_short_lots.append(lot)

    def _add_current_zufluss(key, sell, open_qty, record_open=True,
                             transferred_to=None):
        fx = safe_float(sell.get('fxRateToBase'))
        if not math.isfinite(fx) or fx <= 0:
            raise FxCurrencyError(
                f"Eröffnungsverkauf {sell.get('symbol')} am {_option_day(sell)} "
                "ohne Wechselkurs. Bitte fxRateToBase oder die Tageskurse der "
                "Flex Query („Include Currency Rates?“) ergänzen."
            )
        price = safe_float(sell.get('tradePrice'))
        if price <= 0 or not math.isfinite(price):
            raise IncompleteReportError(
                f"Eröffnungsverkauf {sell.get('symbol')} am {_option_day(sell)} "
                "ohne Ausführungspreis. Bitte Trades mit tradePrice exportieren, "
                "damit die Stillhalterprämien vollständig berechnet werden können."
            )
        components = _premium_components_for_consumed_sell(
            sell, open_qty, int(safe_float(sell.get('multiplier'), 100)),
            base_currency, usd_to_eur_rates
        )
        if components is None:
            raise IncompleteReportError("Offene Stillhalterprämie nicht berechenbar.")
        if record_open:
            _record_open_short(key, sell, open_qty, components['premium_eur'])
        acc = current_zufluss_by_key.setdefault(key, {
            'first_sell': sell,
            'quantity': 0,
            'premium_raw': 0.0,
            'commission_raw': 0.0,
            'premium_eur': 0.0,
            'fx_weighted': 0.0,
            'transferred_quantity': 0,
            'transferred_to': set(),
        })
        acc['quantity'] += open_qty
        if transferred_to is not None:
            # Abgegeben, Position bleibt im anderen Konto offen.
            acc['transferred_quantity'] += open_qty
            acc['transferred_to'].add(transferred_to or '?')
        acc['premium_raw'] += components['premium_raw']
        acc['commission_raw'] += components['commission_raw']
        acc['premium_eur'] += components['premium_eur']
        acc['fx_weighted'] += components['fx_weighted']
        sd = parse_date(sell.get('dateTime') or sell.get('tradeDate'))
        first_sd = parse_date(acc['first_sell'].get('dateTime') or acc['first_sell'].get('tradeDate'))
        if sd and (first_sd is None or sd < first_sd):
            acc['first_sell'] = sell

    def _add_prior_zufluss_detail(key, sell, close_qty):
        multiplier = safe_float(sell.get('multiplier'), 100)
        # Geladene Verkäufe zählen im Verkaufsjahr mit ganzzahligem
        # Multiplikator (_add_current_zufluss), der Abzug muss dazu passen.
        # Bei Eröffnungen aus Closed Lots steht die Prämie fest.
        if not sell.get('_open_rate_eur') or multiplier.is_integer():
            multiplier = int(multiplier)
        components = _premium_components_for_consumed_sell(
            sell, close_qty, multiplier, base_currency, usd_to_eur_rates
        )
        if components is None:
            return
        prior_zufluss_details.append({
            'symbol': sell.get('symbol') or sell.get('description') or f"{key[1]} {key[2]} {key[3]} {key[4]}",
            'underlyingSymbol': key[1],
            'strike': key[2],
            'expiry': key[3],
            'putCall': key[4],
            'quantity': close_qty,
            'premium_eur': components['premium_eur'],
            'premium_raw': components['net_premium_raw'],
            'commission_raw': components['commission_raw'],
            'fx_to_base': components['fx_weighted'] / close_qty if close_qty else 1.0,
            'currency': sell.get('currency', ''),
            'multiplier': multiplier,
            'avg_price': (components['premium_raw'] / (close_qty * multiplier)
                          if close_qty else 0),
            'sell_date': str(parse_date(sell.get('dateTime') or sell.get('tradeDate'))) if parse_date(sell.get('dateTime') or sell.get('tradeDate')) else '',
            'sell_year': parse_date(sell.get('dateTime') or sell.get('tradeDate')).year if parse_date(sell.get('dateTime') or sell.get('tradeDate')) else tax_year - 1,
            'from_closed_lot': bool(sell.get('_open_rate_eur')),
            'type': 'prior_year_correction',
        })

    unconsumed_openings = []

    def _record_prior_open(key, sell, open_qty):
        # Eine aus dem Closed Lot rekonstruierte Eröffnung ist geschlossen,
        # also kein Bestand. Bleibt sie übrig, passt die Schließung nicht zu
        # ihr und ihre Prämie ist nicht abgezogen: Prüffall.
        if sell.get('_open_rate_eur'):
            unconsumed_openings.append((key, sell, open_qty))
        else:
            _record_open_short(key, sell, open_qty)

    # FIFO ueber die Series-Historie (Mechanik + Doku: _run_zufluss_fifo).
    # Effekte laufen ueber die beiden Closures; occ_rename_matches trackt
    # Familien-Fallback-Zuordnungen fuer Konsole/GUI.
    occ_rename_matches = _run_zufluss_fifo(
        series_events, tax_year,
        on_prior_close=_add_prior_zufluss_detail,
        on_current_open=_add_current_zufluss,
        on_prior_open=_record_prior_open,
        on_consume=_record_transfer_assignment,
        # Schließungen übertragener Shorts: _transfer_close_adjustments.
        on_transfer_open=lambda key, sell, qty: _record_open_short(key, sell, qty),
        # Im Steuerjahr verkauft und abgegeben: Zufluss hier, kein Bestand.
        on_transfer_out=lambda key, sell, qty, out: _add_current_zufluss(
            key, sell, qty, record_open=False,
            transferred_to=out['_transfer_out']['to_account']),
    )

    if option_transfer_assignments:
        # Ein übertragener Short hat hier keinen Verkauf; der Hinweis, das
        # Vorjahres-XML zu ergänzen, hilft dann nicht. Prüffall bleibt
        # option_transfer_assignments.
        assigned = {(a['close_symbol'], a['strike'], a['expiry'], a['putCall'],
                     a['trade_date'])
                    for a in option_transfer_assignments}
        stillhalter_unmatched[:] = [
            u for u in stillhalter_unmatched
            if (u.get('symbol'), u.get('strike'), u.get('expiry'), u.get('putCall'),
                (u.get('dateTime') or '')[:10]) not in assigned]

    if occ_rename_matches:
        labels = []
        for match in occ_rename_matches:
            if match.get('match_type') == 'split':
                labels.append(
                    f"{match['sell_symbol']} -> {match['close_symbol']} "
                    f"({match['quantity']:g} -> {match['close_quantity']:g})"
                )
            else:
                labels.append(
                    f"{match['sell_underlying']} -> {match['close_underlying']}"
                )
        matched_series = ", ".join(sorted(set(labels)))
        print(f"  (i) Kapitalmassnahme erkannt: {len(occ_rename_matches)} Glattstellung(en) "
              f"dem Original-SELL zugeordnet ({matched_series}). "
              f"Verhindert Doppelerfassung der Stillhalterpraemie.")

    for key, acc in current_zufluss_by_key.items():
        if acc['quantity'] <= 0 or acc['premium_raw'] == 0:
            continue
        sell = acc['first_sell']
        mult = int(safe_float(sell.get('multiplier'), 100))
        net_premium_raw = acc['premium_raw'] + acc['commission_raw']
        premium_eur = acc['premium_eur']
        fx_to_base = acc['fx_weighted'] / acc['quantity'] if acc['quantity'] else 1.0
        sell_date = parse_date(sell.get('dateTime') or sell.get('tradeDate'))

        zufluss_premium_eur += premium_eur
        zufluss_count += 1

        zufluss_details.append({
            'symbol': sell.get('symbol') or sell.get('description') or f"{key[1]} {key[2]} {key[3]} {key[4]}",
            'underlyingSymbol': key[1],
            'strike': key[2],
            'expiry': key[3],
            'putCall': key[4],
            'quantity': acc['quantity'],
            'premium_eur': premium_eur,
            'premium_raw': net_premium_raw,
            'commission_raw': acc['commission_raw'],
            'fx_to_base': fx_to_base,
            'currency': sell.get('currency', ''),
            'multiplier': mult,
            'avg_price': acc['premium_raw'] / (acc['quantity'] * mult) if (acc['quantity'] and mult) else 0,
            'sell_date': str(sell_date) if sell_date else '',
            'sell_year': sell_date.year if sell_date else tax_year,
            'transferred_quantity': acc['transferred_quantity'],
            'transferred_to': ', '.join(sorted(acc['transferred_to'])),
            'type': 'sell_to_open',
        })

    if zufluss_premium_eur > 0:
        options_gain += zufluss_premium_eur
        add_topf2_detail('Stillhalterprämien', zufluss_premium_eur)
        print(f"Stillhalter-Zufluss: {zufluss_count} offene Position(en), "
              f"{zufluss_premium_eur:,.2f} EUR Prämien → Topf 2 (§11 EStG).")

        # Add zufluss premiums to trade details
        for det in zufluss_details:
            pc_label = 'Call' if det['putCall'] == 'C' else 'Put'
            underlying = det.get('underlyingSymbol') or (det['symbol'].split()[0] if det['symbol'] else '')
            debug_rows.append({
                'dateTime': det.get('sell_date', ''), 'reportDate': det.get('sell_date', ''),
                'symbol': det['symbol'],
                'description': (
                    f'Zufluss-Prämie ({pc_label}, §11 EStG, '
                    + (f"{det['transferred_quantity']:g} Stk. an Konto "
                       f"{det['transferred_to']} übertragen"
                       if det.get('transferred_quantity') else 'offene Position')
                    + ')'),
                'isin': '', 'assetCategory': 'OPT', 'subCategory': '',
                'buySell': 'STO', 'openClose': 'O',
                'quantity': str(det['quantity']),
                'transactionType': 'Zufluss',
                'currency': det.get('currency', ''),
                'tradePrice': det.get('avg_price', 0),
                'cost': 0,
                'proceeds': det.get('premium_raw', 0),
                'ibCommission': det.get('commission_raw', 0),
                'fifoPnlRealized': det.get('premium_raw', 0),
                'fxRateToBase': det.get('fx_to_base', 0),
                'pnl_eur': round(det['premium_eur'], 5),
                'topf': 'Topf2',
                'strike': det['strike'], 'expiry': det['expiry'],
                'putCall': det['putCall'],
                'multiplier': str(det.get('multiplier', '')),
                'underlyingSymbol': underlying,
                'source': 'zufluss',
            })

    # --- Vorjahres-Stillhalter-Korrektur (Zuflussprinzip) ---
    # When --history XMLs are loaded, we find SELL-to-open from prior years that were
    # closed in the current tax year. IBKR's fifoPnlRealized on the close includes the
    # prior-year premium — but that premium was already taxable in the selling year.
    # We subtract the premium to avoid double-counting.

    prior_zufluss_correction_eur = sum(d['premium_eur'] for d in prior_zufluss_details)

    if prior_zufluss_correction_eur > 0:
        # Subtract prior-year premium from current PnL (already taxed in prior year)
        options_gain -= prior_zufluss_correction_eur
        add_topf2_detail('Stillhalterprämien', -prior_zufluss_correction_eur)
        print(f"Vorjahres-Stillhalter-Korrektur: {len(prior_zufluss_details)} Position(en), "
              f"-{prior_zufluss_correction_eur:,.2f} EUR (Prämie bereits im Verkaufsjahr versteuert).")

        for det in prior_zufluss_details:
            pc_label = 'Call' if det['putCall'] == 'C' else 'Put'
            underlying = det.get('underlyingSymbol') or (det['symbol'].split()[0] if det['symbol'] else '')
            debug_rows.append({
                'dateTime': det.get('sell_date', ''), 'reportDate': det.get('sell_date', ''),
                'symbol': det['symbol'],
                'description': (
                    f'Vorjahres-Zufluss-Korrektur ({pc_label}, Prämie '
                    + (f'gehört ins Verkaufsjahr {det["sell_year"]}, Eröffnung '
                       'laut Closed Lot)' if det['from_closed_lot'] else
                       f'{det["sell_year"]} bereits versteuert)')),
                'isin': '', 'assetCategory': 'OPT', 'subCategory': '',
                'buySell': '', 'openClose': '',
                'quantity': str(det['quantity']),
                'transactionType': 'Zufluss-Korrektur',
                'currency': det.get('currency', ''),
                'tradePrice': det.get('avg_price', 0),
                'cost': 0,
                'proceeds': -det.get('premium_raw', 0),
                'ibCommission': -det.get('commission_raw', 0),
                'fifoPnlRealized': -det.get('premium_raw', 0),
                'fxRateToBase': det.get('fx_to_base', 0),
                'pnl_eur': round(-det['premium_eur'], 5),
                'topf': 'Topf2',
                'strike': det['strike'], 'expiry': det['expiry'],
                'putCall': det['putCall'],
                'multiplier': str(det.get('multiplier', '')),
                'underlyingSymbol': underlying,
                'source': 'zufluss_korrektur',
            })

    # --- Fehlende Vorjahres-XMLs erkennen ---
    # BUY-close (Glattstellung/Verfall) ohne matching SELL-to-open = Vorjahr fehlt
    # all_sell_open_keys contains current-year and prior-year openings from history.

    # --- Übertragene Shorts: Prämie beim abgebenden Konto zugeflossen ---
    # Abgezogen ist sie schon an der Schließung (_transfer_close_adjustments);
    # hier nur Nachweis und Summe, aufgeteilt nach Lot-Anteil.
    for match in transfer_close['matches']:
        close, sell, key = match['close'], match['sell'], match['key']
        trade_raw = transfer_close['pnl_raw'].get(id(close), 0.0)
        trade_eur = transfer_correction_eur_by_trade.get(id(close), 0.0)
        share = match['premium_raw'] / trade_raw if trade_raw else 0.0
        transfer = sell['_transfer_in']
        open_day = match['open_day']
        transfer_zufluss_details.append({
            'symbol': sell.get('symbol') or sell.get('description') or f"{key[1]} {key[2]} {key[3]} {key[4]}",
            'underlyingSymbol': key[1],
            'strike': key[2],
            'expiry': key[3],
            'putCall': key[4],
            'quantity': match['quantity'],
            'premium_eur': trade_eur * share,
            'premium_raw': match['premium_raw'],
            'currency': sell.get('currency', ''),
            'close_date': _option_day(close),
            'sell_date': str(open_day) if open_day else '',
            'sell_year': open_day.year if open_day else tax_year,
            'from_account': transfer['from_account'],
            'transfer_date': transfer['transfer_date'],
            'open_estimated': match['open_estimated'],
            'evidence': match['evidence'],
            'lot_unmatched': match['lot_unmatched'],
            'type': 'transfer_correction',
        })
    transfer_premium_correction_eur = sum(transfer_correction_eur_by_trade.values())
    if transfer_premium_correction_eur:
        print(f"Übertrags-Korrektur: {len(transfer_zufluss_details)} Lot-Anteil(e) "
              f"übertragener Shorts geschlossen, -{transfer_premium_correction_eur:,.2f} "
              "EUR (Prämie beim abgebenden Konto zugeflossen).")

    # Belegte Optionsüberträge für Hinweise und Mehrkonten-Abgleich.
    # Fehlt der Eröffnungstag im Übertrag, belegt ihn die Closed-Lot-Zeile
    # einer Glattstellung (_transfer_close_adjustments).
    proven_open = {id(m['sell']): m['open_day'] for m in transfer_close['matches']
                   if m['evidence'] == 'closed_lot' and m['open_day']}
    option_transfers_in = []
    for event in option_transfers['shorts_in'] + option_transfers['longs_in']:
        transfer = event['_transfer_in']
        proven = proven_open.get(id(event)) if transfer['open_estimated'] else None
        option_transfers_in.append({
            'account_id': account_id,
            'from_account': transfer['from_account'],
            'transfer_date': transfer['transfer_date'],
            'open_date': proven.isoformat() if proven else event['tradeDate'],
            'symbol': event.get('symbol') or event.get('description') or '',
            'conid': event.get('conid', ''),
            'side': 'short' if event['buySell'] == 'SELL' else 'long',
            'quantity': abs(safe_float(event['quantity'])),
            'open_estimated': transfer['open_estimated'] and not proven,
            'fx_estimated': transfer['fx_estimated'] or transfer['fx_missing'],
            'cost_known': transfer['cost_known'],
        })

    zufluss_unmatched = _detect_zufluss_unmatched(
        trades, tax_year, all_sell_open_keys, transfer_events)
    # Belege nur für tatsächlich zugeordnete Eröffnungen.
    unconsumed_ids = {id(sell) for _, sell, _ in unconsumed_openings}
    prior_openings_from_lots = [
        item for row, item in zip(reconstructed_openings, prior_openings_from_lots)
        if id(row) not in unconsumed_ids]
    zufluss_unmatched.extend({
        'symbol': sell.get('symbol') or sell.get('description') or '',
        'underlyingSymbol': key[1], 'strike': key[2], 'expiry': key[3],
        'putCall': key[4], 'quantity': open_qty,
    } for key, sell, open_qty in unconsumed_openings)

    if zufluss_unmatched:
        print(f"  (!) WARNUNG: {len(zufluss_unmatched)} Glattstellung(en) ohne Eröffnungs-SELL. "
              f"Die Option wurde in einem Vorjahr verkauft (Prämie kassiert). Ohne das Vorjahres-XML "
              f"kann die Zufluss-Korrektur nicht angewendet werden (Prämie wird doppelt versteuert).")

    # Schließt und eröffnet eine Ausführung zugleich (C;O) und lässt sich der
    # eröffnende Anteil nicht aus cost/fifoPnlRealized ablesen, läuft sie als
    # reine Schließung; ein dabei eröffneter Short fehlt im Zufluss.
    option_close_open_unresolved = _option_close_open_unresolved(trades, tax_year)
    if option_close_open_unresolved:
        print(f"  (!) WARNUNG: {len(option_close_open_unresolved)} Options-Ausführung(en) "
              f"schließen und eröffnen zugleich (C;O), die Aufteilung ist nicht belegbar. "
              f"Ein dabei eröffneter Short fehlt im Zufluss der Stillhalterprämie.")

    # --- Cross-Year Put-Assignment Korrektur (BMF Rn. 33) ---
    # When a put was assigned in a PRIOR year, the stock was acquired at Strike.
    # IBKR reduced the cost basis by the premium (Strike - Premium).
    # The premium counts in the year of the option sale (§20 Abs.1 Nr.11).
    # When the stock is sold in the CURRENT year, we must correct IBKR's PnL
    # by removing the premium effect (making the stock loss bigger / gain smaller).
    # Unlike same-year assignments, we do NOT add to options_gain (already taxed).

    prior_put_assignments = [t for t in trades
                             if t.get('assetCategory') == 'OPT'
                             and t.get('transactionType') == 'BookTrade'
                             and t.get('buySell') == 'BUY'
                             and t.get('putCall') == 'P'
                             and abs(safe_float(t.get('fifoPnlRealized'))) < 0.01
                             and (d := parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))) is not None
                             and d.year < tax_year]

    # Ohne CorporateActions-Sektion bleibt ein Split zwischen Andienung und
    # Verkauf unsichtbar (Issue #98): die Stückzahlen passen dann nicht, und
    # ohne Lot-Basis über dem Strike fällt das nicht auf. Alle echten Exporte
    # haben die Sektion; fehlt sie, gibt es einen Hinweis (Notice in ui_model
    # 'corporate_actions_missing'). Kontoweise gezählt wie closed_lot_coverage.
    _stock_assignment_count = sum(
        1 for a in opt_assignments if a.get('assetCategory') == 'OPT'
    ) + len(prior_put_assignments)
    _ca_missing = corporate_actions_section == 'missing'
    corporate_actions_coverage = {
        'section_missing': 1 if _ca_missing else 0,
        'stock_assignments_without_section':
            _stock_assignment_count if _ca_missing else 0,
    }
    if corporate_actions_coverage['stock_assignments_without_section']:
        print(f"  WARNUNG: {_stock_assignment_count} Aktien-Andienung(en), "
              f"aber keine CorporateActions-Sektion im Export: Aktiensplits "
              f"zwischen Andienung und Verkauf sind nicht erkennbar.")

    # Build FIFO lots per underlying symbol from prior-year put assignments
    from collections import deque
    put_assignment_lots = {}  # {symbol: deque of quantity-capped basis corrections}
    # Immutable snapshots for the later Tageskurs pass.  Both maps carry the
    # exact correction derived from the matched CLOSED_LOT, not just a premium.
    _xy_tageskurs_lots = {}
    cross_year_put_corrections = []
    cross_year_put_total = 0.0
    _xy_closed_lots = [
        lot for lot in _alias_closed_lots
        if lot.get('assetCategory') == 'STK'
        and (d := parse_date(lot.get('reportDate') or lot.get('dateTime')))
        and d.year == tax_year
    ]
    _xy_closed_lot_claims = {}

    # Gate fuer die Cross-Year-Warnung: verbleibende Steuerjahr-Lot-Shares pro
    # (Symbol, openDate). None = keine closed_lots.csv vorhanden (Gate aus).
    # _xy_closed_lots traegt bereits den Filter STK + Steuerjahr.
    _xy_closed_share_remaining = None
    if os.path.exists(_alias_cl_path):
        _xy_closed_share_remaining = {}
        for lot in _xy_closed_lots:
            # Key-Ableitung identisch zum trades-Loop und put_assignment_lots:
            # underlyingSymbol NICHT splitten (Klassen-Aktien wie 'BRK B'),
            # nur der symbol-Fallback wird gesplittet. Kanonisierung (Issue #83)
            # auf beiden Seiten, damit 'CONd'-Lots das Underlying 'CON' treffen.
            sym = _canon_symbol(
                _stock_symbol_for_matching(lot, underlying_alias_map),
                underlying_alias_map)
            open_date = (lot.get('openDateTime') or '')[:10]
            qty = abs(safe_float(lot.get('quantity'), 0))
            if not sym or not open_date or qty <= 0:
                continue
            key = (sym, open_date)
            _xy_closed_share_remaining[key] = _xy_closed_share_remaining.get(key, 0) + qty

    # Issue #54: Bei mehreren Andienungen derselben Series werden die Original-Sells
    # FIFO konsumiert (aelteste zuerst), nicht als Durchschnitt verteilt. State pro
    # Series wird zwischen den Iterationen weitergetragen. Andienungen werden zeitlich
    # sortiert, damit die fruehere Andienung die aelteren Sells bekommt.
    # Sort-Key: dateTime → tradeDate → reportDate (analog zum Filter oben).
    prior_put_assignments_sorted = sorted(
        prior_put_assignments,
        key=lambda t: (t.get('dateTime', '') or t.get('tradeDate', '') or t.get('reportDate', '') or '')
    )
    _xy_put_assignment_series = defaultdict(set)
    for _assignment in prior_put_assignments_sorted:
        _assignment_underlying = _canon_symbol(
            _assignment.get('underlyingSymbol', ''), underlying_alias_map
        )
        _assignment_date = (
            _assignment.get('dateTime') or _assignment.get('tradeDate')
            or _assignment.get('reportDate') or ''
        )[:10]
        _series_identity = (
            _assignment.get('assetCategory', ''),
            safe_float(_assignment.get('strike'), 0),
            (_assignment.get('expiry') or '')[:10],
        )
        _xy_put_assignment_series[
            (_assignment_underlying, _assignment_date)
        ].add(_series_identity)
    # series_key umfasst die stabile Underlying-Aliasgruppe — verschiedene
    # Aktien mit gleicher strike/expiry-Kombination bleiben getrennt, ein
    # belegter Tickerwechsel (OLD→NEW) dagegen teilt denselben FIFO-State.
    _prior_put_series_state = {}  # {(a_cat, underlying, strike, expiry): originals_state_list}

    for a in prior_put_assignments_sorted:
        strike = a.get('strike')
        expiry = a.get('expiry')
        a_cat = a.get('assetCategory')
        a_qty = abs(int(safe_float(a.get('quantity'))))
        mult = int(safe_float(a.get('multiplier'), 100))
        underlying = a.get('underlyingSymbol', '')
        if not strike or not underlying or a_qty == 0:
            continue

        canonical_underlying = _canon_symbol(
            underlying, underlying_alias_map)
        series_key = (a_cat, canonical_underlying, strike, expiry)
        if series_key not in _prior_put_series_state:
            assign_qty_series = sum(
                abs(int(safe_float(t.get('quantity'))))
                for t in trades
                if t.get('assetCategory') == a_cat
                and t.get('transactionType') == 'BookTrade'
                and t.get('buySell') == 'BUY'
                and t.get('strike') == strike
                and t.get('expiry') == expiry
                and t.get('putCall') == 'P'
                and _symbols_equivalent(
                    t.get('underlyingSymbol', ''), underlying,
                    underlying_alias_map)
                and abs(safe_float(t.get('fifoPnlRealized'))) < 0.01
            )
            # Nur geladene Verkäufe: Rekonstruierte Eröffnungen wurden erst
            # im Steuerjahr geschlossen.
            _prior_put_series_state[series_key] = _get_open_option_sells(
                loaded_trades, a_cat, strike, expiry, 'P', assign_qty_series,
                underlying=underlying, alias_map=underlying_alias_map)

        originals_state = _prior_put_series_state[series_key]
        if not originals_state:
            # Kein Original-SELL auffindbar (fehlendes/lueckenhaftes History-XML,
            # Terms-aendernder Split zwischen Sell und Andienung): NICHT still
            # ueberspringen, WENN ein daraus entstandenes Aktien-Lot im Steuerjahr
            # geschlossen wurde: Dann bliebe die Praemie in dessen Kostenbasis
            # eingebettet und wuerde doppelt versteuert. Alte Andienungen ohne
            # aktuellen Closed-Lot-Bezug sind dagegen fuer diesen Bericht irrelevant
            # und duerfen keine irrefuehrende Warnung erzeugen.
            affects_current_sale = True
            if _xy_closed_share_remaining is not None:
                assignment_dates = [
                    ((a.get('dateTime') or a.get('tradeDate') or '')[:10]),
                    ((a.get('reportDate') or '')[:10]),
                ]
                affects_current_sale = any(
                    date_str
                    and _xy_closed_share_remaining.get(
                        (canonical_underlying, date_str), 0
                    ) > 0
                    for date_str in assignment_dates
                )
            if affects_current_sale:
                symbol = a.get('symbol', f"{strike} {expiry} P")
                print(f"  Stillhalter (Cross-Year): Kein Original-SELL gefunden für "
                      f"{symbol} {expiry} P — Vorjahres-History-XML pruefen")
                stillhalter_unmatched.append({
                    'symbol': symbol,
                    'strike': strike,
                    'expiry': expiry,
                    'putCall': 'P',
                    'quantity': a_qty,
                    'dateTime': a.get('dateTime', a.get('tradeDate', '')),
                    'type': 'cross_year',
                })
            continue

        premium_raw, commission_raw, fx_weighted, premium_eur, sells_consumed, consumed_qty = \
            _consume_open_sells_fifo(originals_state, a_qty, mult, base_currency, usd_to_eur_rates)

        if consumed_qty == 0 or premium_raw == 0:
            continue

        net_premium_raw = premium_raw + commission_raw
        assignment_shares = consumed_qty * mult
        fx_to_base = fx_weighted / consumed_qty if consumed_qty else 1.0  # nur Display

        premium_per_share_eur = premium_eur / assignment_shares if assignment_shares else 0
        a_date = parse_date(a.get('reportDate') or a.get('dateTime') or a.get('tradeDate'))

        premium_per_share_raw = net_premium_raw / assignment_shares if assignment_shares else 0
        # Aktien-Seite laeuft ueber das kanonische Symbol (Issue #83): die
        # STK-Rows/Lots tragen ggf. ein Handelsplatz-Suffix ('CONd'), das
        # Options-Underlying nicht ('CON'). Auch die Options-Seite verwendet
        # dieselbe belegte Aliasgruppe, damit Renames den Original-SELL finden.
        underlying_stk = _canon_symbol(underlying, underlying_alias_map)
        match_det = dict(a)
        match_det['assignment_date'] = (
            a.get('dateTime') or a.get('tradeDate') or '')[:10]
        match_det['assignment_trade_date'] = (
            a.get('tradeDate') or a.get('reportDate')
            or a.get('dateTime') or '')[:10]
        _split_review = []
        put_lot_matches = [
            match for match in _put_assignment_closed_lot_matches(
                _xy_closed_lots, match_det, underlying_stk,
                assignment_shares, consumed=_xy_closed_lot_claims,
                alias_map=underlying_alias_map, review=_split_review,
            )
            if not match.get('is_short_lot')
        ]
        _record_split_review(
            _split_review, dict(match_det, premium_raw=net_premium_raw),
            underlying_stk, assignment_shares,
            stillhalter_corrections_dropped, stock_split_adjustments)
        if not put_lot_matches:
            continue

        shares = sum(match['shares'] for match in put_lot_matches)
        u_isin_xy = symbol_to_isin.get(underlying_stk, '')
        u_cls_xy = _effective_classification(u_isin_xy) if u_isin_xy else None
        # Personengesellschaften (USO/UNG) stehen zwar in etf_isins, sind aber
        # keine InvStG-Fonds — der KAP-INV-Basis-Restore darf dort nicht
        # greifen (ihre Korrekturen laufen in Topf 2).
        restore_full_basis = bool(
            u_isin_xy and u_isin_xy in etf_isins
            and u_cls_xy not in (
                'no_invstg', 'personengesellschaft', 'anlage_so')
            and len(_xy_put_assignment_series.get((
                underlying_stk,
                (match_det.get('assignment_date') or '')[:10],
            ), ())) == 1
        )
        basis_corrections = _put_assignment_match_basis_corrections(
            match_det, put_lot_matches, premium_per_share_raw,
            restore_full_basis=restore_full_basis,
        )
        if underlying_stk not in put_assignment_lots:
            put_assignment_lots[underlying_stk] = deque()
        for match in put_lot_matches:
            basis_correction = basis_corrections.get(id(match), {})
            correction_per_share_raw = basis_correction.get(
                'correction_per_share_raw', 0.0
            )
            if correction_per_share_raw <= 0:
                review_item = _put_lot_above_strike_review(
                    match_det, underlying_stk, match, premium_per_share_raw)
                if review_item:
                    stillhalter_corrections_dropped.append(review_item)
                    _warn_put_lot_above_strike(review_item)
                continue
            invstg_basis_extra_per_share_raw = safe_float(
                basis_correction.get(
                    'invstg_basis_extra_per_share_raw'), 0.0
            )
            _record_split_adjustment(
                stock_split_adjustments, match_det, underlying_stk, match,
                correction_per_share_raw, 'cross_year')
            # Verkaufszeilen stehen in Stücken nach einem Split (Issue #98).
            split_factor = match.get('split_factor', 1.0)
            entry = {
                'date': a_date,
                'shares_remaining': match['shares'] * split_factor,
                'premium_per_share_eur': premium_per_share_eur / split_factor,
                'premium_per_share_raw': premium_per_share_raw / split_factor,
                'correction_per_share_raw':
                    correction_per_share_raw / split_factor,
                'invstg_basis_extra_per_share_raw':
                    invstg_basis_extra_per_share_raw / split_factor,
                'strike': strike,
                'year': a_date.year if a_date else 0,
                # Review F1: fuer den Waehrungs-Guard bei Alias-vermittelten
                # Matches (Praemie ist in Options-Waehrung).
                'currency': a.get('currency', ''),
                'raw_underlying': underlying,
                # Schlussdatum des gematchten Lots: bindet die Korrektur an
                # den Verkauf, zu dem das Lot gehört. Nach einem Split tragen
                # Lots desselben Assignments verschiedene Stückwerte (#98).
                'close_date': match.get('close_date', ''),
                'closing_transaction_id': match.get(
                    'closing_transaction_id', ''),
            }
            put_assignment_lots[underlying_stk].append(entry)
            # Immutable snapshot for the later Tageskurs pass.
            _xy_tageskurs_lots.setdefault(underlying_stk, []).append({
                'date_str': match.get('open_date', ''),
                'close_date': match.get('close_date', ''),
                'shares': entry['shares_remaining'],
                'correction_per_share_raw': entry['correction_per_share_raw'],
                'premium_per_share_raw': entry['premium_per_share_raw'],
                'invstg_basis_extra_per_share_raw':
                    entry['invstg_basis_extra_per_share_raw'],
                'currency': a.get('currency', ''),
            })
        # Anlage-SO-Lookup für cross-year (Issue #51)
        # Schlüssel sind die Eröffnungstage der gematchten Lots, denn der
        # Anlage-SO-Teil sucht über das openDateTime des Lots. Der Matcher
        # akzeptiert Andienungs- und Handelstag; der Buchungstag (reportDate)
        # liegt bei Verfall am Freitag oft erst am Montag.
        if u_isin_xy and _effective_classification(u_isin_xy) == 'anlage_so':
            for so_open_date in sorted({
                    match.get('open_date', '') for match in put_lot_matches
                    } - {''}):
                so_key = (underlying_stk, so_open_date)
                _so_premium_lookup.setdefault(
                    so_key, {'shares': 0, 'premium_eur': 0.0})
                # Prämie und Stückzahl auf denselben Umfang beziehen: alle
                # Stücke der Andienung, deren Prämie per FIFO belegt ist. Mit
                # nur den im Steuerjahr verkauften Stücken als Nenner zöge
                # ein Teilverkauf die ganze Prämie ab.
                _so_premium_lookup[so_key]['shares'] += assignment_shares
                _so_premium_lookup[so_key]['premium_eur'] += premium_eur

    # Shorts aus Vorjahres-Calls: dieselben Einträge, Ziel ist die Eindeckung
    # (BUY) statt des Verkaufs.
    call_short_lot_raw = defaultdict(list)
    for item in prior_call_shorts:
        lot, call = item['lot'], item['call']
        if _effective_classification((lot.get('isin') or '').strip()) == 'anlage_so':
            # Der Anlage-SO-Teil kennt nur Prämien aus Puts.
            prior_call_short_review.append(_uncorrected_call_short(lot, call))
            continue
        shares = abs(safe_float(lot.get('quantity')))
        per_share = item['premium_raw'] / shares
        symbol = _canon_symbol(_stock_symbol_for_matching(
            lot, underlying_alias_map), underlying_alias_map)
        factor = lot.get('_split_factor', 1.0)
        _record_split_adjustment(
            stock_split_adjustments,
            dict(call, assignment_date=(call.get('dateTime') or '')[:10]), symbol,
            {'split_factor': factor, 'shares': shares / factor,
             'split_events': lot.get('_split_events'), 'symbol': lot.get('symbol')},
            per_share * factor, 'cross_year')
        call_short_lot_raw[_transfer_lot_key(lot)].append(item['premium_raw'])
        put_assignment_lots.setdefault(symbol, deque()).append({
            'putCall': 'C',
            'date': parse_date(call.get('reportDate') or call.get('dateTime')),
            'shares_remaining': shares,
            # Der Optionsverkauf kann vor der geladenen Historie liegen.
            'premium_per_share_eur': None,
            'premium_per_share_raw': per_share,
            'correction_per_share_raw': per_share,
            'invstg_basis_extra_per_share_raw': 0.0,
            'strike': call.get('strike'),
            'year': item['year'],
            'currency': lot.get('currency', ''),
            'raw_underlying': call.get('underlyingSymbol', ''),
            'close_date': (lot.get('reportDate') or lot.get('dateTime') or '')[:10],
            'closing_transaction_id': lot.get('closingTransactionID') or '',
        })
    for review_item in prior_call_short_review:
        print(f"  (!) WARNUNG: {review_item['underlying']}: Short aus der "
              f"Call-Andienung vom {review_item['assignment_date']} eingedeckt, "
              f"Prämie nicht herausgerechnet; bitte prüfen.")
    stillhalter_corrections_dropped.extend(prior_call_short_review)

    # Apply corrections to STK sells (Puts) and short covers (Calls) in tax_year
    if put_assignment_lots:
        # Sort lots FIFO per symbol
        for sym in put_assignment_lots:
            put_assignment_lots[sym] = deque(sorted(put_assignment_lots[sym], key=lambda x: x['date'] or ''))

        cross_year_put_total = 0.0

        # Zielzeilen der Durchgänge unten. Ihre Reihenfolge in trades.csv ist
        # nicht chronologisch und darf die Zuordnung nicht bestimmen.
        _xy_sell_rows = []
        for t in trades:
            report_date = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
            if not report_date or report_date.year != tax_year:
                continue
            if t.get('assetCategory') != 'STK':
                continue
            if t.get('buySell') not in ('SELL', 'BUY'):
                continue
            pnl_str = t.get('fifoPnlRealized')
            if not pnl_str or (
                    float(pnl_str) == 0
                    and not _is_proven_break_even_stk_close(t)):
                continue

            sym_raw = _stock_symbol_for_matching(
                t, underlying_alias_map)
            sym = _canon_symbol(sym_raw, underlying_alias_map)
            if sym not in put_assignment_lots:
                continue
            _xy_sell_rows.append({
                'trade': t, 'sym': sym, 'sym_raw': sym_raw,
                'close_date': (t.get('reportDate') or t.get('dateTime')
                               or '')[:10],
                'transaction_id': (t.get('transactionID') or '').strip(),
                'remaining': abs(int(safe_float(t.get('quantity')))),
            })

        # Drei Durchgaenge: (1) exakte closingTransactionID des Lots,
        # (2) Schlussdatum des Lots, (3) FIFO-Fallback fuer Reste.
        for match_mode in ('tx_id', 'date', 'fifo'):
            for sell in _xy_sell_rows:
                t = sell['trade']
                sym = sell['sym']
                sym_raw = sell['sym_raw']
                remaining = sell['remaining']

                for lot in put_assignment_lots[sym]:
                    if remaining <= 0:
                        break
                    if lot['shares_remaining'] <= 0:
                        continue
                    if t.get('buySell') != (
                            'BUY' if lot.get('putCall') == 'C' else 'SELL'):
                        continue
                    lot_tx = (lot.get('closing_transaction_id') or '').strip()
                    if match_mode == 'tx_id':
                        if not lot_tx or lot_tx != sell['transaction_id']:
                            continue
                    elif match_mode == 'date':
                        if lot.get('close_date') != sell['close_date']:
                            continue
                    # Review F1: Alias-vermitteltes Match nur bei kompatibler
                    # Waehrung (Praemie in Options-Waehrung vs. Row-Rohfelder).
                    if (sym_raw != lot.get('raw_underlying', sym_raw)
                            and not _alias_currency_ok(t.get('currency'),
                                                       lot.get('currency'))):
                        continue
                    consumed = min(remaining, lot['shares_remaining'])
                    # correction_eur wird erst in der debug_rows-Schleife unten gesetzt:
                    # der tatsaechliche EUR-Betrag haengt vom FX-Kurs des Aktienverkaufs
                    # ab, nicht vom Options-Verkaufskurs (premium_per_share_eur).
                    cross_year_put_corrections.append({
                        'symbol': sym,
                        'shares': consumed,
                        'premium_per_share': lot['premium_per_share_eur'],
                        'premium_per_share_raw': lot['premium_per_share_raw'],
                        'correction_per_share_raw':
                            lot['correction_per_share_raw'],
                        'invstg_basis_extra_per_share_raw':
                            lot['invstg_basis_extra_per_share_raw'],
                        'correction_eur': 0.0,
                        'currency': lot.get('currency', ''),
                        'raw_underlying': lot.get('raw_underlying', ''),
                        'assignment_year': lot['year'],
                        'strike': lot['strike'],
                        'putCall': lot.get('putCall', 'P'),
                        # Zielzeile: nur dieser Verkauf erhält die Korrektur.
                        'row_oid': id(t),
                    })
                    lot['shares_remaining'] -= consumed
                    remaining -= consumed
                sell['remaining'] = remaining

        if cross_year_put_corrections:
            # Correct stock debug_rows in-place AND derive the pool adjustment from the
            # actual per-row EUR delta — exact same pattern as the same-year
            # pending_stk_corrections block (Issue #23). Earlier this block subtracted
            # premium_per_share_eur (premium at the option-sell FX rate) from stocks_gain
            # while the debug_row used premium_per_share_raw × fx_stock_sale. With a
            # cross-year put those FX rates differ, so the Topf-1 saldo (GUI) drifted away
            # from the Trade-Details sum (Excel). Deriving the pool adjustment from
            # correction_eur = original_pnl_eur − row['pnl_eur'] keeps them identical.
            # IBKR cost = strike×qty − premium (embedded). Restore to strike×qty.
            stk_gain_corr = 0.0
            stk_loss_corr = 0.0
            etf_gain_corr = 0.0
            etf_loss_corr = 0.0
            nv_gain_corr = 0.0  # no_invstg ETP correction → Topf 2
            nv_loss_corr = 0.0
            partnership_gain_corr = 0.0  # LP/PTP correction → Topf 2
            partnership_loss_corr = 0.0
            _etf_by_isin_corr_xy = {}

            _xy_pending = {}  # {symbol: [{correction_per_share_raw, remaining_shares, corr_ref}]}
            for c in cross_year_put_corrections:
                _xy_pending.setdefault(c['symbol'], []).append({
                    'correction_per_share_raw':
                        c['correction_per_share_raw'],
                    'invstg_basis_extra_per_share_raw':
                        c['invstg_basis_extra_per_share_raw'],
                    'remaining_shares': c['shares'],
                    # Interne Zielidentität, nicht im Audit ausgeben.
                    'row_oid': c.pop('row_oid', None),
                    'corr_ref': c,
                })
            for row in debug_rows:
                if row.get('source') != 'trades' or row.get('assetCategory') != 'STK':
                    continue
                # Puts korrigieren nur SELL-Rows, Calls nur die Eindeckung
                # (BUY) ihres Shorts, sonst greift eine Row der Gegenseite
                # desselben Symbols die Korrektur ab.
                row_side = {'SELL': 'P', 'BUY': 'C'}.get(row.get('buySell'))
                if row_side is None:
                    continue
                # Key-Ableitung identisch zum trades-Loop (sym) und put_assignment_lots:
                # underlyingSymbol NICHT splitten, sonst verfehlt 'BRK B' den
                # _xy_pending-Eintrag und die Korrektur bleibt stumm bei 0.
                row_symbol_raw = _stock_symbol_for_matching(
                    row, underlying_alias_map)
                row_symbol = _canon_symbol(row_symbol_raw, underlying_alias_map)
                if not row_symbol or row_symbol not in _xy_pending:
                    continue
                qty = abs(safe_float(row.get('quantity', '0'), 0))
                if qty == 0:
                    continue
                original_pnl_eur = row['pnl_eur']
                total_correction_raw = 0.0
                total_invstg_basis_extra_raw = 0.0
                remaining = qty
                _row_corr_refs = []  # [(cross_year_put_corrections-Eintrag, chunk_raw)]
                for corr in _xy_pending[row_symbol]:
                    if (corr['remaining_shares'] <= 0
                            or corr['corr_ref']['putCall'] != row_side):
                        continue
                    if (corr.get('row_oid') is not None
                            and row.get('_trade_oid') is not None
                            and corr['row_oid'] != row['_trade_oid']):
                        continue
                    # Review F1: keine Alias-Bruecke in fremde Waehrung
                    # (analog zum Sell-Loop oben).
                    _corr_ref = corr['corr_ref']
                    if (row_symbol_raw != _corr_ref.get('raw_underlying', row_symbol_raw)
                            and not _alias_currency_ok(row.get('currency'),
                                                       _corr_ref.get('currency'))):
                        continue
                    consumed = min(remaining, corr['remaining_shares'])
                    chunk_raw = consumed * corr['correction_per_share_raw']
                    total_correction_raw += chunk_raw
                    total_invstg_basis_extra_raw += consumed * safe_float(
                        corr.get('invstg_basis_extra_per_share_raw'), 0.0
                    )
                    _row_corr_refs.append((corr['corr_ref'], chunk_raw))
                    corr['remaining_shares'] -= consumed
                    remaining -= consumed
                    if remaining <= 0:
                        break
                if total_correction_raw > 0:
                    # Pool-Anpassung aus dem tatsächlichen Row-Delta ableiten
                    # (gain/loss-Split-Logik identisch zum Same-Year-Block).
                    correction_eur = _apply_stillhalter_row_correction(
                        row, total_correction_raw, base_currency, usd_to_eur_rates,
                        cost_change=(-total_correction_raw if row_side == 'C'
                                     else None))
                    if total_invstg_basis_extra_raw > 0:
                        row['invstg_basis_adjustment_raw'] = (
                            safe_float(
                                row.get('invstg_basis_adjustment_raw'), 0.0
                            ) + total_invstg_basis_extra_raw
                        )
                        invstg_put_basis_adjustments.append({
                            'symbol': row.get('symbol', ''),
                            'isin': row.get('isin', ''),
                            'report_date': (row.get('reportDate')
                                            or row.get('dateTime') or '')[:10],
                            'amount_raw': total_invstg_basis_extra_raw,
                            'amount_eur': correction_eur * (
                                total_invstg_basis_extra_raw
                                / total_correction_raw
                            ),
                            'source': 'cross_year_put',
                        })
                    # Tatsaechlichen EUR-Korrekturbetrag (stock_fx) anteilig auf die
                    # konsumierten cross_year_put_corrections-Eintraege verteilen, damit
                    # Box-Gesamt, Einzelzeilen, Pool-Reduktion und Plausibilitaetscheck-
                    # Add-Back exakt dieselbe Basis haben (Codex P2).
                    for _ref, _chunk_raw in _row_corr_refs:
                        _ref['correction_eur'] += correction_eur * (
                            _chunk_raw / total_correction_raw)
                    row_isin = row.get('isin', '')
                    _row_cls = _effective_classification(row_isin) if row_isin else None
                    bucket, from_gain, from_loss = _split_stillhalter_correction(
                        correction_eur, original_pnl_eur, _row_cls,
                        bool(row_isin and row_isin in etf_isins))
                    if bucket == 'anlage_so':
                        # Anlage-SO-Override (Issue #51): Keine Aggregation auf
                        # stocks/ETF-Pools. Korrektur läuft per Lot im Anlage-SO-Build.
                        pass
                    elif bucket == 'etf':
                        etf_gain_corr += from_gain
                        etf_loss_corr += from_loss
                        if row_isin not in _etf_by_isin_corr_xy:
                            _etf_by_isin_corr_xy[row_isin] = {'gain': 0.0, 'loss': 0.0}
                        _etf_by_isin_corr_xy[row_isin]['gain'] += from_gain
                        _etf_by_isin_corr_xy[row_isin]['loss'] += from_loss
                    elif bucket == 'no_invstg':
                        nv_gain_corr += from_gain
                        nv_loss_corr += from_loss
                    elif bucket == 'partnership':
                        partnership_gain_corr += from_gain
                        partnership_loss_corr += from_loss
                        p_item = ensure_partnership_tax_item(row_isin)
                        p_item['observed_trade_pnl_eur'] -= correction_eur
                        p_item['observed_trade_gain_eur'] -= from_gain
                        p_item['observed_trade_loss_eur'] -= from_loss
                    else:
                        stk_gain_corr += from_gain
                        stk_loss_corr += from_loss

            # NOT options_gain += ... (premium counts in the year of the option sale)
            stocks_gain -= stk_gain_corr
            stocks_loss -= stk_loss_corr
            etf_invstg_gain -= etf_gain_corr
            etf_invstg_loss -= etf_loss_corr
            options_gain -= nv_gain_corr + partnership_gain_corr
            options_loss -= nv_loss_corr + partnership_loss_corr
            # Shadow-Tracking synchron halten (analog current-year, s. dortigen Kommentar).
            no_invstg_gain -= nv_gain_corr
            no_invstg_loss -= nv_loss_corr
            partnership_gain -= partnership_gain_corr
            partnership_loss -= partnership_loss_corr
            if 'Crypto/Commodity ETPs' in topf2_by_category:
                topf2_by_category['Crypto/Commodity ETPs']['gain'] -= nv_gain_corr
                topf2_by_category['Crypto/Commodity ETPs']['loss'] -= nv_loss_corr
            if PARTNERSHIP_TOPF2_LABEL in topf2_by_category:
                topf2_by_category[PARTNERSHIP_TOPF2_LABEL]['gain'] -= partnership_gain_corr
                topf2_by_category[PARTNERSHIP_TOPF2_LABEL]['loss'] -= partnership_loss_corr
            for _isin, _adj in _etf_by_isin_corr_xy.items():
                if _isin in etf_by_isin:
                    etf_by_isin[_isin]['gain'] -= _adj['gain']
                    etf_by_isin[_isin]['loss'] -= _adj['loss']

            # cross_year_put_total = tatsaechlich von den Pools subtrahierter Betrag
            # (stock_fx) — NICHT die Praemie zum Options-Verkaufskurs. app.py nutzt
            # diesen Wert fuer die Cross-Year-Put-Box und den Plausibilitaetscheck-
            # Add-Back; beide muessen exakt der Pool-/Trade-Details-Korrektur entsprechen.
            cross_year_put_total = sum(c['correction_eur'] for c in cross_year_put_corrections)
            print(f"Cross-Year Andienungskorrektur: {len(cross_year_put_corrections)} Positionen, "
                  f"{cross_year_put_total:,.2f} EUR von PnL abgezogen (Prämie bereits in Vorjahr versteuert).")

    # Zuflussprinzip: cross-year premium aggregation
    # Combines three sources:
    # 1. Assignment in current year, SELL in prior year → subtract from current (existing)
    # 2. SELL-to-open unclosed in current year → add to current (zufluss_premium_eur, already applied above)
    # 3. Prior-year SELL closed in current year → subtract from current (prior_zufluss_correction_eur, already applied above)
    cross_year_premium_eur = sum(d['premium_eur'] for d in stillhalter_details if d['is_cross_year'])
    cross_year_by_year = {}
    for det in stillhalter_details:
        if det['is_cross_year']:
            yr = det['orig_sell_year']
            cross_year_by_year[yr] = cross_year_by_year.get(yr, 0) + det['premium_eur']
    # Add prior-year SELL-to-open corrections to cross_year_by_year (display only).
    # Do NOT add to cross_year_premium_eur — prior_zufluss_correction_eur is already
    # subtracted from options_gain in the block above (line ~1484). Aggregating it
    # here would cause the GUI's Zuflussprinzip toggle to subtract the same amount
    # a second time (Double-Dip in Z19).
    for det in prior_zufluss_details:
        yr = det['sell_year']
        cross_year_by_year[yr] = cross_year_by_year.get(yr, 0) + det['premium_eur']

    # --- PLAUSIBILITY: Raw Sums for Reconciliation ---
    # Use reportDate (booking date) for year assignment — Zuflussprinzip (§11 EStG)
    raw_div_base = sum(safe_float(f.get('amount')) for f in funds if f.get('activityCode') == 'DIV' and (d := parse_date(f.get('reportDate') or f.get('date'))) is not None and d.year == tax_year)
    raw_tax_base = sum(safe_float(f.get('amount')) for f in funds if (f.get('activityCode') in ['FRTAX', 'WHT'] or is_german_dividend_tax_row(f)) and (d := parse_date(f.get('reportDate') or f.get('date'))) is not None and d.year == tax_year)

    # 4. Dividends, Interest, and Withholding Tax
    dividends_eur = 0.0
    domestic_taxed_dividends_eur = 0.0
    interest_eur = 0.0  # Bond coupons, credit interest, Stückzinsen (abzugsfähig)
    debit_interest_eur = 0.0  # Margin-Sollzinsen, Leihgebühren, CFD-Finanzierung (NICHT abzugsfähig, §20 Abs. 9 EStG)
    cfd_interest_income_eur = 0.0   # nachrichtlich: CFD-Habenzinsen (in interest_eur enthalten)
    cfd_financing_cost_eur = 0.0    # nachrichtlich: CFD-Kosten (in debit_interest_eur enthalten)
    other_fees_eur = 0.0            # nachrichtlich: laufende Gebuehren/Umsatzsteuer (OFEE/STAX)
    fee_by_activity_code = {}       # {code: Summe EUR}
    unhandled_activity_codes = {}   # Cash-Buchungen ohne sichere automatische Behandlung
    withholding_tax_eur = 0.0
    domestic_withholding_tax_eur = 0.0

    german_dividend_tax_keys = {
        funds_match_key(f) for f in funds
        if is_german_dividend_tax_row(f)
    }

    # Auslaendische Quellensteuer wird je Kapitalertrag angerechnet (§32d
    # Abs. 5 EStG, BMF 14.05.2025 Rn. 148): gezahlte Steuer, gekuerzt um
    # Erstattungsansprueche. IBKR bucht Nachkorrekturen frueherer
    # Ausschuettungen (z.B. US-Fonds-Reklassifizierung im Februar) im
    # Steuerjahr. Sie gehoeren zur Anrechnung des Ausschuettungsjahres, nicht
    # zu Zeile 41 dieses Jahres (in echten Exporten drueckten solche
    # Erstattungen Z41 deutlich oder machten es negativ). Zuordnung ueber
    # IBKRs actionID, die Einbehalt,
    # Erstattung und Ausschuettung verbindet:
    # - actionID einer im Steuerjahr gebuchten Ausschuettung → Steuerjahr
    #   (auch am Jahreswechsel: Dividende vom 31.12. mit Buchung 02.01.);
    # - sonst gehoert die Gruppe zu einer frueheren Ausschuettung, wenn eine
    #   ihrer Zeilen ein Vorjahresdatum traegt (IBKR datiert Zweitkorrekturen
    #   teils auf den Buchungstag) oder wenn sie netto erstattet (einer
    #   Erstattung ging ein Einbehalt voraus, der nicht im Export steht);
    # - beides belegt das Jahr nur, wenn der Export das Steuerjahr
    #   lueckenlos ab 1. Januar abdeckt. Sonst kann die Ausschuettung im
    #   Steuerjahr vor Exportbeginn gebucht sein (Quartalsexport; auch eine
    #   Dividende vom 31.12., gebucht am 02.01.). Dann bleibt die Gruppe im
    #   Steuerjahr und wird Prueffall (withholding_year_unresolved);
    # - netto einbehaltene Steuer ohne Ausschuettung und ohne Vorjahresdatum
    #   (z.B. 871(m) auf Derivate) bleibt im Steuerjahr.
    # Ohne actionID: Vorjahresdatum und keine Ausschuettung mit gleicher
    # ISIN und gleichem date im Steuerjahr, ebenfalls nur bei Abdeckung ab
    # 1. Januar.
    _distribution_codes = ('DIV', 'PIL', 'INTR', 'CINT')
    _tax_year_funds = [
        f for f in funds
        if (d := parse_date(f.get('reportDate') or f.get('date')))
        is not None and d.year == tax_year
    ]
    current_year_distribution_keys = {
        ((f.get('isin') or '').strip(), (f.get('date') or '')[:10])
        for f in _tax_year_funds
        if f.get('activityCode') in _distribution_codes
    }
    current_year_distribution_actions = {
        (f.get('actionID') or '').strip() for f in _tax_year_funds
        if f.get('activityCode') in _distribution_codes
    } - {''}
    _orphan_withholding = defaultdict(list)
    for f in _tax_year_funds:
        action_id = (f.get('actionID') or '').strip()
        if (f.get('activityCode') in ('FRTAX', 'WHT') and action_id
                and action_id not in current_year_distribution_actions
                and not is_german_dividend_tax_row(f)):
            _orphan_withholding[action_id].append(f)
    _earlier_distribution_actions = {
        action_id for action_id, rows in _orphan_withholding.items()
        if any((d := parse_date(r.get('date'))) is not None
               and d.year < tax_year for r in rows)
        or sum(safe_float(r.get('amount')) for r in rows) > 0
    }
    funds_cover_year_start = covers_year_start(
        statement_coverage_from, tax_year)

    def _earlier_distribution(row, entitlement_date):
        # Korrektur einer Ausschuettung, die nicht im Export steht und
        # nach Datum oder Vorzeichen vor dem Steuerjahr liegt.
        if is_german_dividend_tax_row(row):
            return False
        action_id = (row.get('actionID') or '').strip()
        if action_id:
            return action_id in _earlier_distribution_actions
        return (entitlement_date is not None
                and entitlement_date.year < tax_year
                and ((row.get('isin') or '').strip(),
                     (row.get('date') or '')[:10])
                not in current_year_distribution_keys)

    def _is_prior_year_withholding(row, entitlement_date):
        return (funds_cover_year_start
                and _earlier_distribution(row, entitlement_date))

    def _is_unresolved_withholding(row, entitlement_date):
        return (not funds_cover_year_start
                and _earlier_distribution(row, entitlement_date))

    def _distribution_year(row):
        # Jahr der zugrunde liegenden Ausschuettung: fruehestes date der
        # actionID-Gruppe (Zweitkorrekturen tragen teils den Buchungstag).
        # None, wenn keine Zeile ein Vorjahresdatum traegt: dann ist nur
        # belegt, dass die Ausschuettung vor dem Steuerjahr lag.
        rows = _orphan_withholding.get((row.get('actionID') or '').strip(),
                                       [row])
        years = [d.year for r in rows
                 if (d := parse_date(r.get('date'))) is not None]
        return min(years) if years and min(years) < tax_year else None

    prior_year_withholding = []
    withholding_year_unresolved = []
    preview_distributions = {}

    def record_distribution(row, isin, day, amount, is_tax):
        # Keep each account separate through matching. Without an actionID,
        # an ISIN and entitlement date must identify a single distribution.
        action = (row.get('actionID') or '').strip()
        if not action and not (isin and day):
            return
        key = (isin, action, None if action else day)
        event = preview_distributions.setdefault(key, {
            'isin': isin, 'gross': 0.0, 'withheld': 0.0, 'refunded': 0.0,
            'unidentified_payments': 0,
        })
        if is_tax:
            event['withheld' if amount < 0 else 'refunded'] += abs(amount)
        else:
            event['gross'] += amount
            if not action and amount > 0:
                event['unidentified_payments'] += 1

    funds_processed = 0
    funds_skipped_year = 0

    def ensure_no_invstg_income(isin):
        if isin not in no_invstg_income_by_isin:
            info = get_etf_info(isin) or {}
            no_invstg_income_by_isin[isin] = {
                'ticker': info.get('ticker', isin[:12]),
                'name': info.get('name', ''),
                'div': 0.0,
                'wht': 0.0,
            }
        return no_invstg_income_by_isin[isin]

    for f in funds:
        code = f.get('activityCode')
        if not code and is_german_dividend_tax_row(f):
            code = 'FRTAX'
        # DIV = Dividends, PIL = Payment in Lieu (short dividends)
        # INTR = Bond Coupon/Interest, CINT = Credit Interest
        # INTP = Accrued Interest Paid (Stückzinsen)
        # DINT = Debit Interest (Margin-Sollzinsen, Leihgebühren, SYEP)
        # CFD = CFD-Zinsen und -Finanzierungskosten (vorzeichenabhaengig, s.u.)
        # FRTAX/WHT = Withholding Tax
        # Alles Weitere: siehe KNOWN_IGNORED_ACTIVITY_CODES (still uebersprungen)
        # bzw. FEE_ACTIVITY_CODES, MANUAL_REVIEW_ACTIVITY_CODES und der
        # Unbekannt-Guard nach der Umrechnung.
        if code in KNOWN_IGNORED_ACTIVITY_CODES:
            continue

        # Use reportDate (booking/settlement date) for tax year assignment:
        # Zuflussprinzip (§11 EStG), income is taxed when received. Exception:
        # foreign withholding corrections of prior-year distributions belong
        # to the credit of that year (see prior_year_withholding above).
        report_date = parse_date(f.get('reportDate') or f.get('date'))
        date = parse_date(f.get('date') or f.get('reportDate'))
        if not report_date or report_date.year != tax_year:
            funds_skipped_year += 1
            continue

        curr = f.get('currency')
        amount_eur = _stmtfund_value_eur(
            f, base_currency, usd_to_eur_rates)

        if code in FEE_ACTIVITY_CODES:
            # Laufende Gebuehren/Umsatzsteuer: nur nachrichtlich, nicht in der
            # Ertragsrechnung (§20 Abs. 9 EStG).
            other_fees_eur += amount_eur
            fee_by_activity_code[code] = fee_by_activity_code.get(code, 0.0) + amount_eur
            continue

        if code in MANUAL_REVIEW_ACTIVITY_CODES:
            # Eindeutig gematchte TTAX-Zeilen sind bereits trade-/lotgenau in
            # den Pools enthalten oder als offene Anschaffungsnebenkosten
            # vorgemerkt. Nur der Rest bleibt manueller Prueffall.
            if code == 'TTAX' and id(f) in transaction_tax_resolved_oids:
                continue
            register_unhandled_activity_code(
                unhandled_activity_codes, code, amount_eur,
                description=f.get('activityDescription', ''),
            )
            continue

        if code not in INCOME_ACTIVITY_CODES:
            # Unbekannter Buchungscode: nicht wortlos fallen lassen.
            register_unhandled_activity_code(
                unhandled_activity_codes, code, amount_eur,
                description=f.get('activityDescription', ''),
            )
            continue

        funds_processed += 1

        # Check if this is an InvStG ETF dividend/WHT
        # Anlage-SO-ETFs (auch via Override, Issue #51) landen hier NICHT, denn
        # Ausschüttungen auf physische Edelmetall-ETCs sind nicht als InvStG-
        # Fondsausschüttungen zu behandeln — sie fließen in reguläre Dividenden.
        is_etf_fund = False
        is_no_invstg = False
        is_partnership = False
        fund_isin = ''
        fund_cls = None
        _fund_isin_raw = f.get('isin', '').strip()
        if f.get('subCategory') == 'ETF' or (_fund_isin_raw and is_known_etf(_fund_isin_raw)):
            fund_isin = _fund_isin_raw
            if fund_isin:
                etf_isins.add(fund_isin)
                fund_cls = _effective_classification(fund_isin)
                is_no_invstg = fund_cls == 'no_invstg'
                is_partnership = fund_cls == 'personengesellschaft'
                if fund_cls not in ('no_invstg', 'personengesellschaft', 'anlage_so'):
                    is_etf_fund = True

        # Auslaendische Personengesellschaften (z.B. USO/UNG): kein InvStG
        # (§1 Abs. 3 Nr. 2), pragmatisch wie Topf 2 (§20 EStG) verrechnet und
        # parallel je ISIN fuer den K-1/K-3-Pruefhinweis protokolliert.
        is_reversal = 'reversal' in (f.get('activityDescription') or '').lower()
        if (code in _distribution_codes and not is_partnership
                and funds_match_key(f) not in german_dividend_tax_keys):
            record_distribution(f, _fund_isin_raw, date, amount_eur, False)
        if code == 'DIV':
            if is_etf_fund:
                etf_dividends_eur += amount_eur
                entry = ensure_etf_fund_entry(fund_isin, fund_cls)
                add_etf_distribution(entry, amount_eur, is_reversal)
                event = get_etf_wht_event(fund_isin, date, curr)
                event['gross_distribution_eur'] += (
                    amount_eur if is_reversal else max(amount_eur, 0.0))
                add_etf_wht_source(event, f, report_date)
            elif is_de_isin(f) and funds_match_key(f) in german_dividend_tax_keys:
                domestic_taxed_dividends_eur += amount_eur
            else:
                dividends_eur += amount_eur
                if is_no_invstg:
                    ensure_no_invstg_income(fund_isin)['div'] += amount_eur
                elif is_partnership:
                    item = ensure_partnership_tax_item(fund_isin)
                    item['observed_distributions_eur'] += amount_eur
                    item['observed_transactions'] += 1
        elif code == 'PIL':
            # Payment in Lieu: positive = received (long position lent out)
            # negative = paid (short position owes dividend)
            # Net with dividends as per German tax law
            if is_etf_fund:
                etf_dividends_eur += amount_eur
                entry = ensure_etf_fund_entry(fund_isin, fund_cls)
                add_etf_distribution(entry, amount_eur, is_reversal)
                event = get_etf_wht_event(fund_isin, date, curr)
                event['gross_distribution_eur'] += (
                    amount_eur if is_reversal else max(amount_eur, 0.0))
                add_etf_wht_source(event, f, report_date)
            elif is_de_isin(f) and funds_match_key(f) in german_dividend_tax_keys:
                domestic_taxed_dividends_eur += amount_eur
            else:
                dividends_eur += amount_eur
                if is_no_invstg:
                    ensure_no_invstg_income(fund_isin)['div'] += amount_eur
                elif is_partnership:
                    item = ensure_partnership_tax_item(fund_isin)
                    item['observed_distributions_eur'] += amount_eur
                    item['observed_transactions'] += 1
        elif code == 'DINT':
            # Margin-Sollzinsen, Leihgebühren, SYEP — NICHT abzugsfähig (§20 Abs. 9 EStG)
            # Werbungskosten bei Kapitalerträgen → nur Sparer-Pauschbetrag erlaubt
            debit_interest_eur += amount_eur
            if is_partnership:
                ensure_partnership_tax_item(fund_isin)
        elif code == 'CFD':
            # IBKR bucht unter diesem Code die Finanzierungsseite von CFDs, nicht
            # das Kursergebnis (das laeuft ueber die Trades mit assetCategory=CFD).
            # Habenzinsen (z.B. auf Short-CFDs) sind Kapitalertrag nach
            # §20 Abs. 1 Nr. 7 EStG → Topf 2. Finanzierungs- und Leihgebuehren
            # sind Werbungskosten und damit nach §20 Abs. 9 EStG nicht abziehbar
            # → gleicher nachrichtlicher Ausweis wie DINT.
            if amount_eur >= 0:
                interest_eur += amount_eur
                cfd_interest_income_eur += amount_eur
                if is_partnership:
                    item = ensure_partnership_tax_item(fund_isin)
                    item['observed_other_cash_eur'] += amount_eur
                    item['observed_transactions'] += 1
            else:
                debit_interest_eur += amount_eur
                cfd_financing_cost_eur += amount_eur
                if is_partnership:
                    ensure_partnership_tax_item(fund_isin)
        elif code in ['INTR', 'CINT', 'INTP']:
            # INTR = Bond Coupon/Interest, CINT = Credit Interest
            # INTP = Accrued interest paid (Stückzinsen — negative Einnahme, abzugsfähig)
            interest_eur += amount_eur
            if is_partnership:
                item = ensure_partnership_tax_item(fund_isin)
                item['observed_other_cash_eur'] += amount_eur
                item['observed_transactions'] += 1
        elif code in ['FRTAX', 'WHT']:
            # IBKR: Einbehalt negativ, Erstattung positiv. Zuerst vorzeichenbehaftet
            # saldieren; die Berichtskonvention wird erst nach dem Loop angewendet.
            if _is_prior_year_withholding(f, date):
                prior_year_withholding.append({
                    'isin': (f.get('isin') or '').strip(),
                    'symbol': f.get('symbol', ''),
                    'description': f.get('activityDescription', ''),
                    'actionID': (f.get('actionID') or '').strip(),
                    'date': (f.get('date') or '')[:10],
                    'reportDate': (f.get('reportDate') or '')[:10],
                    'distribution_year': _distribution_year(f),
                    'amount_eur': amount_eur,
                    'fund': is_etf_fund,
                })
                continue
            if _is_unresolved_withholding(f, date):
                withholding_year_unresolved.append({
                    'isin': (f.get('isin') or '').strip(),
                    'symbol': f.get('symbol', ''),
                    'description': f.get('activityDescription', ''),
                    'actionID': (f.get('actionID') or '').strip(),
                    'date': (f.get('date') or '')[:10],
                    'reportDate': (f.get('reportDate') or '')[:10],
                    'amount_eur': amount_eur,
                    'fund': is_etf_fund,
                    'uncredited_partnership': is_partnership,
                    'coverage_from': statement_coverage_from,
                })
            if not is_german_dividend_tax_row(f) and not is_partnership:
                record_distribution(f, _fund_isin_raw, date, amount_eur, True)
            if is_german_dividend_tax_row(f) and not is_etf_fund:
                domestic_withholding_tax_eur += amount_eur
            elif is_german_dividend_tax_row(f) and is_etf_fund:
                # Deutsche KESt auf einem DE-Fonds: inlaendischer Steuerabzug
                # (§43 EStG), gehoert NICHT in Zeile 41 — §32d Abs. 5 EStG
                # erfasst nur auslaendische Steuern — und darf nicht zusaetzlich
                # um die Teilfreistellung gekuerzt werden (die auszahlende
                # Stelle beruecksichtigt die TFS bereits, §43a Abs. 2 EStG).
                # Eine belastbare Formularzuordnung (Z37/38 vs. Veranlagung der
                # Investmentertraege) ist hier nicht automatisierbar →
                # sichtbarer Prueffall statt stiller Anrechnung.
                register_unhandled_activity_code(
                    unhandled_activity_codes, 'DE-Steuer auf Fonds', amount_eur,
                    description=f.get('activityDescription', ''),
                )
            elif is_etf_fund:
                etf_wht_eur += amount_eur
                entry = ensure_etf_fund_entry(fund_isin, fund_cls)
                entry['wht'] += amount_eur
                event = get_etf_wht_event(fund_isin, date, curr)
                if amount_eur < 0:
                    event['tax_withheld_eur'] += -amount_eur
                else:
                    event['tax_refunded_eur'] += amount_eur
                add_etf_wht_source(event, f, report_date)
            elif is_partnership:
                # US-PTP-Quellensteuer (§ 1446(a)/(f) IRC, oft 37 % bzw. 10 %
                # vom Bruttoerloes) darf nicht ungeprueft in Zeile 41
                # (§ 32d Abs. 5 EStG begrenzt auf max. 25 % und nur nicht
                # erstattungsfaehige auslaendische Einkommensteuer). Separat
                # im Pruefhinweis ausweisen, nicht auf Zeile 41 anrechnen.
                item = ensure_partnership_tax_item(fund_isin)
                item['observed_withholding_tax_eur'] += amount_eur
                item['observed_transactions'] += 1
            else:
                withholding_tax_eur += amount_eur
                if is_no_invstg:
                    ensure_no_invstg_income(fund_isin)['wht'] += amount_eur
            
    if prior_year_withholding:
        prior_net = sum(item['amount_eur'] for item in prior_year_withholding)
        print(f"  (i) Quellensteuer-Korrekturen für Vorjahres-Ausschüttungen: "
              f"{len(prior_year_withholding)} Buchung(en), netto "
              f"{prior_net:+,.2f} EUR (positiv = Erstattung). Nicht in "
              f"Zeile 41 dieses Jahres, sie betreffen die Anrechnung des "
              f"Ausschüttungsjahres.")
    if withholding_year_unresolved:
        unresolved_net = sum(item['amount_eur']
                             for item in withholding_year_unresolved)
        print(f"  (!) WARNUNG: Quellensteuer-Korrekturen ohne zugehörige Ausschüttung: "
              f"{len(withholding_year_unresolved)} Buchung(en), netto "
              f"{unresolved_net:+,.2f} EUR (positiv = Erstattung). Abdeckung "
              f"ab 1. Januar nicht belegt (Beginn später, Lücke oder "
              f"unbekannt), im Steuerjahr verrechnet (Prüffall).")

    # Ausländische QSt: Vorzeichen invertieren, nicht absolut setzen. So bleibt
    # ein Erstattungsüberschuss im Bericht negativ statt zur Scheingutschrift zu werden.
    withholding_tax_eur = get_withholding_tax_for_reporting(withholding_tax_eur)
    # Inländische KESt/Soli ist ein separater bestehender Berechnungspfad.
    domestic_withholding_tax_eur = abs(domestic_withholding_tax_eur)
    zeile_37_kapitalertragsteuer_eur = (
        domestic_withholding_tax_eur
        * GERMAN_KEST_RATE
        / GERMAN_DIVIDEND_TAX_TOTAL_RATE
        if domestic_withholding_tax_eur else 0.0
    )
    zeile_38_solidaritaetszuschlag_eur = (
        domestic_withholding_tax_eur
        * GERMAN_SOLI_RATE
        / GERMAN_DIVIDEND_TAX_TOTAL_RATE
        if domestic_withholding_tax_eur else 0.0
    )
            
    # --- T-Bill-Rückzahlungen (CorporateAction TM, _tbill_maturity_lots) ---
    # Ertrag je Fälligkeit aus den Kauf-Tranchen statt aus IBKRs
    # Ergebnisübersicht: nur so erreicht die Tageskurs-Korrektur die
    # Tranchen, und der Ertrag fehlt auch ohne FIFOPerformanceSummaryInBase
    # nicht. Eine Pool-Zeile je Rückzahlung (schließende Ausführung), wie
    # bei einem Verkauf. tbill_maturity_pnl_base_by_isin (Basiswährung) geht
    # unten in pnl_by_isin, damit der BILL-Differenzpfad nicht doppelt bucht.
    tbill_maturity_pnl_base_by_isin = defaultdict(float)
    tbill_maturity_events = {}
    for lot in tbill_maturity_lots:
        event = tbill_maturity_events.setdefault(lot['closingTransactionID'], {
            'lot': lot, 'quantity': 0.0, 'cost': 0.0, 'pnl_raw': 0.0,
            'pnl_base': 0.0,
        })
        lot_pnl_raw = safe_float(lot.get('fifoPnlRealized'), 0.0)
        event['quantity'] += abs(safe_float(lot.get('quantity'), 0.0))
        event['cost'] += safe_float(lot.get('cost'), 0.0)
        event['pnl_raw'] += lot_pnl_raw
        # Je Tranche mit ihrem eigenen Kurs, wie die Bruttozuordnung.
        event['pnl_base'] += lot_pnl_raw * safe_float(
            lot.get('fxRateToBase'), 1.0)
    for event in tbill_maturity_events.values():
        lot = event['lot']
        pnl_base = event['pnl_base']
        fx_to_base = (pnl_base / event['pnl_raw'] if event['pnl_raw']
                      else safe_float(lot.get('fxRateToBase'), 1.0))
        if base_currency == 'EUR':
            pnl_eur = pnl_base
        else:
            pnl_eur = pnl_base * get_rate_for_date(
                parse_date(lot['reportDate']), usd_to_eur_rates)
        isin = (lot.get('isin') or '').strip()
        if isin:
            tbill_maturity_pnl_base_by_isin[isin] += pnl_base
        if pnl_eur > 0:
            options_gain += pnl_eur
        else:
            options_loss += pnl_eur
        add_topf2_detail(TOPF2_CAT_LABELS['BILL'], pnl_eur)
        debug_rows.append({
            # Fälligkeitstag; der DETAIL-Zeitstempel liegt am ET-Vorabend.
            'dateTime': lot.get('reportDate', ''),
            'reportDate': lot.get('reportDate', ''),
            'symbol': lot.get('symbol', ''),
            'description': lot.get('description', ''),
            'isin': isin,
            'assetCategory': 'BILL',
            'subCategory': lot.get('subCategory', ''),
            'buySell': 'SELL', 'openClose': 'C',
            'quantity': -event['quantity'],
            'transactionType': '',
            'currency': lot.get('currency', ''),
            'tradePrice': 0,
            'cost': -event['cost'],
            'proceeds': event['cost'] + event['pnl_raw'],
            'fifoPnlRealized': event['pnl_raw'],
            'fxRateToBase': fx_to_base,
            'ibCommission': 0.0,
            'transaction_tax_eur': 0.0,
            'pnl_eur': round(pnl_eur, 5),
            'topf': 'Topf2',
            'strike': '', 'expiry': '', 'putCall': '', 'multiplier': '',
            'underlyingSymbol': lot.get('underlyingSymbol', ''),
            'source': 'tbill_maturity',
        })
    if tbill_maturity_events:
        print(f"T-Bill-Rückzahlungen: {len(tbill_maturity_events)} Fälligkeit(en) "
              f"mit {len(tbill_maturity_lots)} Kauf-Tranche(n) aus CorporateActions.")

    # --- Fallback: Realized PnL from Summary ---
    # Use ISIN to identify already-processed instruments (trades.csv lacks 'symbol')
    # Only add summary PnL if trades.csv had ZERO PnL for that ISIN
    summary_path = os.path.join(ib_tax_dir, 'pnl_summary.csv')
    summary_rows = []  # initialise so top-5 block can reference it safely
    added_from_summary = 0
    summary_rows = []
    if os.path.exists(summary_path):
        summary_rows = load_csv(summary_path)
        
        # Track PnL by ISIN from trades.csv (in base currency for correct comparison).
        # Nur Steuerjahr-Zeilen (gleicher Filter wie im Haupt-Trade-Loop): im
        # --history-Modus enthaelt trades.csv auch Vorjahres-Trades, pnl_summary
        # deckt aber nur die Berichtsperiode ab. Ohne Jahresfilter zoege der
        # BILL/BOND-Differenzpfad Vorjahres-PnL ab und der STK/OPT-Skip
        # unterdrueckte Steuerjahr-Summary-Werte von nur im Vorjahr gehandelten ISINs.
        pnl_by_isin = {}
        for t in trades:
            isin = t.get('isin', '').strip()
            if not isin:
                continue
            t_report_date = parse_date(t.get('reportDate') or t.get('dateTime') or t.get('tradeDate'))
            if not t_report_date or t_report_date.year != tax_year:
                continue
            pnl_raw = safe_float(t.get('fifoPnlRealized'), 0)
            fx = safe_float(t.get('fxRateToBase'), 1.0)
            pnl_base = pnl_raw * fx
            pnl_by_isin[isin] = pnl_by_isin.get(isin, 0) + pnl_base
        # T-Bill-Rückzahlungen sind oben schon gebucht.
        for isin, pnl_base in tbill_maturity_pnl_base_by_isin.items():
            pnl_by_isin[isin] = pnl_by_isin.get(isin, 0) + pnl_base

        # Build set of stock symbols/ISINs received via put assignment
        # Needed to skip phantom PnL entries in pnl_summary when the stock
        # BookTrade is absent from trades.csv (varies by Flex Query config)
        put_assign_syms = set()   # underlying ticker symbols
        put_assign_isins = set()  # underlying ISINs
        all_put_assigns = [a for a in opt_assignments if a.get('putCall') == 'P']
        all_put_assigns.extend(prior_put_assignments)
        for a in all_put_assigns:
            underlying = a.get('underlyingSymbol', '').strip()
            if not underlying:
                sym = a.get('symbol', '')
                if sym:
                    underlying = sym.split()[0]
            if underlying:
                put_assign_syms.add(underlying)
                # Alias-Formen (Issue #83): pnl_summary fuehrt das STK-Symbol
                # ('CONd'), die Andienung das Options-Underlying ('CON').
                put_assign_syms.add(_canon_symbol(underlying, underlying_alias_map))
                if underlying in symbol_to_isin:
                    put_assign_isins.add(symbol_to_isin[underlying])
            uid = a.get('underlyingSecurityID', '').strip()
            if uid:
                put_assign_isins.add(uid)
            
        # FX rate for summary fallback (pnl_summary is "InBase" = base currency)
        if base_currency == 'EUR':
            default_fallback_rate = 1.0  # Already in EUR
        elif usd_to_eur_rates:
            last_date = sorted(usd_to_eur_rates.keys())[-1]
            default_fallback_rate = usd_to_eur_rates[last_date]
        else:
            raise RuntimeError(
                "PnL-Summary-Fallback: USD-Base ohne Wechselkurse: "
                "diese Bedingung sollte durch die Eingangs-Validierung in calculate_tax abgefangen sein."
            )

        added_from_summary = 0
        for s_row in summary_rows:
            isin = s_row.get('isin', '').strip()
            asset = s_row.get('assetCategory')
            
            # Skip if ISIN is empty (can't match)
            if not isin:
                continue

            # Ein ueber den Jahreswechsel gehaltener Bestand einer katalogisierten
            # US-LP (z.B. nur unrealisierter PnL in pnl_summary) behaelt den
            # K-1/K-3-Pruefhinweis auch ohne Verkauf im Steuerjahr.
            if (asset == 'STK'
                    and (s_row.get('subCategory') == 'ETF' or is_known_etf(isin))
                    and _effective_classification(isin) == 'personengesellschaft'):
                ensure_partnership_tax_item(isin)

            # Get PnL from summary — include both ST and LT (German tax makes no distinction)
            summary_gain_usd = (float(s_row.get('realizedSTProfit', 0) or 0) +
                                float(s_row.get('realizedLTProfit', 0) or 0))
            summary_loss_usd = (float(s_row.get('realizedSTLoss', 0) or 0) +
                                float(s_row.get('realizedLTLoss', 0) or 0))
            
            if summary_gain_usd == 0 and summary_loss_usd == 0:
                continue
            
            # Get what trades.csv already captured
            trade_pnl = pnl_by_isin.get(isin, 0)
            
            # For BILL and BOND: add the DIFFERENCE since maturity events 
            # don't appear in trades.csv but are in the summary
            if asset in ['BILL', 'BOND']:
                # Summary reports total; trades may have partial
                # Calculate net gain/loss from summary
                summary_net = summary_gain_usd + summary_loss_usd
                # Difference = what we haven't captured yet
                diff_usd = summary_net - trade_pnl
                if abs(diff_usd) > 0.01:
                    diff_eur = diff_usd * default_fallback_rate
                    if diff_eur > 0:
                        options_gain += diff_eur
                    else:
                        options_loss += diff_eur
                    add_topf2_detail(TOPF2_CAT_LABELS.get(asset, asset), diff_eur)
                    added_from_summary += 1
                    debug_rows.append({
                        'dateTime': '', 'reportDate': '',
                        'symbol': s_row.get('symbol', ''),
                        'description': s_row.get('description', ''),
                        'isin': isin,
                        'assetCategory': asset,
                        'subCategory': s_row.get('subCategory', ''),
                        'buySell': '', 'quantity': '',
                        'transactionType': '',
                        'currency': base_currency,
                        'tradePrice': 0, 'cost': 0, 'proceeds': 0,
                        'fifoPnlRealized': diff_usd,
                        'fxRateToBase': default_fallback_rate if base_currency != 'EUR' else 1.0,
                        'pnl_eur': round(diff_eur, 5),
                        'topf': 'Topf2',
                        'strike': '', 'expiry': '', 'putCall': '', 'multiplier': '',
                        'underlyingSymbol': s_row.get('symbol', '').split()[0] if s_row.get('symbol') else '',
                        'source': 'pnl_summary',
                    })
            else:
                # For STK and OPT: skip if ISIN appears in trades.csv at all
                # (even with PnL=0, e.g. assignment BookTrades — those are correctly
                # handled by the main trades loop; using pnl_summary here would
                # double-count or add phantom gains/losses)
                if isin in pnl_by_isin:
                    continue

                # Also skip phantom PnL for stocks received only via put assignment.
                # Some Flex Query configs omit the stock BookTrade from trades.csv,
                # but pnl_summary still shows a phantom realized loss (IBKR data quirk).
                if asset == 'STK':
                    summary_sym = s_row.get('symbol', '').strip()
                    if summary_sym in put_assign_syms or isin in put_assign_isins:
                        continue
                    
                gain_eur = summary_gain_usd * default_fallback_rate
                loss_eur = summary_loss_usd * default_fallback_rate
                summary_topf = 'Topf2'  # default

                if asset == 'STK':
                    sub_cat = s_row.get('subCategory', '')
                    if sub_cat == 'ETF' or (isin and is_known_etf(isin)):
                        cls = _effective_classification(isin)
                        if cls == 'anlage_so':
                            # Physical Gold-ETC → §23 EStG, not KAP
                            summary_topf = 'Anlage SO'
                            info = get_etf_info(isin)
                            total_pnl = gain_eur + loss_eur
                            anlage_so_trades.append({
                                'isin': isin,
                                'ticker': info['ticker'] if info else isin[:12],
                                'name': info['name'] if info else '',
                                'pnl_eur': total_pnl,
                                'quantity': 0,
                                'dateTime': '',
                                'reportDate': '',
                                'buySell': '',
                            })
                        elif cls == 'no_invstg':
                            # no_invstg ETNs/Schuldverschreibungen → Topf 2
                            options_gain += gain_eur
                            options_loss += loss_eur
                            no_invstg_gain += gain_eur
                            no_invstg_loss += loss_eur
                            add_topf2_detail('Crypto/Commodity ETPs', gain_eur)
                            add_topf2_detail('Crypto/Commodity ETPs', loss_eur)
                            # Summary-only-ISIN in all_traded_etf_isins
                            # fuehren wie bei Trades: Katalog-Transparenz,
                            # und eine manuelle Zuordnung bleibt waehlbar
                            # (sonst bereinigt die GUI-Auswahl sie weg).
                            etf_isins.add(isin)
                        elif cls == 'personengesellschaft':
                            # Auslaendische LP/PTP: pragmatisch in Topf 2 (§20 EStG)
                            # mit separatem K-1/K-3-Pruefhinweis.
                            options_gain += gain_eur
                            options_loss += loss_eur
                            partnership_gain += gain_eur
                            partnership_loss += loss_eur
                            add_topf2_detail(PARTNERSHIP_TOPF2_LABEL, gain_eur)
                            add_topf2_detail(PARTNERSHIP_TOPF2_LABEL, loss_eur)
                            item = ensure_partnership_tax_item(isin)
                            item['observed_trade_pnl_eur'] += gain_eur + loss_eur
                            item['observed_trade_gain_eur'] += gain_eur
                            item['observed_trade_loss_eur'] += loss_eur
                            item['observed_transactions'] += 1
                        else:
                            # InvStG-Fonds ODER unbekannter ETF (cls=None):
                            # wie im Haupt-Trade-Loop nach KAP-INV routen.
                            # cls=None fiel frueher still in den Topf-2-Zweig
                            # (Zeile 19 statt KAP-INV, ohne 0%-TFS-Warnung).
                            summary_topf = 'KAP-INV'
                            etf_invstg_gain += gain_eur
                            etf_invstg_loss += loss_eur
                            ensure_etf_fund_entry(isin, cls)
                            etf_by_isin[isin]['gain'] += gain_eur
                            etf_by_isin[isin]['loss'] += loss_eur
                            if cls is None:
                                # damit die 0%-TFS-Warnung (etf_unknown_isins,
                                # Loop ueber etf_isins) auch Summary-only-ISINs erfasst
                                etf_isins.add(isin)
                    else:
                        summary_topf = 'Topf1'
                        stocks_gain += gain_eur
                        stocks_loss += loss_eur
                elif asset in TOPF2_ASSET_CATEGORIES:
                    options_gain += gain_eur
                    options_loss += loss_eur
                    add_topf2_detail(TOPF2_CAT_LABELS.get(asset, asset), gain_eur)
                    add_topf2_detail(TOPF2_CAT_LABELS.get(asset, asset), loss_eur)
                else:
                    summary_topf = 'Nicht zugeordnet'
                    register_unrouted_category(
                        unrouted_asset_categories, asset, gain_eur + loss_eur,
                        symbol=s_row.get('symbol', ''), source='pnl_summary',
                    )
                added_from_summary += 1
                net_eur = gain_eur + loss_eur
                debug_rows.append({
                    'dateTime': '', 'reportDate': '',
                    'symbol': s_row.get('symbol', ''),
                    'description': s_row.get('description', ''),
                    'isin': isin,
                    'assetCategory': asset,
                    'subCategory': s_row.get('subCategory', ''),
                    'buySell': '', 'quantity': '',
                    'transactionType': '',
                    'currency': base_currency,
                    'tradePrice': 0, 'cost': 0, 'proceeds': 0,
                    'fifoPnlRealized': summary_gain_usd + summary_loss_usd,
                    'fxRateToBase': default_fallback_rate if base_currency != 'EUR' else 1.0,
                    'pnl_eur': round(net_eur, 5),
                    'topf': summary_topf,
                    'strike': '', 'expiry': '', 'putCall': '', 'multiplier': '',
                    'underlyingSymbol': s_row.get('symbol', '').split()[0] if s_row.get('symbol') else '',
                    'source': 'pnl_summary',
                })
        
        if added_from_summary > 0:
            print(f"Added {added_from_summary} instruments from PnL Summary fallback (ISIN-based).")

    # Falls pnl_summary.csv fehlt (Flex Query ohne FIFOPerformanceSummaryInBase),
    # ueber offene Vorjahresbestaende (Historie) und ggf. SecuritiesInfo des
    # Steuerjahrs gehaltene LP-Bestaende erkennen — reine Options-Underlyings
    # und vollstaendig im Vorjahr geschlossene Positionen aber ausschliessen.
    if not summary_rows:
        _opt_underlyings_ty = set()
        _prior_stk_trades = []
        for _t in trades:
            _rd = parse_date(_t.get('reportDate') or _t.get('dateTime') or _t.get('tradeDate'))
            if not _rd:
                continue
            if _rd.year == tax_year and _t.get('assetCategory') == 'OPT':
                _u = (_t.get('underlyingSymbol') or '').strip() or _symbol_root(_t.get('symbol'))
                if _u:
                    _opt_underlyings_ty.add(_canon_symbol(_u, underlying_alias_map))
            elif _rd.year < tax_year and _t.get('assetCategory') == 'STK':
                _t_isin = (_t.get('isin') or '').strip()
                if _t_isin:
                    _prior_stk_trades.append((
                        _t.get('dateTime') or _t.get('reportDate') or '',
                        _t_isin,
                        _t,
                    ))
        _prior_stk_net_qty = {}
        for _dt_key, _t_isin, _t in sorted(_prior_stk_trades, key=lambda x: x[0]):
            _qty = safe_float(_t.get('quantity'), 0.0)
            _pnl = abs(safe_float(_t.get('fifoPnlRealized'), 0.0))
            _inds = [
                p.strip()
                for p in (_t.get('openCloseIndicator') or '').split(';')
                if p.strip()
            ]
            _pos = _prior_stk_net_qty.get(_t_isin, 0.0)
            _is_close_only = (_inds == ['C']) or (_pnl > 0.01 and 'O' not in _inds)
            if _is_close_only:
                if _qty < 0:
                    _pos = max(0.0, _pos + _qty) if _pos > 0 else 0.0
                elif _qty > 0:
                    _pos = min(0.0, _pos + _qty) if _pos < 0 else 0.0
            else:
                _pos += _qty
            _prior_stk_net_qty[_t_isin] = _pos
        # Belegte offene Vorjahresbestaende auch dann erkennen, wenn
        # SecuritiesInfo im Flex Query weggelassen wurde.
        for _p_isin, _net_qty in _prior_stk_net_qty.items():
            if (abs(_net_qty) > 1e-9
                    and is_known_etf(_p_isin)
                    and _effective_classification(_p_isin) == 'personengesellschaft'):
                ensure_partnership_tax_item(_p_isin)
        for _fi in fi_rows:
            _fi_isin = (_fi.get('isin') or '').strip()
            if (_fi.get('assetCategory') == 'STK' and _fi_isin
                    and (_fi.get('subCategory') == 'ETF' or is_known_etf(_fi_isin))
                    and _effective_classification(_fi_isin) == 'personengesellschaft'):
                _fi_sym = _canon_symbol((_fi.get('symbol') or '').strip(), underlying_alias_map)
                _only_prior_closed = (
                    _fi_isin in _prior_stk_net_qty
                    and abs(_prior_stk_net_qty[_fi_isin]) < 1e-9
                )
                _only_opt_underlying = (
                    _fi_sym in _opt_underlyings_ty
                    and abs(_prior_stk_net_qty.get(_fi_isin, 0.0)) < 1e-9
                )
                if not _only_prior_closed and not _only_opt_underlying:
                    ensure_partnership_tax_item(_fi_isin)

    # --- Fremdwährungs-Gewinne/Verluste ---
    fx_results = {}
    fx_total_gain = 0.0
    fx_total_loss = 0.0
    fx_has_prior_data = True
    fx_source = 'none'  # 'csv', 'fifo', or 'none'
    csv_category_totals = {}  # plausibility data from CSV report
    csv_income_totals = {}  # dividends/interest/withholding tax from CSV report

    # Parse IBKR standard CSV report (always for plausibility check)
    if fx_csv_path and os.path.exists(fx_csv_path):
        csv_data = parse_ibkr_csv_report(fx_csv_path)
        csv_category_totals = csv_data['category_totals']
        csv_income_totals = csv_data.get('income_totals', {})

    # --- Saldo-Timeline aus fx_transactions.csv ---
    # Nur noch Anzeige: Margin-Tage pro Währung und der Hinweis, dass es überhaupt
    # eine Schuldphase gab. Die steuerliche Entscheidung trifft seit Issue #84 das
    # Vorzeichen der FxTransaction (siehe is_fx_debt_repayment), nicht dieser Saldo.
    #
    # Quelle ist IBKRs eigene `balance`-Spalte (Saldo NACH der Buchung), nicht mehr
    # eine Kumulation über `amount`: Bei gemergten Mehrjahres-Exporten driftet eine
    # Eigenkumulation weg (in einem echten Export um ein Vielfaches des gemeldeten
    # Endsaldos), wodurch
    # echte Margin-Phasen unsichtbar blieben. Zeilen ohne `balance` (synthetische
    # Fixtures) fallen auf die Kumulation zurück.
    fx_tx_path = os.path.join(ib_tax_dir, 'fx_transactions.csv')
    fx_balance_timeline = defaultdict(list)  # curr -> [(date, txid, amount, prev_balance, after_balance)]
    fx_has_negative_balance = False
    _curr_sbs = {}
    _curr_sb_dates = {}
    if os.path.exists(fx_tx_path):
        _fx_tx_for_timeline = load_csv(fx_tx_path)
        _curr_events = defaultdict(list)
        for _tx in _fx_tx_for_timeline:
            _curr = _tx.get('currency', '')
            if not _curr:
                continue
            _desc = _tx.get('activityDescription', '')
            if _desc == 'Starting Balance':
                _curr_sbs[_curr] = safe_float(_tx.get('balance'), 0)
                _curr_sb_dates[_curr] = _tx.get('date', '')
                continue
            if _desc == 'Ending Balance':
                continue
            _amt = safe_float(_tx.get('amount'), 0)
            if abs(_amt) < 0.001:
                continue
            _raw_bal = (_tx.get('balance') or '').strip()
            _bal_reported = safe_float(_raw_bal, None) if _raw_bal else None
            _curr_events[_curr].append(
                (_tx.get('date', ''), _tx.get('transactionID', ''), _amt, _bal_reported))
        for _curr, _evs in _curr_events.items():
            _evs.sort(key=lambda x: _fx_event_sort_key(x[0], x[1]))
            _bal = float(_curr_sbs.get(_curr, 0.0))
            for _d, _txid, _amt, _bal_reported in _evs:
                if _bal_reported is None:
                    _prev, _bal = _bal, _bal + _amt
                else:
                    _prev, _bal = _bal_reported - _amt, _bal_reported
                fx_balance_timeline[_curr].append((_d, _txid, _amt, _prev, _bal))
            if _negative_days_from_balance_timeline(
                    fx_balance_timeline[_curr],
                    _curr_sb_dates.get(_curr, ''),
                    _curr_sbs.get(_curr, 0.0),
                    tax_year, statement_end):
                fx_has_negative_balance = True

    # Option A: Exact FX from XML FxTransactions (IBKR's own FIFO, per-transaction realizedPL)
    # Schuldtilgungs-Gate (Issue #84): Zeilen, die eine Fremdwährungs-SCHULD schliessen
    # (quantity > 0), sind keine Veräusserung von Guthaben und bleiben unberücksichtigt.
    # Abflüsse werden ungekürzt übernommen — IBKR weist auf einer nur teilweise
    # gedeckten Buchung bereits nur das Ergebnis des gedeckten Teils aus (der neu
    # eröffnete Short geht zum Tageskurs ein und trägt null bei). Die früher hier
    # angesetzte proportionale Kürzung war deshalb eine zweite Kürzung desselben
    # Betrags; sie ist zusammen mit dem Saldo-Matching entfallen.
    fx_pnl_path = os.path.join(ib_tax_dir, 'fx_realized_pnl.csv')
    fx_option_a_meta = {}
    fx_unresolved = []  # Offene Konto-FX-Sektion; Nullen unten sind nur Summanden.
    fx_ledger_audit = []  # Belege der eigenen FIFO je Währung
    tax_fx_rows = []
    if os.path.exists(fx_pnl_path):
        tax_fx_rows = [
            row for row in load_csv(fx_pnl_path)
            if getattr(parse_date(row.get('reportDate')), 'year', None) == tax_year]

    def fx_row_currencies(row):
        return ((row.get('functionalCurrency') or '').strip().upper(),
                (row.get('fxCurrency') or '').strip().upper())

    # IBKR misst FX-Ergebnisse aus Dollar-Sicht (functionalCurrency USD): immer
    # bei USD-Basis, dort gilt z.B. der Euro als Fremdwaehrung, und bei manchen
    # EUR-Konten nach einem Wechsel der Kontobasis. Fuer die deutsche Steuer
    # zaehlt das Fremdwaehrungsguthaben in EUR. IBKRs Zeilen werden deshalb nie
    # gebucht oder umgerechnet; die FIFO auf das Kontoledger ersetzt sie.
    def is_dollar_view(row):
        functional, foreign = fx_row_currencies(row)
        return functional == 'USD' and foreign not in ('', 'USD')

    dollar_view_rows = [row for row in tax_fx_rows if is_dollar_view(row)]
    fx_dollar_view = base_currency == 'USD' or (
        base_currency == 'EUR' and bool(dollar_view_rows))
    if fx_dollar_view:
        # Unvollstaendige oder widerspruechliche Waehrungsfelder bleiben ein
        # lauter Eingabefehler, auch wenn die Zeilen nicht gebucht werden.
        for row in tax_fx_rows:
            functional, foreign = fx_row_currencies(row)
            if is_dollar_view(row) or (
                    functional == base_currency and foreign
                    and foreign != base_currency):
                continue
            _raise_fx_currency_error(parse_date(row.get('reportDate')),
                                     functional, foreign, base_currency)
        fx_ledger_path = os.path.join(ib_tax_dir, 'fx_ledger.csv')
        ledger = calculate_fx_ledger_results(
            load_csv(fx_ledger_path) if os.path.exists(fx_ledger_path) else [],
            fx_ledger_rate_lookup(conversion_rows, usd_to_eur_rates),
            tax_year, statement_end)
        if ledger['problem']:
            fx_unresolved.append({
                'reason': ('usd_base' if base_currency == 'USD'
                           else 'functional_currency'),
                'problem': ledger['problem'],
                'problem_currency': ledger['problem_currency'],
                'problem_day': ledger['problem_day'],
                'account_id': account_id,
                'base_currency': base_currency,
                'functional_currency': 'USD',
                'fx_currencies': sorted({
                    fx_row_currencies(row)[1] for row in dollar_view_rows}),
                'row_count': len(dollar_view_rows),
                'excluded_row_count': len(tax_fx_rows),
                'first_report_date': min(
                    (str(parse_date(row.get('reportDate')))
                     for row in dollar_view_rows), default=''),
                'tax_year': tax_year,
            })
            fx_source = 'unresolved'
            print('WARNUNG: Konto-FX-Sektion nicht ermittelt (IBKR misst FX aus '
                  'Dollar-Sicht, und das Kontoledger reicht nicht fuer eine eigene '
                  'Rechnung in EUR). Topf 2 / Zeile 19 / Zeile 22 bleiben '
                  'vorlaeufig.')
        else:
            fx_source = 'ledger'
            fx_results = ledger['results']
            fx_has_negative_balance = any(
                data['days_negative'] for data in fx_results.values())
            fx_has_prior_data = not any(
                detail['openings'] for detail in ledger['details'])
            for data in fx_results.values():
                for key in ('gain', 'loss', 'net', 'disposals_count'):
                    data['corrected_' + key] = data[key]
                    if not fx_margin_correction_enabled:
                        data[key] = data['raw_' + key]
            # Erst nach dem Toggle: Die Belege nennen, was in Topf 2 steht.
            fx_ledger_audit = [
                {'account_id': account_id, 'tax_year': tax_year, **detail,
                 **{f'{key}_eur': fx_results.get(detail['currency'], {}).get(key, 0.0)
                    for key in ('net', 'gain', 'loss')},
                 'booked': detail['currency'] in fx_results}
                for detail in ledger['details']]
            fx_total_gain = sum(data['gain'] for data in fx_results.values())
            fx_total_loss = sum(data['loss'] for data in fx_results.values())
            fx_option_a_meta = {
                'debt_repayments': sum(
                    data['debt_repayments'] for data in fx_results.values()),
                'debt_repayment_pnl': sum(
                    data['debt_repayment_pnl'] for data in fx_results.values()),
                'open_rows_with_pnl': [],
                'has_negative_balance': fx_has_negative_balance,
                'correction_enabled': fx_margin_correction_enabled,
                'corrected_total': sum(
                    data['corrected_net'] for data in fx_results.values()),
                'raw_total': sum(data['raw_net'] for data in fx_results.values()),
            }
            print('FX: Ergebnis in EUR per FIFO aus dem Kontoledger ermittelt '
                  '(IBKR misst bei diesem Konto aus Dollar-Sicht).')
    if not fx_dollar_view and os.path.exists(fx_pnl_path):
        fx_pnl_rows = load_csv(fx_pnl_path)
        fx_by_curr = {}
        debt_repayments = 0       # verworfene Zeilen (Schuldtilgung)
        debt_repayment_pnl = 0.0  # deren IBKR-Ergebnis, für die UI-Transparenz
        fx_open_with_pnl = []     # Anomalie: Opening-Zeile trägt ein Ergebnis
        for row in fx_pnl_rows:
            rd = parse_date(row.get('reportDate'))
            if not rd or rd.year != tax_year:
                continue
            curr = (row.get('fxCurrency') or '').strip().upper()
            functional_currency = (row.get('functionalCurrency') or '').strip().upper()
            # IBKR realizedPL ist in functionalCurrency, nicht zwingend in der
            # Kontobasiswaehrung. Auch Null-/Opening-Zeilen pruefen: Eine andere
            # Referenzwaehrung bedeutet einen anderen FIFO-Bestand. Weder eine
            # blosse Umrechnung noch ein stiller Option-C-Fallback behebt das.
            if (functional_currency != base_currency or not functional_currency
                    or not curr or curr == base_currency):
                _raise_fx_currency_error(rd, functional_currency, curr, base_currency)
            pnl_raw = safe_float(row.get('realizedPL'), 0)
            qty = safe_float(row.get('quantity'), 0)
            if not curr or abs(pnl_raw) < 0.001:
                continue

            # Eine Opening-Zeile mit realisiertem Ergebnis widerspricht IBKRs
            # Konvention. Statt sie still über das Vorzeichen einzusortieren, wird
            # sie als Prüffall gemeldet und wie bisher (steuerbar) behandelt.
            code = row.get('code', '')
            if not is_fx_closing_row(code):
                fx_open_with_pnl.append({
                    'date': (row.get('reportDate') or '')[:10],
                    'currency': curr,
                    'code': code,
                    'quantity': qty,
                    'realized_pnl': pnl_raw,
                    'description': row.get('activityDescription', ''),
                })

            # Der Toggle wirkt erst im Postprocessing (raw_* statt corrected_*),
            # damit beide Sichten für den UI-Vergleich gefüllt bleiben.
            is_debt_repayment = is_fx_debt_repayment(qty, pnl_raw, code)
            if is_debt_repayment:
                debt_repayments += 1
            pnl_corrected_raw = 0.0 if is_debt_repayment else pnl_raw

            # Ergebniswaehrung wurde oben validiert; Option A laeuft nur bei
            # EUR-Basis (die FX-Sektion eines USD-Kontos bleibt offen).
            pnl = pnl_corrected_raw
            pnl_raw_eur = pnl_raw
            if is_debt_repayment:
                debt_repayment_pnl += pnl_raw_eur
            if curr not in fx_by_curr:
                fx_by_curr[curr] = {'gain': 0, 'loss': 0, 'net': 0, 'lots_remaining': 0, 'disposals_count': 0,
                                    'raw_gain': 0.0, 'raw_loss': 0.0, 'raw_net': 0.0,
                                    'raw_disposals_count': 0, 'days_negative': 0,
                                    'final_balance': 0.0, 'starting_balance': 0.0}
            if pnl > 0:
                fx_by_curr[curr]['gain'] += pnl
            elif pnl < 0:
                fx_by_curr[curr]['loss'] += pnl
            fx_by_curr[curr]['net'] += pnl
            if abs(pnl) > 0.001:
                fx_by_curr[curr]['disposals_count'] += 1
            # Raw-Werte (ungefiltert) für Vergleich
            if pnl_raw_eur > 0:
                fx_by_curr[curr]['raw_gain'] += pnl_raw_eur
            else:
                fx_by_curr[curr]['raw_loss'] += pnl_raw_eur
            fx_by_curr[curr]['raw_net'] += pnl_raw_eur
            fx_by_curr[curr]['raw_disposals_count'] += 1

        # Negative-Tage-Counter pro Währung aus Timeline ableiten. Currencies mit
        # Margin-Phasen, aber ohne eigene PnL-Zeile, bleiben so in der UI sichtbar.
        for curr in set(fx_by_curr.keys()) | set(fx_balance_timeline.keys()):
            final_bal = 0.0
            for d, txid, amt, prev, after in fx_balance_timeline.get(curr, []):
                final_bal = after
            neg_days = _negative_days_from_balance_timeline(
                fx_balance_timeline.get(curr, []),
                _curr_sb_dates.get(curr, ''),
                _curr_sbs.get(curr, 0.0),
                tax_year, statement_end
            )
            if curr not in fx_by_curr and neg_days:
                fx_by_curr[curr] = {'gain': 0, 'loss': 0, 'net': 0,
                                    'lots_remaining': 0, 'disposals_count': 0,
                                    'raw_gain': 0.0, 'raw_loss': 0.0, 'raw_net': 0.0,
                                    'raw_disposals_count': 0, 'days_negative': 0,
                                    'final_balance': 0.0, 'starting_balance': _curr_sbs.get(curr, 0.0)}
            if curr not in fx_by_curr:
                continue
            fx_by_curr[curr]['days_negative'] = len(neg_days)
            fx_by_curr[curr]['final_balance'] = final_bal
            fx_by_curr[curr]['starting_balance'] = _curr_sbs.get(curr, 0.0)

        for data in fx_by_curr.values():
            data['corrected_gain'] = data.get('gain', 0.0)
            data['corrected_loss'] = data.get('loss', 0.0)
            data['corrected_net'] = data.get('net', 0.0)
            data['corrected_disposals_count'] = data.get('disposals_count', 0)
            if not fx_margin_correction_enabled:
                data['gain'] = data.get('raw_gain', data.get('gain', 0.0))
                data['loss'] = data.get('raw_loss', data.get('loss', 0.0))
                data['net'] = data.get('raw_net', data.get('net', 0.0))
                data['disposals_count'] = data.get('raw_disposals_count', data.get('disposals_count', 0))

        if fx_by_curr:
            fx_results = fx_by_curr
            fx_total_gain = sum(d['gain'] for d in fx_by_curr.values())
            fx_total_loss = sum(d['loss'] for d in fx_by_curr.values())
            fx_source = 'xml'
            fx_option_a_meta = {
                'debt_repayments': debt_repayments,
                'debt_repayment_pnl': debt_repayment_pnl,
                'open_rows_with_pnl': fx_open_with_pnl,
                'has_negative_balance': fx_has_negative_balance,
                'correction_enabled': fx_margin_correction_enabled,
                'corrected_total': sum(d.get('corrected_net', d.get('net', 0.0)) for d in fx_by_curr.values()),
                'raw_total': sum(d.get('raw_net', d.get('net', 0.0)) for d in fx_by_curr.values()),
            }
            print(f"FX: Exakte Werte aus XML FxTransactions übernommen ({len(fx_pnl_rows)} Einträge).")
            if fx_open_with_pnl:
                print(f"  WARNUNG: {len(fx_open_with_pnl)} FX-Zeilen tragen ein realisiertes "
                      f"Ergebnis, obwohl IBKR sie als Eroeffnung ausweist (code != 'C'). "
                      f"Sie wurden als steuerbar behandelt und sollten geprueft werden.")
            if debt_repayments and fx_margin_correction_enabled:
                print(f"  Schuldtilgung ausgenommen: {debt_repayments} Buchungen "
                      f"({debt_repayment_pnl:+.2f} EUR) schliessen eine Fremdwaehrungsschuld "
                      f"statt Guthaben zu veraeussern.")
            elif debt_repayments and not fx_margin_correction_enabled:
                print(f"  Schuldtilgungs-Filter deaktiviert: IBKR-Rohwerte uebernommen "
                      f"({debt_repayments} Buchungen, {debt_repayment_pnl:+.2f} EUR waeren betroffen).")

    # Option B: Exact FX from IBKR CSV report (same data as XML FxTransactions)
    # Achtung: Aggregierter Wert ohne Saldo-Differenzierung. Bei negativer Balance
    # kann er nicht saldogetreu korrigiert werden. Standard: Option B ueberspringen
    # und Option C nutzen. Opt-out: CSV-Rohwert bewusst uebernehmen, aber die
    # Margin-Metadaten fuer die UI sichtbar halten.
    if (not fx_dollar_view and not fx_results and fx_csv_path
            and os.path.exists(fx_csv_path) and base_currency == 'EUR'):
        if fx_has_negative_balance and fx_margin_correction_enabled:
            print(f"FX: IBKR-CSV-Bericht übersprungen — negativer Währungssaldo im Steuerjahr erkannt, "
                  f"Fallback auf FIFO mit Saldo-Korrektur (Issue #59).")
        else:
            if csv_data['fx_results']:
                _validate_csv_fx_scope(csv_data, account_id, statement_coverage_from,
                                       statement_end)
            fx_results = csv_data['fx_results']
            for curr, data in fx_results.items():
                data.setdefault('raw_gain', data.get('gain', 0.0))
                data.setdefault('raw_loss', data.get('loss', 0.0))
                data.setdefault('raw_net', data.get('net', 0.0))
                data.setdefault('raw_disposals_count', data.get('disposals_count', 0))
                data.setdefault('corrected_gain', data.get('gain', 0.0))
                data.setdefault('corrected_loss', data.get('loss', 0.0))
                data.setdefault('corrected_net', data.get('net', 0.0))
                data.setdefault('corrected_disposals_count', data.get('disposals_count', 0))
                if curr in fx_balance_timeline:
                    neg_days = _negative_days_from_balance_timeline(
                        fx_balance_timeline.get(curr, []),
                        _curr_sb_dates.get(curr, ''),
                        _curr_sbs.get(curr, 0.0),
                        tax_year, statement_end
                    )
                    data['days_negative'] = len(neg_days)
            for curr, timeline in fx_balance_timeline.items():
                neg_days = _negative_days_from_balance_timeline(
                    timeline,
                    _curr_sb_dates.get(curr, ''),
                    _curr_sbs.get(curr, 0.0),
                    tax_year, statement_end
                )
                if neg_days and curr not in fx_results:
                    fx_results[curr] = {
                        'gain': 0.0, 'loss': 0.0, 'net': 0.0,
                        'raw_gain': 0.0, 'raw_loss': 0.0, 'raw_net': 0.0,
                        'corrected_gain': 0.0, 'corrected_loss': 0.0, 'corrected_net': 0.0,
                        'lots_remaining': 0, 'disposals_count': 0,
                        'raw_disposals_count': 0, 'corrected_disposals_count': 0,
                        'days_negative': len(neg_days),
                        'final_balance': timeline[-1][4] if timeline else _curr_sbs.get(curr, 0.0),
                        'starting_balance': _curr_sbs.get(curr, 0.0),
                    }
            fx_total_gain = csv_data['fx_total_gain']
            fx_total_loss = csv_data['fx_total_loss']
            fx_source = 'csv'
            fx_option_a_meta = {
                'debt_repayments': 0,
                'debt_repayment_pnl': 0.0,
                'open_rows_with_pnl': [],
                'has_negative_balance': fx_has_negative_balance,
                'correction_enabled': fx_margin_correction_enabled,
                'csv_raw_only': fx_has_negative_balance and not fx_margin_correction_enabled,
                'corrected_total': sum(d.get('corrected_net', d.get('net', 0.0)) for d in fx_results.values()),
                'raw_total': sum(d.get('raw_net', d.get('net', 0.0)) for d in fx_results.values()),
            }
            if fx_has_negative_balance and not fx_margin_correction_enabled:
                print(f"FX: IBKR-CSV-Rohwerte übernommen — Saldo-Korrektur ist deaktiviert.")
            else:
                print(f"FX: Exakte Werte aus IBKR Standard-Bericht übernommen.")

    # Option C: FIFO approximation from fx_transactions.csv (mit Saldo-Korrektur)
    fx_path = os.path.join(ib_tax_dir, 'fx_transactions.csv')
    if (not fx_dollar_view and not fx_results and os.path.exists(fx_path)
            and base_currency == 'EUR'):
        fx_transactions = load_csv(fx_path)
        fx_results, fx_total_gain, fx_total_loss, fx_has_prior_data = calculate_fx_gains(
            loaded_trades, fx_transactions, tax_year, base_currency, statement_end
        )
        for data in fx_results.values():
            data['corrected_gain'] = data.get('gain', 0.0)
            data['corrected_loss'] = data.get('loss', 0.0)
            data['corrected_net'] = data.get('net', 0.0)
            data['corrected_disposals_count'] = data.get('disposals_count', 0)
            if not fx_margin_correction_enabled:
                data['gain'] = data.get('raw_gain', data.get('gain', 0.0))
                data['loss'] = data.get('raw_loss', data.get('loss', 0.0))
                data['net'] = data.get('raw_net', data.get('net', 0.0))
                data['disposals_count'] = data.get('raw_disposals_count', data.get('disposals_count', 0))
        if not fx_margin_correction_enabled:
            fx_total_gain = sum(d.get('gain', 0.0) for d in fx_results.values())
            fx_total_loss = sum(d.get('loss', 0.0) for d in fx_results.values())
        fx_option_a_meta = {
            'debt_repayments': 0,
            'debt_repayment_pnl': 0.0,
            'open_rows_with_pnl': [],
            'has_negative_balance': fx_has_negative_balance,
            'correction_enabled': fx_margin_correction_enabled,
            'corrected_total': sum(d.get('corrected_net', d.get('net', 0.0)) for d in fx_results.values()),
            'raw_total': sum(d.get('raw_net', d.get('net', 0.0)) for d in fx_results.values()),
        }
        fx_source = 'fifo'

    if fx_results:
        # FX gains/losses go into Topf 2 (verzinsliches Fremdwährungsguthaben → §20 Abs. 2 S. 1 Nr. 7)
        options_gain += fx_total_gain
        options_loss += fx_total_loss
        if fx_total_gain > 0:
            add_topf2_detail('Devisen', fx_total_gain)
        if fx_total_loss < 0:
            add_topf2_detail('Devisen', fx_total_loss)
        print(f"FX Währungsgewinne: {fx_total_gain:,.2f} EUR, Währungsverluste: {fx_total_loss:,.2f} EUR")
        for curr, data in sorted(fx_results.items()):
            print(f"  {curr}: Gewinn {data['gain']:,.2f}, Verlust {data['loss']:,.2f}, Netto {data['net']:,.2f} EUR ({data['disposals_count']} Veräußerungen)")

    # Load MTM summary for plausibility comparison. Both references are stated
    # in the account base; next to EUR results only an EUR account can use them.
    fx_mtm = {}
    fx_mtm_path = os.path.join(ib_tax_dir, 'fx_mtm_summary.csv')
    if base_currency == 'EUR' and os.path.exists(fx_mtm_path):
        for row in load_csv(fx_mtm_path):
            sym = row.get('symbol', '')
            total = float(row.get('total', 0) or 0)
            if sym:
                fx_mtm[sym] = total

    # Load IBKR's own fxTranslationGainLoss as reference
    fx_translation = 0.0
    fx_tgl_path = os.path.join(ib_tax_dir, 'fx_translation.csv')
    if base_currency == 'EUR' and os.path.exists(fx_tgl_path):
        tgl_rows = load_csv(fx_tgl_path)
        if tgl_rows:
            fx_translation = float(tgl_rows[0].get('fxTranslationGainLoss', 0) or 0)

    # --- Teilfreistellung (InvStG §20) ---
    # Apply partial exemption per ETF based on classification
    etf_gain_taxable = 0.0
    etf_loss_taxable = 0.0
    etf_div_taxable = 0.0
    etf_unknown_isins = []  # ISINs with subCategory=ETF but not in lookup table
    for isin in etf_isins:
        if _effective_classification(isin) is None and isin in etf_by_isin:
            etf_unknown_isins.append(isin)

    for (isin, _date_key, _currency), event in sorted(etf_wht_event_buckets.items()):
        ensure_etf_fund_entry(isin, _effective_classification(isin))['wht_events'].append(event)

    for isin, data in etf_by_isin.items():
        classification_confirmed = isin not in etf_unknown_isins
        tfs_rate = get_teilfreistellung(isin) if classification_confirmed else 0.0
        data['tfs_rate'] = tfs_rate
        data['classification_confirmed'] = classification_confirmed
        factor = (1 - tfs_rate) if classification_confirmed else 0.0
        data['gain_taxable'] = data['gain'] * factor
        data['loss_taxable'] = data['loss'] * factor
        data['div_taxable'] = data['div'] * factor
        etf_gain_taxable += data['gain_taxable']
        etf_loss_taxable += data['loss_taxable']
        etf_div_taxable += data['div_taxable']

    etf_wht_reported = get_withholding_tax_for_reporting(etf_wht_eur)
    etf_wht_calculation = calculate_kap_inv_wht_for_mode(
        etf_by_isin,
        dba_wht_beta_enabled=dba_wht_beta_enabled,
        treaty_rate_getter=get_foreign_tax_treaty_rate,
    )
    etf_wht_anrechenbar = etf_wht_calculation['creditable_tax_eur']
    etf_net_taxable = etf_gain_taxable + etf_loss_taxable + etf_div_taxable

    if etf_by_isin:
        classified_raw = sum(
            data['gain'] + data['loss'] + data['div']
            for data in etf_by_isin.values()
            if data.get('classification_confirmed')
        )
        tfs_reduction = classified_raw - etf_net_taxable
        print(f"InvStG ETFs: {len(etf_by_isin)} Fonds/Prueffaelle erkannt. "
              f"Gewinne {etf_invstg_gain:,.2f}, Verluste {etf_invstg_loss:,.2f}, "
              f"Dividenden {etf_dividends_eur:,.2f}, WHT {etf_wht_reported:,.2f} EUR. "
              f"Teilfreistellung: {tfs_reduction:,.2f} EUR Reduktion.")
    if etf_unknown_isins:
        print(
            f"  (!) {len(etf_unknown_isins)} ETF(s) nicht in der "
            "Klassifizierungstabelle — keine Formularzuordnung ohne "
            "ausdrueckliche Fondsart-Bestaetigung; steuerpflichtiger Wert und "
            "anrechenbare Quellensteuer bleiben bis dahin null."
        )

    # --- Per-Lot FX Correction (CLOSED_LOT Tageskurs-Methode) ---
    # Compares IBKR method (net PnL × close rate) vs. correct method
    # (proceeds × close rate - cost × open rate) per FIFO lot.
    # Delta per lot = cost_trade_ccy × (fxRate_close - fxRate_open)
    # IBKR CLOSED_LOT: cost > 0 bei Longs (Kaufpreis), cost < 0 bei Shorts (Verkaufserlös)

    # Build lookup for CLOSED_LOT-proven put assignment basis corrections.
    # Usually this is the embedded premium.  For KAP-INV it may additionally be
    # a foreign basis reduction (for example ROC) that must not reduce the
    # German fund basis (Issue #88).
    # Same-Year- + Cross-Year-Korrekturen als FIFO-Lots (Issue #54/#55; Doku:
    # _build_tageskurs_put_adjustments).
    _tageskurs_put_adj = _build_tageskurs_put_adjustments(
        _cy_tageskurs_put_lots, _xy_tageskurs_lots,
        alias_map=underlying_alias_map)

    # Per-Share-Korrektur-Maps fuer die Bruttozuordnung (Mechanik + Doku:
    # _build_tageskurs_pnl_adjustment_maps / _consume_tageskurs_pnl_adjustment).
    _closing_quantities = _closing_quantity_by_execution(_alias_closed_lots)
    _tageskurs_pnl_adj_exact, _tageskurs_pnl_adj_date = \
        _build_tageskurs_pnl_adjustment_maps(
            debug_rows, alias_map=underlying_alias_map,
            closing_quantities=_closing_quantities)
    _tageskurs_ttax_exact, _tageskurs_ttax_date = \
        _build_tageskurs_pnl_adjustment_maps(
            debug_rows, alias_map=underlying_alias_map,
            field='transaction_tax_eur',
            closing_quantities=_closing_quantities)

    fx_correction_total = 0.0
    fx_correction_details = []
    fx_corr_by_topf = {
        'Topf1': 0.0, 'Topf2': 0.0, 'KAP-INV': 0.0,
    }
    fx_correction_kap_inv_taxable = 0.0
    fx_correction_kap_inv_by_isin = {}
    # Per-Topf gain/loss adjustments for consistent Zeilen 20/22/23
    fx_corr_gain_adj = {
        'Topf1': 0.0, 'Topf2': 0.0, 'KAP-INV': 0.0,
    }
    fx_corr_loss_adj = {
        'Topf1': 0.0, 'Topf2': 0.0, 'KAP-INV': 0.0,
    }
    closed_lots_path = os.path.join(ib_tax_dir, 'closed_lots.csv')
    if os.path.exists(closed_lots_path) or tbill_maturity_lots:
        import bisect

        closed_lots = load_csv(closed_lots_path)

        # Every lot is denominated in its instrument currency, not necessarily
        # the account's base currency. Keep independent currency -> EUR maps.
        conv_rates_by_currency = defaultdict(dict)
        for (currency, day), rate in to_eur.items():
            conv_rates_by_currency[currency][day] = rate

        # Rate day = IBKR's tradeDate, not the calendar day of the ET
        # timestamp: Asian listings and US overnight fills on an ET evening
        # belong to the next trading day, and IBKR's own fxRateToBase applies
        # to tradeDate. tradeDate approximates the contract date (BMF Rn. 85);
        # CME holiday sessions carry the next business day.
        # (conid, dateTime) resolves to exactly one tradeDate in every real
        # export. The lot transactionID points at the opening fill; it is
        # trusted when that fill carries the lot's timestamp (conid change,
        # e.g. a split) or the same conid on the same ET day (IBKR sometimes
        # writes a synthetic lot timestamp such as 20:26:00).
        trade_day_by_fill = {}
        trade_by_tx = {}
        for trade in trades:
            trade_day = (trade.get('tradeDate') or '')[:10]
            if not trade_day:
                continue
            trade_day_by_fill[
                (trade.get('conid', ''), trade.get('dateTime', ''))
            ] = trade_day
            if trade.get('transactionID'):
                trade_by_tx[trade['transactionID']] = trade

        def lot_trade_day(lot, timestamp, tx_id=''):
            conid = lot.get('conid', '')
            day = trade_day_by_fill.get((conid, timestamp)) if conid else None
            if not day and tx_id:
                opener = trade_by_tx.get(tx_id)
                if opener is not None and (
                        opener.get('dateTime') == timestamp
                        or (conid and opener.get('conid') == conid
                            and (opener.get('dateTime') or '')[:10]
                            == timestamp[:10])):
                    day = (opener.get('tradeDate') or '')[:10]
            return day or timestamp[:10]

        daily_exch = defaultdict(lambda: defaultdict(list))
        daily_book = defaultdict(lambda: defaultdict(list))
        for trade in loaded_trades:
            currency = trade.get('currency', '')
            fx = safe_float(trade.get('fxRateToBase'), 0)
            dt = (trade.get('tradeDate') or trade.get('dateTime') or '')[:10]
            if not currency or fx <= 0 or not dt:
                continue
            # Cancelled fills and currency conversions do not carry the
            # instrument's daily rate (automatic conversions deviate from
            # ConversionRate in real exports).
            if (trade.get('transactionType') == 'TradeCancel'
                    or trade.get('assetCategory') == 'CASH'):
                continue
            if _source_base_currency(trade, base_currency) == 'USD':
                # fxRateToBase is currency -> USD, not currency -> EUR.
                # Rows of an EUR-base prior-year export already quote to EUR.
                trade_day = parse_date(dt)
                if trade_day is None:
                    continue
                try:
                    fx *= _usd_to_eur_rate(trade_day, usd_to_eur_rates)
                except FxCurrencyError:
                    # No USD/EUR rate for this (history) day. A lot opened
                    # that day gets the substitute rate and the Prüffall
                    # tageskurs_kaufkurs_ersatz; unrelated trades stay out.
                    continue
            daily = (daily_book if trade.get('transactionType') == 'BookTrade'
                     else daily_exch)
            daily[currency][dt].append(fx)

        fx_maps = {}
        currencies = (set(daily_exch) | set(daily_book)
                      | set(conv_rates_by_currency))
        if base_currency == 'USD':
            currencies.add('USD')
        for currency in currencies:
            if base_currency == 'USD' and currency == 'USD':
                fx_map = {d.strftime('%Y-%m-%d'): r
                          for d, r in usd_to_eur_rates.items()}
            else:
                fx_map = {}
                for day in set(daily_exch[currency]) | set(daily_book[currency]):
                    values = (daily_exch[currency].get(day)
                              or daily_book[currency][day])
                    fx_map[day] = sum(values) / len(values)
            # ConversionRate wins on the days it covers; trade rates stay for
            # the remaining days. Replacing the whole series would drop a
            # purchase rate the export does carry and fall back to the
            # nearest earlier official rate instead.
            fx_map.update(conv_rates_by_currency.get(currency, {}))
            fx_maps[currency] = fx_map

        fx_dates_by_currency = {c: sorted(rates) for c, rates in fx_maps.items()}
        print("  Tageskurs FX-Quellen je Währung: " + ", ".join(
            f"{c} ({len(rates)} Tageskurse, "
            f"{'ConversionRate' if conv_rates_by_currency.get(c) else 'Fallback'})"
            for c, rates in sorted(fx_maps.items()) if c != 'EUR'))

        def lookup_fx(currency, date_str):
            if currency == 'EUR':
                return 1.0
            fx_map = fx_maps.get(currency, {})
            fx_dates = fx_dates_by_currency.get(currency, [])
            day = date_str[:10] if date_str else ''
            if day in fx_map:
                return fx_map[day]
            if not fx_dates:
                return 0
            idx = bisect.bisect_left(fx_dates, day)
            if idx == 0:
                return fx_map[fx_dates[0]]
            if idx >= len(fx_dates):
                return fx_map[fx_dates[-1]]
            return fx_map[fx_dates[idx - 1]]

        lots_processed = 0
        # Bruttozuordnung je schließender Ausführung (_tageskurs_closing_trade_key):
        # Schlüssel -> [Topf, Ergebnis vor Tageskurs, Tageskurs-Delta].
        _tageskurs_gross_groups = {}
        _tageskurs_partnership_groups = {}
        # Gruppen mit übernommener Stillhalter-/TTAX-Korrektur
        # (_tageskurs_unlinked_lots_at_risk).
        _tageskurs_adjusted_groups = set()
        _tageskurs_executions = _tageskurs_execution_counts(trades)
        # Exakte Treffer aller Lots vor jedem Tagesfallback (Doku:
        # _claim_exact_tageskurs_adjustments).
        _tageskurs_pnl_adj_claims = _claim_exact_tageskurs_adjustments(
            [lot for lot in closed_lots
             if lot.get('assetCategory') == 'STK'],
            _tageskurs_pnl_adj_exact, alias_map=underlying_alias_map)
        _tageskurs_ttax_claims = _claim_exact_tageskurs_adjustments(
            closed_lots, _tageskurs_ttax_exact, by_instrument=True)

        # T-Bill-Rückzahlungen stehen nicht in closed_lots.csv, sondern als
        # Kapitalmaßnahme (_tbill_maturity_lots); ihre Tranchen werden wie
        # ein Verkauf am Fälligkeitstag korrigiert.
        for lot in closed_lots + tbill_maturity_lots:
            currency = lot.get('currency', '')
            if not currency or currency == 'EUR':
                continue
            report_date = parse_date(lot.get('reportDate') or lot.get('dateTime'))
            if not report_date or report_date.year != tax_year:
                continue

            # Skip FUT and CFD: their lot cost is the notional value, but no
            # notional changes hands (futures settle via margin; a CFD opening
            # moves only the commission). Correcting the notional would book
            # phantom FX gains; the realized difference is already converted
            # at its settlement rate.
            category = lot.get('assetCategory', '')
            if category in ('FUT', 'CFD'):
                continue

            # Skip assigned/exercised options (fifoPnlRealized ≈ 0):
            # - Short assignments (BUY): Premium already handled as Stillhalterprämie
            #   at option sell-date FX rate. Tageskurs correction would double-count.
            # - Long exercises (SELL): Cost bundled into stock's cost basis by IBKR.
            #   Tageskurs on the option lot is phantom.
            # Ein Börsen-Rückkauf zum Einstand (Ergebnis 0) ist keine Andienung:
            # der Zufluss-FIFO korrigiert dort die Vorjahresprämie, die
            # Kursdifferenz des Lots bleibt deshalb erhalten.
            if category in ('OPT', 'FOP', 'FSFOP'):
                lot_pnl = abs(safe_float(lot.get('fifoPnlRealized'), 0))
                closing_fill = trade_by_tx.get(lot.get('closingTransactionID') or '')
                exchange_close = (closing_fill is not None
                                  and closing_fill.get('transactionType') == 'ExchTrade')
                if lot_pnl < 0.01 and not exchange_close:
                    continue

            cost_raw = safe_float(lot.get('cost'), 0)
            cost_basis_adjustment_raw = 0.0
            invstg_basis_adjustment_raw = 0.0

            # Use the trade date for the FX lookup (§20 Abs. 4 S. 1 EStG:
            # "Veräußerungszeitpunkt"), resolved from the closing fill.
            # reportDate is the booking date: IBKR books expiries/assignments
            # on the next business day (e.g. Friday→Monday).
            # The CLOSED_LOT row carries the closing tradeDate itself.
            close_ts = lot.get('dateTime') or ''
            close_dt = ((lot.get('tradeDate') or '')[:10]
                        or (lot_trade_day(lot, close_ts) if close_ts
                            else (lot.get('reportDate') or '')[:10]))
            if (base_currency == 'EUR'
                    and not conv_rates_by_currency.get(currency)):
                # Fallback: lot rate converts this currency to EUR at close
                fx_close = safe_float(lot.get('fxRateToBase'), 0)
            else:
                # ConversionRate (EUR-base) or usd_to_eur_rates+ConversionRate (USD-base)
                fx_close = lookup_fx(currency, close_dt)
                # Eine Rückzahlung hat keinen Fill, der den Fälligkeitstag in
                # die Reihe bringt. Fehlt seine ConversionRate, gilt der Kurs
                # der TM-Zeile (IBKRs Kurs dieses Tages), nicht ein älterer.
                if (lot.get('tbill_maturity') and base_currency == 'EUR'
                        and close_dt not in conv_rates_by_currency.get(
                            currency, {})):
                    fx_close = (safe_float(lot.get('fxRateToBase'), 0)
                                or fx_close)

            open_dt = lot.get('openDateTime', '')
            open_fx_day = lot_trade_day(lot, open_dt,
                                        lot.get('transactionID', ''))
            # Eröffnung aus dem Closed Lot rekonstruiert: derselbe Kurs wie bei
            # der abgezogenen Prämie, eigener Hinweis statt Ersatzkurs.
            reconstructed_rate = (
                reconstructed_open_rates.get(_transfer_lot_key(lot))
                if category in ('OPT', 'FOP', 'FSFOP') else None)
            fx_open = reconstructed_rate or lookup_fx(currency, open_fx_day)

            # Kein Kurs vom Kauftag oder aus der Woche davor (Kaufjahr-XML
            # fehlt): Für USD gilt der EZB-Referenzkurs des Kauftags, wie in
            # opening_day_rate. Sonst bleibt der Kurs aus lookup_fx, also der
            # früheste bzw. letzte frühere verfügbare, und wird als Prüffall
            # sichtbar (Notice tageskurs_kaufkurs_ersatz). Sieben Tage decken
            # Wochenenden und Feiertage ab.
            open_rate_substitute_day = ''
            open_rate_ecb_day = ''
            _open_series = fx_dates_by_currency.get(currency) or []
            _open_day = open_fx_day[:10]
            if (not reconstructed_rate
                    and _open_day not in fx_maps.get(currency, {})):
                _idx = bisect.bisect_left(_open_series, _open_day)
                _used_day = _open_series[max(_idx - 1, 0)] if _open_series else ''
                _gap_from = parse_date(_used_day)
                _gap_to = parse_date(_open_day)
                if (_idx == 0 or _gap_from is None or _gap_to is None
                        or (_gap_to - _gap_from).days > 7):
                    ecb_rate = (ecb_opening_rate(currency, _gap_to)
                                if _gap_to else None)
                    if ecb_rate:
                        fx_open, open_rate_ecb_day = ecb_rate
                        ecb_rates_used = True
                    else:
                        open_rate_substitute_day = _used_day

            if fx_close <= 0 or fx_open <= 0:
                continue

            # For STK lots from put assignments, restore the same exact basis
            # adjustment already applied to the tax trade.  That is normally the
            # premium and, for an unambiguous KAP-INV assignment, the additional
            # foreign basis gap to the gross strike basis (Issue #88).
            if category == 'STK' and _tageskurs_put_adj:
                lot_sym = _canon_symbol(
                    _stock_symbol_for_matching(
                        lot, underlying_alias_map),
                    underlying_alias_map)
                if lot_sym in _tageskurs_put_adj:
                    lot_open_date = open_dt[:10]
                    lot_close_date = (lot.get('reportDate')
                                      or lot.get('dateTime') or '')[:10]
                    lot_qty = abs(safe_float(lot.get('quantity'), 0))
                    remaining = lot_qty
                    for adj_lot in _tageskurs_put_adj[lot_sym]:
                        if adj_lot['shares_remaining'] <= 0:
                            continue
                        if adj_lot['date'] and lot_open_date and adj_lot['date'] != lot_open_date:
                            continue
                        if (adj_lot.get('close_date') and lot_close_date
                                and adj_lot['close_date'] != lot_close_date):
                            continue
                        # Review F1: Praemien-Restore nur in kompatibler
                        # Waehrung (cost_raw ist in Lot-Waehrung; bei einem
                        # Alias-Listing-Paar waere das ein Waehrungsmix).
                        if not _alias_currency_ok(lot.get('currency'),
                                                  adj_lot.get('currency')):
                            continue
                        consumed = min(remaining, adj_lot['shares_remaining'])
                        basis_adjustment = (
                            consumed * adj_lot['correction_per_share_raw']
                        )
                        if cost_raw >= 0:
                            cost_raw += basis_adjustment
                        else:
                            cost_raw -= basis_adjustment
                        cost_basis_adjustment_raw += basis_adjustment
                        invstg_basis_adjustment_raw += consumed * safe_float(
                            adj_lot.get(
                                'invstg_basis_extra_per_share_raw'), 0.0
                        )
                        adj_lot['shares_remaining'] -= consumed
                        remaining -= consumed
                        if remaining <= 0:
                            break

            # Short aus einer Vorjahres-Call-Andienung: Eröffnungserlös ohne
            # die Prämie (_prior_call_short_premiums), cost_raw ist negativ.
            if category == 'STK' and call_short_lot_raw.get(_transfer_lot_key(lot)):
                premium_raw = call_short_lot_raw[_transfer_lot_key(lot)].pop(0)
                cost_raw += premium_raw
                cost_basis_adjustment_raw += premium_raw

            # Übertragener Short (_transfer_close_adjustments): die Prämie
            # ist schon aus dem Ergebnis der Schließung entfernt; ohne sie
            # bleibt keine Basis, deren Kurs sich ändern könnte.
            transfer_lot_adjustment_raw = 0.0
            if category in ('OPT', 'FOP', 'FSFOP'):
                pending = transfer_close['lot_raw'].get(_transfer_lot_key(lot))
                if pending:
                    transfer_lot_adjustment_raw = pending.pop(0)
                    cost_raw += transfer_lot_adjustment_raw
                    cost_basis_adjustment_raw += transfer_lot_adjustment_raw
                    if abs(cost_raw) < 1e-9:
                        # Ohne Basis wirkt kein Eröffnungskurs.
                        open_rate_substitute_day = open_rate_ecb_day = ''

            delta_basis = cost_raw * (fx_close - fx_open)
            lots_processed += 1

            # Determine topf
            sub = lot.get('subCategory', '')
            isin = lot.get('isin', '').strip()
            kap_inv_tfs_rate = None
            kap_inv_classification = ''
            is_partnership_lot = False
            if category == 'STK' and isin and (sub == 'ETF' or is_known_etf(isin)):
                cls = _effective_classification(isin)
                if cls == 'anlage_so':
                    continue  # Gold-ETCs excluded from KAP entirely
                if cls == 'personengesellschaft':
                    topf = 'Topf2'
                    is_partnership_lot = True
                # Keep routing identical to the main STK calculation above:
                # an IBKR ETF without a verified classification remains in
                # KAP-INV (0% TFS and blocked for form export), rather than
                # silently moving its Tageskurs delta to Topf 2.
                elif cls != 'no_invstg':
                    topf = 'KAP-INV'
                    kap_inv_tfs_rate = (
                        get_teilfreistellung(isin) if cls is not None else 0.0
                    )
                    kap_inv_classification = cls
                else:
                    topf = 'Topf2'
            elif category == 'STK':
                topf = 'Topf1'
            else:
                topf = 'Topf2'

            # Lot-Ergebnis so, wie es nach der Stillhalter-Korrektur in den
            # Pools steht (die Andienungsprämie ist dort bereits entfernt).
            pnl_raw = safe_float(lot.get('fifoPnlRealized'), 0)
            pnl_stillhalter_adjustment_raw = (
                _consume_tageskurs_pnl_adjustment(
                    lot, _tageskurs_pnl_adj_exact,
                    _tageskurs_pnl_adj_date,
                    alias_map=underlying_alias_map,
                    exact_claims=_tageskurs_pnl_adj_claims)
                if category == 'STK' else 0.0
            )
            pnl_before_tageskurs_raw = (pnl_raw - pnl_stillhalter_adjustment_raw
                                        - transfer_lot_adjustment_raw)
            # TTAX steckt in EUR schon im Pool-Ergebnis der Trade-Zeile
            # (§20 Abs. 4 EStG), aber nicht im Lot-PnL. Nur für die
            # Bruttozuordnung, nicht für die Kursdifferenz.
            transaction_tax_eur = _consume_tageskurs_pnl_adjustment(
                lot, _tageskurs_ttax_exact, _tageskurs_ttax_date,
                by_instrument=True, exact_claims=_tageskurs_ttax_claims)

            # delta_basis unterstellt, dass IBKR das Ergebnis zum Kurs des
            # Handelstags umgerechnet hat. Bei BookTrades mit späterem
            # Buchungstag (Verfall Freitag, Buchung Montag) ist fxRateToBase
            # aber die ConversionRate des Buchungstags (Issue #99, belegt an
            # allen echten Exporten). Den Unterschied zum tatsächlich
            # gebuchten Kurs mitkorrigieren; der Steuerkurs bleibt der
            # Handelstag (BMF Rn. 85). USD-Basis rechnet die Pools mit eigener
            # Tageskursreihe und bleibt hier unverändert.
            fx_booked = (safe_float(lot.get('fxRateToBase'), 0)
                         if base_currency == 'EUR' else 0.0)
            booking_rate_delta = (
                pnl_before_tageskurs_raw * (fx_close - fx_booked)
                if fx_booked > 0 else 0.0
            )
            delta = delta_basis + booking_rate_delta
            fx_correction_total += delta
            fx_corr_by_topf[topf] += delta
            if is_partnership_lot and isin:
                ensure_partnership_tax_item(isin)[
                    'observed_tageskurs_delta_eur'
                ] += delta
            if topf == 'KAP-INV' and isin:
                tfs_rate = kap_inv_tfs_rate if kap_inv_tfs_rate is not None else get_teilfreistellung(isin)
                classification_confirmed = kap_inv_classification is not None
                taxable_delta = (
                    delta * (1 - tfs_rate) if classification_confirmed else 0.0
                )
                if classification_confirmed:
                    fx_correction_kap_inv_taxable += taxable_delta
                info = get_etf_info(isin)
                if isin not in fx_correction_kap_inv_by_isin:
                    fx_correction_kap_inv_by_isin[isin] = {
                        'ticker': info['ticker'] if info else isin[:12],
                        'name': info['name'] if info else '',
                        'classification': kap_inv_classification,
                        'classification_confirmed': classification_confirmed,
                        'tfs_rate': tfs_rate,
                        'raw_delta': 0.0,
                        'taxable_delta': 0.0,
                    }
                fx_correction_kap_inv_by_isin[isin]['raw_delta'] += delta
                fx_correction_kap_inv_by_isin[isin]['taxable_delta'] += taxable_delta

            detail = {
                'symbol': lot.get('symbol', ''),
                'description': lot.get('description', ''),
                'isin': isin,
                'assetCategory': category,
                'subCategory': sub,
                'openDateTime': open_dt,
                'reportDate': (lot.get('reportDate') or lot.get('dateTime') or '')[:10],
                'quantity': lot.get('quantity', ''),
                'cost': cost_raw,
                'currency': lot.get('currency', ''),
                'fx_open': fx_open,
                'fx_close': fx_close,
                'fx_open_date': open_fx_day,
                'fx_open_substitute_date': open_rate_substitute_day,
                'fx_open_ecb_date': open_rate_ecb_day,
                'fx_close_date': close_dt,
                'fx_booked': fx_booked if fx_booked > 0 else None,
                'booking_rate_delta_eur': round(booking_rate_delta, 5),
                'delta_eur': round(delta, 5),
                'topf': topf,
                'underlyingSymbol': lot.get('underlyingSymbol', ''),
                'cost_basis_adjustment_raw': round(
                    cost_basis_adjustment_raw, 5
                ),
            }
            if topf == 'KAP-INV':
                detail['tfs_rate'] = kap_inv_tfs_rate if kap_inv_tfs_rate is not None else get_teilfreistellung(isin)
                detail['taxable_delta_eur'] = round(
                    delta * (1 - detail['tfs_rate'])
                    if kap_inv_classification is not None else 0.0,
                    5,
                )
            if invstg_basis_adjustment_raw > 0:
                detail['invstg_basis_adjustment_raw'] = round(
                    invstg_basis_adjustment_raw, 5
                )
            if lot.get('tbill_maturity'):
                detail['tbill_maturity'] = True
            fx_correction_details.append(detail)

            # Gain/loss shift per closing trade for consistent Zeilen 20/22/23
            detail['stillhalter_adjustment_raw'] = round(
                pnl_stillhalter_adjustment_raw, 5
            )
            # The base pools already exclude an assigned-put premium when that
            # premium was actually removed from the tax trade. Classify the FX
            # delta from that same corrected basis, not from IBKR's uncorrected
            # fifoPnlRealized value, converted at the rate actually booked.
            if base_currency == 'EUR':
                original_pnl = pnl_before_tageskurs_raw * (
                    fx_booked if fx_booked > 0 else fx_close)
            else:
                original_pnl = (
                    pnl_before_tageskurs_raw
                    * safe_float(lot.get('fxRateToBase'), 1.0)
                    * get_rate_for_date(report_date, usd_to_eur_rates)
                )
            original_pnl += transaction_tax_eur
            group_key = _tageskurs_closing_trade_key(
                lot, topf, _tageskurs_executions)
            group = _tageskurs_gross_groups.setdefault(
                group_key, [topf, 0.0, 0.0])
            group[1] += original_pnl
            group[2] += delta
            if is_partnership_lot and isin:
                _tageskurs_partnership_groups[group_key] = isin
            if (abs(pnl_stillhalter_adjustment_raw) > 1e-9
                    or abs(transfer_lot_adjustment_raw) > 1e-9
                    or abs(transaction_tax_eur) > 1e-9):
                _tageskurs_adjusted_groups.add(group_key)

        for group_key, (topf, group_pnl, group_delta) in _tageskurs_gross_groups.items():
            gross_adjustment = calculate_tageskurs_gross_adjustment(
                group_pnl, group_delta
            )
            fx_corr_gain_adj[topf] += gross_adjustment['gain_adjustment']
            fx_corr_loss_adj[topf] += gross_adjustment['loss_adjustment']
            partnership_isin = _tageskurs_partnership_groups.get(group_key)
            if partnership_isin:
                p_item = ensure_partnership_tax_item(partnership_isin)
                p_item['observed_tageskurs_gain_adj_eur'] += (
                    gross_adjustment['gain_adjustment']
                )
                p_item['observed_tageskurs_loss_adj_eur'] += (
                    gross_adjustment['loss_adjustment']
                )
        closed_lot_coverage['lots_without_closing_execution'] = (
            _tageskurs_unlinked_lots_at_risk(
                _tageskurs_gross_groups, _tageskurs_adjusted_groups))
        if closed_lot_coverage['lots_without_closing_execution']:
            print(f"  WARNUNG: {closed_lot_coverage['lots_without_closing_execution']} "
                  "Lot(s) ohne schliessende Ausfuehrung (Export ohne Transaction ID): "
                  "Aufteilung der Tageskurs-Korrektur auf Zeile 20/22/23 offen.")

        validate_tageskurs_gross_adjustments(
            fx_corr_by_topf, fx_corr_gain_adj, fx_corr_loss_adj
        )

        if lots_processed > 0:
            print(f"\nTageskurs-Korrektur (CLOSED_LOT): {lots_processed} Lots analysiert.")
            print(f"  FX-Korrektur gesamt: {fx_correction_total:>+12,.2f} EUR")
            for topf, val in sorted(fx_corr_by_topf.items()):
                if abs(val) > 0.01:
                    print(f"    {topf}: {val:>+12,.2f} EUR")

    # --- Anlage SO: Holding period analysis for Gold-ETCs (§23 EStG) ---
    anlage_so_result = {
        'total_gain': 0.0,
        'total_loss': 0.0,
        'taxable_gain': 0.0,     # holding period <= 1 year
        'taxable_loss': 0.0,     # holding period <= 1 year
        'tax_free_gain': 0.0,    # holding period > 1 year
        'tax_free_loss': 0.0,    # holding period > 1 year
        'unknown_gain': 0.0,     # no lot data → conservatively taxable
        'unknown_loss': 0.0,
        'details': [],           # per-lot details
        'by_isin': {},           # per-ISIN summary
    }

    if anlage_so_trades:
        # Try CLOSED_LOT data first (has openDateTime for exact holding period)
        closed_lots_for_so = []
        if os.path.exists(os.path.join(ib_tax_dir, 'closed_lots.csv')):
            all_closed = load_csv(os.path.join(ib_tax_dir, 'closed_lots.csv'))
            so_isins = {t['isin'] for t in anlage_so_trades}
            closed_lots_for_so = [
                lot for lot in all_closed
                if lot.get('isin', '').strip() in so_isins
                and lot.get('assetCategory') == 'STK'
            ]
            _annotate_lot_split_factors(closed_lots_for_so, stock_split_index)

        if closed_lots_for_so:
            # Use CLOSED_LOT data for exact per-lot holding period
            _so_lot_corr_total = 0.0
            for lot in closed_lots_for_so:
                report_date = parse_date(lot.get('reportDate') or lot.get('dateTime'))
                if not report_date or report_date.year != tax_year:
                    continue

                isin = lot.get('isin', '').strip()
                open_dt = parse_date(lot.get('openDateTime', ''))
                close_dt = report_date

                pnl_raw = safe_float(lot.get('fifoPnlRealized'), 0)
                fx = safe_float(lot.get('fxRateToBase'), 1.0)
                if base_currency == 'EUR':
                    pnl_eur = pnl_raw * fx
                else:
                    rate = get_rate_for_date(close_dt, usd_to_eur_rates)
                    pnl_eur = pnl_raw * fx * rate

                qty = safe_float(lot.get('quantity'), 0)
                info = get_etf_info(isin)
                ticker = info['ticker'] if info else isin[:12]

                # Lot-Level Stillhalter-Korrektur für Anlage-SO-Override (Issue #51):
                # Wenn dieser Lot über ein Put-Assignment entstanden ist, die eingebettete
                # Prämie aus der PnL rausrechnen (sonst Double-Count — Prämie ist bereits
                # separat in Topf 2 gebucht).
                if open_dt and _so_premium_lookup:
                    lot_sym = _canon_symbol(
                        _stock_symbol_for_matching(
                            lot, underlying_alias_map),
                        underlying_alias_map)
                    open_date_str = str(open_dt)[:10]
                    so_entry = _so_premium_lookup.get((lot_sym, open_date_str))
                    # Lot-Stücke nach einem Split in Andienungs-Stücke
                    # zurückrechnen (Issue #98); ohne belegtes Verhältnis
                    # keine Korrektur (Prüffall im Stillhalter-Pfad).
                    split_factor = lot.get('_split_factor', 1.0)
                    if so_entry and so_entry['shares'] > 0 and split_factor:
                        premium_for_lot = (so_entry['premium_eur']
                                           * abs(qty) / split_factor
                                           / so_entry['shares'])
                        pnl_eur -= premium_for_lot
                        _so_lot_corr_total += premium_for_lot

                if open_dt:
                    # §23 EStG: > 1 year holding = tax free
                    is_tax_free = close_dt > _so_one_year_later(open_dt)
                else:
                    is_tax_free = False  # conservative: taxable if unknown

                detail = {
                    'isin': isin, 'ticker': ticker,
                    'open_date': str(open_dt) if open_dt else '?',
                    'close_date': str(close_dt),
                    'quantity': qty,
                    'pnl_eur': pnl_eur,
                    'is_tax_free': is_tax_free,
                }
                anlage_so_result['details'].append(detail)
                anlage_so_result['total_gain'] += max(pnl_eur, 0)
                anlage_so_result['total_loss'] += min(pnl_eur, 0)

                if is_tax_free:
                    anlage_so_result['tax_free_gain'] += max(pnl_eur, 0)
                    anlage_so_result['tax_free_loss'] += min(pnl_eur, 0)
                else:
                    anlage_so_result['taxable_gain'] += max(pnl_eur, 0)
                    anlage_so_result['taxable_loss'] += min(pnl_eur, 0)

                if isin not in anlage_so_result['by_isin']:
                    anlage_so_result['by_isin'][isin] = {
                        'ticker': ticker, 'name': info['name'] if info else '',
                        'taxable': 0.0, 'tax_free': 0.0, 'total': 0.0,
                    }
                anlage_so_result['by_isin'][isin]['total'] += pnl_eur
                if is_tax_free:
                    anlage_so_result['by_isin'][isin]['tax_free'] += pnl_eur
                else:
                    anlage_so_result['by_isin'][isin]['taxable'] += pnl_eur

            print(f"\nAnlage SO (§23 EStG): {len(anlage_so_result['details'])} Gold-ETC-Lots analysiert.")
            if _so_lot_corr_total > 0.01:
                print(f"  Stillhalter-Korrektur (Lot-Level): -{_so_lot_corr_total:,.2f} EUR (Prämie bereits in Topf 2).")
        else:
            # Fallback: own FIFO from trades for holding period
            # Build buy lots per ISIN from all trades (including history)
            so_isins = {t['isin'] for t in anlage_so_trades}
            buy_lots = defaultdict(list)  # isin -> list of (date, qty_remaining, qty_original)

            for t in trades:
                isin = t.get('isin', '').strip()
                if isin not in so_isins:
                    continue
                sub = t.get('subCategory', '')
                # Wie im Routing: Kaeufe ohne subCategory=ETF zaehlen mit,
                # solange es Wertpapierzeilen der SO-ISIN sind (Feldauswahl
                # der Flex Query ist je Sektion frei).
                if sub != 'ETF' and t.get('assetCategory') != 'STK':
                    continue
                qty = safe_float(t.get('quantity'), 0)
                buy_sell = t.get('buySell', '')
                dt = parse_date(t.get('dateTime') or t.get('tradeDate'))
                if not dt:
                    continue
                if buy_sell == 'BUY' and qty > 0:
                    buy_lots[isin].append({'date': dt, 'remaining': qty, 'original': qty})

            # Sort buy lots FIFO (oldest first)
            for isin in buy_lots:
                buy_lots[isin].sort(key=lambda x: x['date'])

            # Process sales (only tax-year) with FIFO matching
            for t in anlage_so_trades:
                isin = t['isin']
                pnl_eur = t['pnl_eur']
                sell_qty = abs(t['quantity'])
                sell_date = parse_date(t['reportDate'] or t['dateTime'])

                info = get_etf_info(isin)
                ticker = info['ticker'] if info else isin[:12]

                if isin not in anlage_so_result['by_isin']:
                    anlage_so_result['by_isin'][isin] = {
                        'ticker': ticker, 'name': info['name'] if info else '',
                        'taxable': 0.0, 'tax_free': 0.0, 'total': 0.0,
                    }

                anlage_so_result['total_gain'] += max(pnl_eur, 0)
                anlage_so_result['total_loss'] += min(pnl_eur, 0)
                anlage_so_result['by_isin'][isin]['total'] += pnl_eur

                lots = buy_lots.get(isin, [])
                if sell_qty > 0 and lots and sell_date:
                    # FIFO matching
                    remaining_sell = sell_qty
                    matched_tax_free = 0.0
                    matched_taxable = 0.0
                    for lot in lots:
                        if lot['remaining'] <= 0:
                            continue
                        match = min(lot['remaining'], remaining_sell)
                        if sell_date > _so_one_year_later(lot['date']):
                            matched_tax_free += match
                        else:
                            matched_taxable += match
                        lot['remaining'] -= match
                        remaining_sell -= match
                        if remaining_sell <= 0:
                            break

                    total_matched = matched_tax_free + matched_taxable + remaining_sell
                    if total_matched > 0:
                        free_ratio = matched_tax_free / total_matched
                        taxable_ratio = 1.0 - free_ratio
                    else:
                        free_ratio = 0.0
                        taxable_ratio = 1.0

                    pnl_free = pnl_eur * free_ratio
                    pnl_taxable = pnl_eur * taxable_ratio

                    anlage_so_result['tax_free_gain'] += max(pnl_free, 0)
                    anlage_so_result['tax_free_loss'] += min(pnl_free, 0)
                    anlage_so_result['taxable_gain'] += max(pnl_taxable, 0)
                    anlage_so_result['taxable_loss'] += min(pnl_taxable, 0)
                    anlage_so_result['by_isin'][isin]['tax_free'] += pnl_free
                    anlage_so_result['by_isin'][isin]['taxable'] += pnl_taxable

                    detail = {
                        'isin': isin, 'ticker': ticker,
                        'open_date': 'FIFO',
                        'close_date': str(sell_date) if sell_date else '?',
                        'quantity': sell_qty,
                        'pnl_eur': pnl_eur,
                        'is_tax_free': free_ratio > 0.99,
                        'free_ratio': free_ratio,
                    }
                    anlage_so_result['details'].append(detail)
                else:
                    # No buy lots found → conservatively taxable
                    anlage_so_result['unknown_gain'] += max(pnl_eur, 0)
                    anlage_so_result['unknown_loss'] += min(pnl_eur, 0)
                    anlage_so_result['taxable_gain'] += max(pnl_eur, 0)
                    anlage_so_result['taxable_loss'] += min(pnl_eur, 0)
                    anlage_so_result['by_isin'][isin]['taxable'] += pnl_eur

            print(f"\nAnlage SO (§23 EStG): {len(anlage_so_trades)} Gold-ETC-Verkäufe, FIFO-Haltedauer berechnet.")

        so_taxable_net = anlage_so_result['taxable_gain'] + anlage_so_result['taxable_loss']
        so_free_net = anlage_so_result['tax_free_gain'] + anlage_so_result['tax_free_loss']
        print(f"  Steuerpflichtig (≤ 1 Jahr): {so_taxable_net:>+12,.2f} EUR")
        print(f"  Steuerfrei (> 1 Jahr):      {so_free_net:>+12,.2f} EUR")

    # Correct Anlage KAP Structure (2025):
    # Two separate "pots" (Töpfe) for loss offsetting:
    #
    # TOPF 1: Aktien (Stocks only)
    #   - Stock Gains - Stock Losses = Net Stocks
    #   - Stock losses can ONLY offset stock gains
    #
    # TOPF 2: Sonstiges (Everything else incl. Termingeschäfte from 2025)
    #   - Dividends + Interest + Option Gains - Option Losses = Net Sonstiges
    #
    # Zeile 19 = NET TOTAL (Topf 1 + Topf 2) - This is what gets taxed!
    # Zeile 20, 22, 23 are "Davon" (breakdown) lines
    
    # Calculate pools
    topf_1_aktien = stocks_gain + stocks_loss  # Net stocks (stocks_loss is negative)
    topf_2_sonstiges = dividends_eur + interest_eur + options_gain + options_loss  # Net sonstiges (options_loss is negative)
    
    # Zeile 19 = NET value (after loss offsetting)
    zeile_19_netto = topf_1_aktien + topf_2_sonstiges
    
    # Zeile 20 - "Davon: Aktiengewinne" (gross, for information)
    zeile_20_stock_gains = stocks_gain
    
    # Zeile 22 - "Verluste ohne Aktien" (absolute value, positive number for form)
    zeile_22_other_losses = abs(options_loss)

    # Zeile 23 - "Aktienverluste" (absolute value, positive number for form)
    zeile_23_stock_losses = abs(stocks_loss)

    # Sort trade details chronologically for reporting
    # Alle Korrekturen sind abgeschlossen. Die interne Identität darf auch in
    # Jahren ohne Stillhalter-Fall nicht in Report/Export gelangen.
    for row in debug_rows:
        row.pop('_trade_oid', None)
        row.pop('_conid', None)
        row.pop('_transaction_id', None)
    debug_rows.sort(key=lambda r: r.get('dateTime', '') or r.get('reportDate', '') or 'zzzz')

    # Alle je in diesem Report vorkommenden ETF-ISINs (unabhängig von Bucket) —
    # wird von der GUI für die Anlage-SO-Override-Auswahl gebraucht (Issue #51).
    all_traded_etf_isins = sorted(
        set(isin for isin in etf_isins if isin)
        | set(isin for isin in etf_by_isin.keys() if isin)
        | set(t.get('isin', '') for t in anlage_so_trades if t.get('isin'))
    )
    classification_review_items = []
    for isin in all_traded_etf_isins:
        if not requires_classification_review(isin):
            continue
        info = get_etf_info(isin) or {}
        classification_review_items.append({
            'isin': isin,
            'ticker': info.get('ticker', isin[:12]),
            'name': info.get('name', ''),
            'routing_classification': get_routing_classification(isin),
            'review_reason': info.get(
                'review_reason', 'Steuerliche Klassifikation nicht belegt.'
            ),
        })

    # Foreign tax on fund distributions is entered on Anlage KAP line 41,
    # not on KAP-INV. Keep the legacy non-fund field separate for reconciliation.
    zeile_41_withholding_tax_eur = withholding_tax_eur + etf_wht_anrechenbar

    report_data = {
        "zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur": domestic_taxed_dividends_eur,
        "zeile_19_netto_eur": zeile_19_netto,
        "zeile_20_stock_gains_eur": zeile_20_stock_gains,
        "zeile_22_other_losses_eur": zeile_22_other_losses,
        "zeile_23_stock_losses_eur": zeile_23_stock_losses,
        "zeile_37_kapitalertragsteuer_eur": zeile_37_kapitalertragsteuer_eur,
        "zeile_38_solidaritaetszuschlag_eur": zeile_38_solidaritaetszuschlag_eur,
        "zeile_41_withholding_tax_eur": zeile_41_withholding_tax_eur,
        # Pool details
        "topf_1_aktien_netto": topf_1_aktien,
        "topf_2_sonstiges_netto": topf_2_sonstiges,
        "no_invstg_income_by_isin": no_invstg_income_by_isin,
        "partnership_tax_items": partnership_tax_items,
        # Keep old keys for backward compatibility
        "dividends_eur": dividends_eur,
        "domestic_taxed_dividends_eur": domestic_taxed_dividends_eur,
        "interest_eur": interest_eur,
        "debit_interest_eur": debit_interest_eur,
        # Laufende Gebuehren/Umsatzsteuer (OFEE/STAX) — nachrichtlich,
        # nicht Teil der Ertragsrechnung. TTAX wird nur bei eindeutigem
        # Trade-/Lot-Match automatisch beruecksichtigt.
        "other_fees_eur": other_fees_eur,
        "stocks_gain_eur": stocks_gain,
        "stocks_loss_eur": stocks_loss,
        "stocks_net_eur": stocks_gain + stocks_loss,
        "options_gain_eur": options_gain,
        "options_loss_eur": options_loss,
        "options_net_eur": options_gain + options_loss,
        "topf2_by_category": topf2_by_category,
        "withholding_tax_eur": withholding_tax_eur,
        "domestic_withholding_tax_eur": domestic_withholding_tax_eur,
        "base_currency": base_currency,
        "tax_year": tax_year,
        # FX currency gains/losses
        "fx_results": fx_results,
        "fx_total_gain": fx_total_gain,
        "fx_total_loss": fx_total_loss,
        "fx_mtm": fx_mtm,
        "fx_translation": fx_translation,
        "fx_has_prior_data": fx_has_prior_data,
        "fx_source": fx_source,
        "fx_unresolved": fx_unresolved,
        # Issue #59: Saldo-Korrektur-Metadaten (Margin-Schulden)
        "fx_option_a_meta": fx_option_a_meta,
        "fx_has_negative_balance": fx_has_negative_balance,
        "fx_margin_correction_enabled": fx_margin_correction_enabled,
        "dba_wht_beta_enabled": bool(dba_wht_beta_enabled),
        "xml_has_fx_data": xml_has_fx_data,
        "csv_category_totals": csv_category_totals,
        "csv_income_totals": csv_income_totals,
        # Per-lot FX correction (Tageskurs-Methode)
        "fx_correction_total": fx_correction_total,
        "fx_correction_by_topf": fx_corr_by_topf,
        "fx_correction_kap_inv_taxable": fx_correction_kap_inv_taxable,
        "fx_correction_kap_inv_by_isin": fx_correction_kap_inv_by_isin,
        "fx_correction_details": fx_correction_details,
        "fx_corr_gain_adj": fx_corr_gain_adj,
        "fx_corr_loss_adj": fx_corr_loss_adj,
        # InvStG / Anlage KAP-INV
        "kap_inv": {
            "etf_gain_raw_eur": etf_invstg_gain,
            "etf_loss_raw_eur": etf_invstg_loss,
            "etf_gain_taxable_eur": etf_gain_taxable,
            "etf_loss_taxable_eur": etf_loss_taxable,
            "etf_dividends_raw_eur": etf_dividends_eur,
            "etf_dividends_taxable_eur": etf_div_taxable,
            "etf_wht_eur": etf_wht_reported,
            "etf_wht_anrechenbar_eur": etf_wht_anrechenbar,
            "wht_events": etf_wht_calculation['events'],
            "wht_review_items": etf_wht_calculation['review_items'],
            "etf_net_taxable_eur": etf_net_taxable,
            "etf_by_isin": etf_by_isin,
            "etf_unknown_isins": etf_unknown_isins,
            "etf_stillhalter_premium_eur": etf_stillhalter_premium_eur,
        },
        # Anlage SO (§23 EStG — physische Gold-ETCs)
        "anlage_so": anlage_so_result,
        # Alle ETF-ISINs, die im Report auftauchen (für GUI-Override-Auswahl)
        "all_traded_etf_isins": all_traded_etf_isins,
        "anlage_so_overrides_applied": sorted(anlage_so_overrides_set),
        # Manuell als "Kein Investmentfonds" (Topf 2) zugeordnete ISINs
        "no_invstg_overrides_applied": sorted(no_invstg_overrides_set),
        "classification_review_items": classification_review_items,
        # Trade-level details for FA reporting (Issue #17)
        "trade_details": debug_rows,
        # Plausibility Metadata
        "has_trade_price": has_trade_price,
        "audit": {
            "funds_processed": funds_processed,
            "funds_skipped_year": funds_skipped_year,
            "raw_div_base": raw_div_base,
            "raw_tax_base": raw_tax_base,
            "prior_year_withholding": prior_year_withholding,
            # Korrekturen ohne Ausschuettung im Export bei Abdeckung erst nach
            # dem 1. Januar: im Steuerjahr verrechnet, Jahr nicht belegt.
            "withholding_year_unresolved": withholding_year_unresolved,
            "added_from_summary": added_from_summary,
            "usd_to_eur_rates_count": len(usd_to_eur_rates),
            "ecb_rates_used": ecb_rates_used,
            "fx_rate_parse_failures": fx_rate_parse_failures,
            # Realisierte PnL ohne Topf-Zuordnung (unbekannte assetCategory).
            # Leer = alles zugeordnet; Eintraege sind ein Prueffall, kein Fehler.
            "unrouted_asset_categories": sorted(
                unrouted_asset_categories.values(), key=lambda e: e['category']
            ),
            # Nachrichtlich: CFD-Finanzierungsseite (Issue #85). Die Ertraege
            # stecken in interest_eur, die Kosten in debit_interest_eur.
            "cfd_interest_income_eur": cfd_interest_income_eur,
            "cfd_financing_cost_eur": cfd_financing_cost_eur,
            # Laufende Gebuehren/Umsatzsteuer je Code (nur nachrichtlich) und
            # Cash-Buchungen ohne sichere automatische Zuordnung (Prueffall).
            "fee_by_activity_code": dict(sorted(fee_by_activity_code.items())),
            "transaction_tax": transaction_tax_audit,
            # CLOSED_LOT-Abdeckung: lot_rows=0 bei closing_trades>0 heisst
            # Flex Query ohne "Closed Lots" (Notice closed_lots_missing).
            "closed_lot_coverage": closed_lot_coverage,
            # Fehlt die Sektion CorporateActions, sind Splits zwischen
            # Andienung und Verkauf nicht erkennbar (Notice
            # corporate_actions_missing).
            "corporate_actions_coverage": corporate_actions_coverage,
            # Exporte ohne Statement of Funds (Notice funds_section_missing).
            "funds_gaps": funds_gaps,
            "fx_ledger": fx_ledger_audit,
            "unhandled_activity_codes": sorted(
                unhandled_activity_codes.values(), key=lambda e: e['code']
            ),
            # Issue #83: erkannte Symbol-Aliasse (kanonisch → abweichende
            # Schreibweisen), z.B. {'CONd': ['CON']} oder Ticker-Renames.
            "underlying_symbol_aliases": underlying_symbol_aliases,
            "stillhalter_count": stillhalter_count,
            "stillhalter_premium_eur": stillhalter_premium_eur,
            "put_nosell_premium_eur": put_nosell_premium_eur,
            "stk_correction_cy": stk_gain_corr_cy + stk_loss_corr_cy,
            "etf_correction_cy": etf_gain_corr_cy + etf_loss_corr_cy,
            "partnership_correction_cy": (
                partnership_gain_corr_cy + partnership_loss_corr_cy
            ),
            "stillhalter_unmatched": stillhalter_unmatched,
            "stillhalter_corrections_dropped": stillhalter_corrections_dropped,
            "stock_split_adjustments": stock_split_adjustments,
            "future_assignment_corrections": future_assignment_corrections,
            "stillhalter_open_short": stillhalter_open_short,
            "stillhalter_details": stillhalter_details,
            "cross_year_premium_eur": cross_year_premium_eur,
            "cross_year_by_year": cross_year_by_year,
            "cross_year_put_corrections": cross_year_put_corrections,
            "cross_year_put_total": cross_year_put_total,
            "no_invstg_gain": no_invstg_gain,
            "no_invstg_loss": no_invstg_loss,
            "partnership_gain": partnership_gain,
            "partnership_loss": partnership_loss,
            "partnership_ttax_eur": partnership_ttax_eur,
            "partnership_tax_items_count": len(partnership_tax_items),
            "zufluss_premium_eur": zufluss_premium_eur,
            "zufluss_count": zufluss_count,
            "zufluss_details": zufluss_details,
            "open_short_lots": open_short_lots,
            "preview_distributions": [
                event for event in preview_distributions.values()
                if event['withheld'] or event['refunded']
            ],
            "long_option_bases": _open_long_option_bases(
                trades, base_currency, usd_to_eur_rates, to_eur,
                option_transfers['longs_in'] + [
                    t for t in option_transfers['outs'] if t['buySell'] == 'SELL']),
            "account_ids": [account_id] if account_id else [],
            "option_transfers_in": option_transfers_in,
            "option_transfer_assignments": option_transfer_assignments,
            "transferred_assignment_sales": transferred_assignment_sales,
            "prior_assignments_suspected": prior_assignments_suspected,
            "transfer_premium_correction_eur": transfer_premium_correction_eur,
            "transfer_zufluss_details": transfer_zufluss_details,
            "prior_zufluss_correction_eur": prior_zufluss_correction_eur,
            "prior_zufluss_details": prior_zufluss_details,
            "zufluss_unmatched": zufluss_unmatched,
            "prior_openings_from_lots": prior_openings_from_lots,
            "option_close_open_unresolved": option_close_open_unresolved,
            "occ_rename_matches": occ_rename_matches,
        }
    }

    # Keep unchanged reports byte-for-byte stable: the audit key only exists
    # when an additional KAP-INV basis reduction was actually repaired.
    if invstg_put_basis_adjustments:
        report_data['audit']['invstg_put_basis_adjustments'] = \
            invstg_put_basis_adjustments

    if unrouted_asset_categories:
        total_unrouted = sum(e['pnl_eur'] for e in unrouted_asset_categories.values())
        print(f"  (!) WARNUNG: {len(unrouted_asset_categories)} Instrumentenkategorie(n) ohne "
              f"Topf-Zuordnung, Saldo {total_unrouted:,.2f} EUR. Diese Ergebnisse fehlen in "
              f"Anlage KAP und muessen manuell geprueft werden.")
        for entry in sorted(unrouted_asset_categories.values(), key=lambda e: e['category']):
            syms = ', '.join(entry['symbols'][:5])
            if len(entry['symbols']) > 5:
                syms += f" (+{len(entry['symbols']) - 5} weitere)"
            print(f"      {entry['category']}: {entry['count']} Position(en), "
                  f"{entry['pnl_eur']:,.2f} EUR{' — ' + syms if syms else ''}")

    if unhandled_activity_codes:
        total_unhandled = sum(e['amount_eur'] for e in unhandled_activity_codes.values())
        print(f"  (!) WARNUNG: {len(unhandled_activity_codes)} nicht automatisch "
              f"zugeordnete(r) Cash-Buchungscode(s), "
              f"Saldo {total_unhandled:,.2f} EUR. Diese Betraege sind in keiner Zeile enthalten "
              f"und muessen manuell geprueft werden.")
        for entry in sorted(unhandled_activity_codes.values(), key=lambda e: e['code']):
            desc = '; '.join(entry['descriptions'])
            print(f"      {entry['code']}: {entry['count']} Buchung(en), "
                  f"{entry['amount_eur']:,.2f} EUR{' — ' + desc[:90] if desc else ''}")

    print("\n" + "="*60)
    print(f"GERMAN TAX REPORT - ANLAGE KAP {tax_year}")
    print("="*60)
    if fx_unresolved:
        print('VORLAEUFIGER TEILBERICHT: Konto-FX-Sektion nicht ermittelt, '
              'nicht als null bewertet. Topf 2, Zeile 19 und Zeile 22 '
              'enthalten diesen Anteil nicht; vor Steuerabgabe klaeren.')
    print(f"Base Currency: {base_currency}")
    print("-" * 60)
    
    print("TOPF 1: AKTIEN (Separate Verrechnung)")
    print(f"    Aktiengewinne:         {stocks_gain:>12,.2f} EUR")
    print(f"    Aktienverluste:        {stocks_loss:>12,.2f} EUR")
    print(f"    ─────────────────────────────────────")
    print(f"    Saldo Aktien:          {topf_1_aktien:>12,.2f} EUR")
    
    print("-" * 60)
    print("TOPF 2: SONSTIGES (inkl. Termingeschäfte)")
    print(f"    Dividenden (netto):    {dividends_eur:>12,.2f} EUR")
    if domestic_taxed_dividends_eur > 0.01:
        print(f"    DE-Dividenden m. StAbz:{domestic_taxed_dividends_eur:>12,.2f} EUR  (separat Zeile 7)")
    print(f"    Zinsen:                {interest_eur:>12,.2f} EUR")
    if abs(debit_interest_eur) > 0.01:
        print(f"    Sollzinsen (n. abzf.): {debit_interest_eur:>12,.2f} EUR  (§20 Abs. 9 EStG, nicht in Berechnung)")
    if abs(cfd_interest_income_eur) > 0.01 or abs(cfd_financing_cost_eur) > 0.01:
        print(f"      davon CFD:           Zinsen {cfd_interest_income_eur:>9,.2f} / "
              f"Kosten {cfd_financing_cost_eur:>9,.2f} EUR")
    if abs(other_fees_eur) > 0.01:
        codes = ', '.join(f"{c} {v:,.2f}" for c, v in sorted(fee_by_activity_code.items()))
        print(f"    Sonstige Gebühren:     {other_fees_eur:>12,.2f} EUR  "
              f"(nachrichtlich, nicht in Berechnung: {codes})")
    if stillhalter_premium_eur > 0:
        print(f"    Stillhalterprämien:    {stillhalter_premium_eur:>12,.2f} EUR  ({stillhalter_count} Assignments)")
    print(f"    Sonstige Gewinne:      {options_gain:>12,.2f} EUR")
    print(f"    Sonstige Verluste:     {options_loss:>12,.2f} EUR")
    if topf2_by_category:
        print(f"      Aufschlüsselung:")
        for cat, vals in sorted(topf2_by_category.items()):
            net = vals['gain'] + vals['loss']
            print(f"        {cat:24s} G {vals['gain']:>10,.2f}  V {vals['loss']:>10,.2f}  N {net:>10,.2f}")
    print(f"    ─────────────────────────────────────")
    print(f"    Saldo Sonstiges:       {topf_2_sonstiges:>12,.2f} EUR")
    
    if fx_results:
        print("-" * 60)
        print("FREMDWÄHRUNGS-GEWINNE/VERLUSTE (FIFO, §20 Abs. 2 S. 1 Nr. 7)")
        for curr, data in sorted(fx_results.items()):
            mtm_val = fx_mtm.get(curr)
            mtm_info = f"  (MTM: {mtm_val:,.2f})" if mtm_val is not None else ""
            print(f"    {curr}: Gewinn {data['gain']:>10,.2f}  Verlust {data['loss']:>10,.2f}  Netto {data['net']:>10,.2f} EUR{mtm_info}")
        print(f"    ─────────────────────────────────────")
        print(f"    FX Gesamt Gewinn:      {fx_total_gain:>12,.2f} EUR")
        print(f"    FX Gesamt Verlust:     {fx_total_loss:>12,.2f} EUR")
        print(f"    FX Netto:              {fx_total_gain + fx_total_loss:>12,.2f} EUR")
        if fx_translation != 0:
            print(f"    IBKR Referenz (fxTranslationGainLoss): {fx_translation:>10,.2f} EUR")
        if not fx_has_prior_data:
            print(f"    (!) HINWEIS: Anfangsbestände zum 01.01.-Kurs angesetzt (Vereinfachung).")
            print(f"        Für exakte FIFO-Lots: Flex Query ab Kontoeröffnung laden.")
        else:
            print(f"    Multi-Year-Daten: FIFO-Lots vollständig ab Kontoeröffnung.")
        print(f"    (in Topf 2 enthalten)")

    if etf_by_isin:
        print("-" * 60)
        print("ANLAGE KAP-INV (InvStG Investmentfonds)")
        for isin, data in sorted(etf_by_isin.items(), key=lambda x: abs(x[1]['gain'] + x[1]['loss']), reverse=True):
            tfs_pct = int(data.get('tfs_rate', 0) * 100)
            net_raw = data['gain'] + data['loss']
            classification_label = (data.get('classification') or 'unbestaetigt')[:12]
            print(f"    {data['ticker']:6s} ({classification_label:12s} {tfs_pct:2d}% TFS)  G/V: {net_raw:>10,.2f}  Div: {data['div']:>8,.2f}  WHT: {data['wht']:>8,.2f}")
        print(f"    ─────────────────────────────────────")
        print(f"    ETF-Gewinne (roh):     {etf_invstg_gain:>12,.2f} EUR")
        print(f"    ETF-Verluste (roh):    {etf_invstg_loss:>12,.2f} EUR")
        print(f"    ETF-Dividenden (roh):  {etf_dividends_eur:>12,.2f} EUR")
        tfs_reduction = classified_raw - etf_net_taxable
        if abs(tfs_reduction) > 0.01:
            print(f"    Teilfreistellung:      {-tfs_reduction:>12,.2f} EUR")
        print(f"    ETF-Netto (klassifiziert, stpfl.): {etf_net_taxable:>8,.2f} EUR")
        print(f"    ETF-QSt (roh):         {etf_wht_reported:>12,.2f} EUR")
        print(f"    ETF-QSt anrechenbar (Anlage KAP Z. 41): {etf_wht_anrechenbar:>12,.2f} EUR")

    if partnership_tax_items:
        print("-" * 60)
        print("US-PERSONENGESELLSCHAFTEN (PRÜFHINWEIS · IN TOPF 2 ENTHALTEN)")
        print("    Katalogisierte US-Limited-Partnerships (§1 Abs. 3 Nr. 2 InvStG):")
        print("    Realisierte IBKR-Werte pragmatisch in Anlage KAP (Topf 2) enthalten.")
        print("    Streng nach deutschem Recht ggf. Schedule K-1/K-3 (z.B. taxpackagesupport.com)")
        print("    und Ueberleitungsrechnung pruefen; QSt nicht automatisch in Zeile 41.")
        for isin, item in sorted(partnership_tax_items.items()):
            p_topf2 = (
                item['observed_trade_pnl_eur']
                + item['observed_distributions_eur']
                + item['observed_other_cash_eur']
            )
            p_z22 = abs(min(0.0, item['observed_trade_loss_eur']))
            p_tk = item['observed_tageskurs_delta_eur']
            p_wht = get_withholding_tax_for_reporting(
                item['observed_withholding_tax_eur']
            )
            print(
                f"    {item['ticker']:6s} ({isin})  "
                f"Topf 2 (o. TK): {p_topf2:>+10,.2f}  "
                f"Verlust Z.22: {p_z22:>9,.2f}  "
                f"Tageskurs: {p_tk:>+9,.2f}  "
                f"QSt (n. Z.41): {p_wht:>8,.2f} EUR"
            )

    if anlage_so_result['details'] or anlage_so_result['total_gain'] != 0 or anlage_so_result['total_loss'] != 0:
        print("-" * 60)
        print("ANLAGE SO (§23 EStG — Private Veräußerungsgeschäfte)")
        print("    Physische Gold-ETCs mit Lieferanspruch (BFH VIII R 35/14, VIII R 4/15)")
        for isin, data in sorted(anlage_so_result['by_isin'].items(), key=lambda x: abs(x[1]['total']), reverse=True):
            print(f"    {data['ticker']:6s}  Gesamt: {data['total']:>10,.2f}  Stpfl.: {data['taxable']:>10,.2f}  Frei: {data['tax_free']:>10,.2f}")
        so_taxable = anlage_so_result['taxable_gain'] + anlage_so_result['taxable_loss']
        so_free = anlage_so_result['tax_free_gain'] + anlage_so_result['tax_free_loss']
        print(f"    ─────────────────────────────────────")
        print(f"    Steuerpflichtig (≤1J): {so_taxable:>12,.2f} EUR  → Anlage SO")
        print(f"    Steuerfrei (>1J):      {so_free:>12,.2f} EUR")
        print(f"    (NICHT auf Anlage KAP)")

    print("-" * 60)
    print("ZEILE 19 (Ausländische Kapitalerträge - NETTO):")
    print(f"    = Saldo Aktien + Saldo Sonstiges")
    print(f"    = {topf_1_aktien:,.2f} + {topf_2_sonstiges:,.2f}")
    print(f"    ═════════════════════════════════════")
    print(f"    ZEILE 19:              {zeile_19_netto:>12,.2f} EUR")
    if etf_by_isin:
        print(f"    KAP-INV (ETF netto):   {etf_net_taxable:>12,.2f} EUR")
    
    print("-" * 60)
    if domestic_taxed_dividends_eur > 0.01:
        print(f"ZEILE 7 (Kapitalerträge mit inländischem Steuerabzug): {domestic_taxed_dividends_eur:>12,.2f} EUR")
        print(f"ZEILE 37 (Kapitalertragsteuer):                       {zeile_37_kapitalertragsteuer_eur:>12,.2f} EUR")
        print(f"ZEILE 38 (Solidaritätszuschlag):                      {zeile_38_solidaritaetszuschlag_eur:>12,.2f} EUR")
    print(f"ZEILE 20 (Davon: Aktiengewinne):   {zeile_20_stock_gains:>12,.2f} EUR")
    print(f"ZEILE 22 (Verluste ohne Aktien):   {zeile_22_other_losses:>12,.2f} EUR")
    print(f"ZEILE 23 (Aktienverluste):         {zeile_23_stock_losses:>12,.2f} EUR")
    print(f"ZEILE 41 (ausländische Quellensteuer): {zeile_41_withholding_tax_eur:>12,.2f} EUR")

    if abs(fx_correction_total) > 0.01:
        corrected_z19 = zeile_19_netto + fx_correction_total
        print("-" * 60)
        print("TAGESKURS-VERGLEICH (Erlös/AK je zum eigenen Tageskurs)")
        print(f"    IBKR-Methode (Netto × Schlusskurs):  {zeile_19_netto:>12,.2f} EUR")
        print(f"    FX-Korrektur (CLOSED_LOT Analyse):   {fx_correction_total:>+12,.2f} EUR")
        print(f"    Tageskurs-Methode Zeile 19:          {corrected_z19:>12,.2f} EUR")
        print(f"    Differenz:                           {fx_correction_total:>+12,.2f} EUR ({fx_correction_total/max(abs(zeile_19_netto),1)*100:+.2f}%)")

    print("\n" + "="*60)
    print("PLAUSIBILITÄTSPRÜFUNG (AUDIT)")
    print("="*60)
    print(f"Verarbeitete Cash-Transaktionen:   {funds_processed}")
    print(f"Übersprungene Jahre (nicht {tax_year}):  {funds_skipped_year}")
    print(f"Instrumente aus PnL Summary:       {added_from_summary}")
    print(f"Gefundene Wechselkurse:            {len(usd_to_eur_rates)}")
    if ecb_rates_used:
        print(f"Kursquelle:                        IBKR + EZB-Referenzkurse")
    elif usd_to_eur_rates:
        print(f"Kursquelle:                        IBKR-Transaktionsdaten")

    # Check if exchange rates are in plausible range (roughly 0.9 - 1.0 for 2025)
    if usd_to_eur_rates:
        avg_rate = sum(usd_to_eur_rates.values()) / len(usd_to_eur_rates)
        print(f"Kursschnitt (USD/EUR):             {avg_rate:>12.4f}")
        if not (0.85 < avg_rate < 1.15):
            print("(!) WARNUNG: Wechselkurs-Schnitt ist ungewöhnlich.")

    # Recon check
    print(f"Roh-Summe Dividenden ({base_currency}):        {raw_div_base:>12.2f} {base_currency}")
    print(f"Roh-Summe Quellensteuer ({base_currency}):     {raw_tax_base:>12.2f} {base_currency}")
    
    print("="*60)
    
    return report_data

if __name__ == "__main__":
    if len(sys.argv) > 1:
        ib_tax_dir = sys.argv[1]
    else:
        ib_tax_dir = './'
        
    calculate_tax(ib_tax_dir)
