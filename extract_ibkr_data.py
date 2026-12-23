import xml.etree.ElementTree as ET
import csv
import os
import sys
import hashlib
from collections import Counter

from ibkr_dates import (
    coverage_start,
    is_supported_ibkr_date,
    normalize_ibkr_date,
    normalize_ibkr_row,
    parse_ibkr_date,
)

FX_FIELDS = ['date', 'settleDate', 'currency', 'fxRateToBase', 'activityCode',
              'activityDescription', 'amount', 'debit', 'credit', 'balance',
              'transactionID', 'levelOfDetail', 'assetCategory', 'symbol',
              'buySell', 'tradeQuantity', 'tradePrice', 'tradeGross',
              'tradeCommission']

# trades.csv column: base currency of the prior-year export a merged row comes
# from, set only where it differs from the tax year's base. Read by
# calculate_tax_report._source_base_currency.
HISTORY_BASE_FIELD = '__base_currency__'

# Ledger aller Währungen außer EUR, unabhängig von der Kontobasis (Issue #123).
# fx_transactions.csv lässt die Basiswährung weg; bei USD-Basis fehlt dort
# gerade das USD-Guthaben.
FX_LEDGER_CSV = 'fx_ledger.csv'
FX_LEDGER_FIELDS = ['kind', 'periodFrom', 'periodTo', 'baseCurrency',
                    'currency', 'reportDate', 'date', 'activityCode', 'activityDescription', 'amount',
                    'eurRate', 'transactionID']


def get_statement_period(stmt):
    """Return a validated, ISO-normalized FlexStatement period."""
    if stmt is None:
        return '', ''
    raw_from = stmt.get('fromDate', '')
    raw_to = stmt.get('toDate', '')
    invalid = [
        field for field, value in (
            ('fromDate', raw_from), ('toDate', raw_to)
        )
        if value and not is_supported_ibkr_date(value)
    ]
    if invalid:
        raise ValueError(
            'Nicht unterstütztes IBKR-Datumsformat in '
            + ', '.join(invalid)
        )
    start, end = normalize_ibkr_date(raw_from), normalize_ibkr_date(raw_to)
    if start and end and start[:4] != end[:4]:
        # A FIFO performance summary has no booking dates to filter by year.
        # A period that only reaches back to opening balances is harmless.
        earlier = _first_booking_before(stmt, int(end[:4]))
        if earlier:
            raise FlexExportError(
                f"Der Bericht vom {start} bis {end} umfasst mehrere "
                f"Kalenderjahre und enthält Buchungen vor dem Jahr {end[:4]} "
                f"(erste am {earlier}). Bitte pro Kalenderjahr eine eigene XML "
                "exportieren und die Dateien gemeinsam hochladen. "
                "Jahressummen sind sonst nicht trennbar."
            )
    return start, end


# Elements that carry a booking, with the fields that date it. CLOSED_LOT
# rows are skipped: their tradeDate is the original purchase date.
# Booking day first: the engine assigns every row to the year of its
# reportDate. A trade of 29.12. booked on 02.01. belongs to the new year.
_BOOKING_DATE_FIELDS = {
    'Trade': ('reportDate', 'tradeDate', 'dateTime'),
    'StatementOfFundsLine': ('reportDate', 'date'),
    'CashTransaction': ('reportDate', 'dateTime'),
    'CorporateAction': ('reportDate', 'dateTime'),
    'OptionEAE': ('date',),
    'FxTransaction': ('reportDate', 'dateTime'),
    'TransactionTax': ('reportDate', 'date'),
}


def _first_booking_before(stmt, year):
    """Earliest booking dated before ``year`` as ISO string, else ``''``.

    Cash lines with amount 0 (opening and closing balances) are not
    bookings; an unparsable amount counts as one. Undated summary rows are
    ignored; the executions they summarize carry their own dates.
    """
    first = ''
    for row in stmt.iter():
        fields = _BOOKING_DATE_FIELDS.get(row.tag)
        if not fields or row.get('levelOfDetail') == 'CLOSED_LOT':
            continue
        if row.tag in ('StatementOfFundsLine', 'CashTransaction'):
            try:
                if not float(row.get('amount') or 0):
                    continue
            except ValueError:
                pass
        day = next((d for d in map(parse_ibkr_date, map(row.get, fields)) if d),
                   None)
        if day and day.year < year and (not first or day.isoformat() < first):
            first = day.isoformat()
    return first


class FlexExportError(ValueError):
    """The export lacks data the tax logic needs; the user must fix the
    Flex Query. Shown in the GUI as a plain message, not as a crash."""


def account_info_from_root(root, source_name=''):
    """AccountInformation of the first FlexStatement, never a silent default.

    Tax year and base currency used to exist only via AccountInformation;
    exports without that section made the core fall back to tax year 2025
    in EUR without any warning. Two real exports lack the section. The base
    currency then comes from the StmtFunds rows at levelOfDetail
    "BaseCurrency" (present in every real export), else from the currency of
    trades with fxRateToBase 1. If neither is unique, raise instead of
    guessing. Derived records carry account_info_source="derived".
    """
    stmt = root.find('.//FlexStatement')
    scope = stmt if stmt is not None else root
    acct = scope.find('.//AccountInformation')
    data = acct.attrib.copy() if acct is not None else {}
    if data.get('currency'):
        return data
    currencies = set()
    funds = scope.find('.//StmtFunds')
    for row in (funds if funds is not None else []):
        if row.get('levelOfDetail') == 'BaseCurrency' and row.get('currency'):
            currencies.add(row.get('currency'))
    if not currencies:
        trades = scope.find('.//Trades')
        for row in (trades if trades is not None else []):
            try:
                is_base = float(row.get('fxRateToBase') or 0) == 1.0
            except ValueError:
                is_base = False
            if is_base and row.get('currency'):
                currencies.add(row.get('currency'))
    if len(currencies) != 1:
        name = f" ({source_name})" if source_name else ''
        raise FlexExportError(
            f"Basiswährung nicht bestimmbar{name}: Der Export enthält keine "
            "Sektion \"Account Information\" mit Währung, und aus den "
            "Buchungen lässt sich keine eindeutige Basiswährung ableiten. "
            "Bitte in der Flex Query die Sektion Account Information "
            "(mindestens Currency) aktivieren und neu exportieren."
        )
    data['currency'] = currencies.pop()
    if not data.get('accountId') and stmt is not None:
        data['accountId'] = stmt.get('accountId', '')
    data['account_info_source'] = 'derived'
    return data


def corporate_actions_section(root):
    """'present' oder 'missing': Ist die Sektion CorporateActions im Export?

    Ohne sie bleibt ein Aktiensplit zwischen Andienung und Verkauf
    unsichtbar (Issue #98). Eine ausgewählte, aber leere Sektion steht als
    leeres Element im XML und zählt als vorhanden.
    """
    stmt = root.find('.//FlexStatement')
    scope = stmt if stmt is not None else root
    return 'present' if scope.find('.//CorporateActions') is not None \
        else 'missing'


# Bookings that only StmtFunds itemizes, as totals of the CashReport
# (BASE_SUMMARY row, base currency). In the real exports that have both
# sections the totals equal the StmtFunds rows; transactionTax also contains
# the tax booked inside the trades (Trade.taxes).
CASH_REPORT_GROUPS = {
    'dividends': ('dividends', 'paymentInLieu'),
    'interest': ('brokerInterest', 'bondInterest', 'insuredDepositInterest'),
    'withholding_tax': ('withholdingTax', 'withholding871m'),
    'transaction_tax': ('transactionTax',),
    'cfd_charges': ('cfdCharges',),
}
FUNDS_GAPS_CSV = 'funds_gaps.csv'
FUNDS_GAP_FIELDS = ['accountId', 'fromDate', 'toDate', 'currency',
                    'cash_report', *CASH_REPORT_GROUPS]


def funds_gap(root, base_currency):
    """Row for funds_gaps.csv if the export lacks its cash bookings, else None.

    Without StmtFunds, dividends, interest and withholding tax are missing
    from the result. No gap: the section has rows, or the CashReport proves
    that nothing was booked, or the section was selected and is empty while
    no CashReport amount contradicts it. ``cash_report`` is 'complete',
    'partial' (fields not selected) or 'missing'.
    """
    stmt = root.find('.//FlexStatement')
    scope = stmt if stmt is not None else root
    funds = scope.find('.//StmtFunds')
    if funds is not None and len(funds):
        return None
    summary = next((row for row in scope.iter('CashReportCurrency')
                    if row.get('currency') == 'BASE_SUMMARY'), None)
    values = summary.attrib if summary is not None else {}
    fields = [f for group in CASH_REPORT_GROUPS.values() for f in group]
    if not any(values.get(f) for f in fields):
        state = 'missing'
    elif all(values.get(f) for f in fields):
        state = 'complete'
    else:
        state = 'partial'
    amounts = {f: float(values.get(f) or 0) for f in fields}
    if amounts['transactionTax']:
        # Tax inside a trade is part of its result and not missing.
        amounts['transactionTax'] -= sum(
            float(row.get('taxes') or 0) * float(row.get('fxRateToBase') or 1)
            for row in scope.iter('Trade')
            if row.get('levelOfDetail', '') in ('', 'EXECUTION'))
    totals = {key: sum(amounts[f] for f in group)
              for key, group in CASH_REPORT_GROUPS.items()}
    booked = any(abs(amount) >= 0.005 for amount in amounts.values())
    if not booked and (funds is not None or state == 'complete'):
        return None
    from_date, to_date = get_statement_period(stmt)
    return {
        'accountId': stmt.get('accountId', '') if stmt is not None else '',
        'fromDate': from_date, 'toDate': to_date, 'currency': base_currency,
        'cash_report': state, **{k: str(v) for k, v in totals.items()},
    }


def write_funds_gaps(output_dir, gaps):
    """Schreibt funds_gaps.csv immer, auch leer: kein Rest im Ordner."""
    path = os.path.join(output_dir, FUNDS_GAPS_CSV)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FUNDS_GAP_FIELDS)
        writer.writeheader()
        writer.writerows(gap for gap in gaps if gap)


def closing_transaction_id(lot, execution):
    """transactionID der Ausführung, die ein CLOSED_LOT schließt.

    IBKR liefert dafür kein Feld; die transactionID des Lots zeigt auf die
    Eröffnung. Die Lots stehen aber direkt hinter ihrer schließenden
    EXECUTION (in allen lokal geprüften echten Exporten ohne Ausnahme).
    Der Kern braucht die Zuordnung für die Tageskurs-Bruttozuordnung je
    Ausführung, weil mehrere Ausführungen derselben Sekunde häufig sind.
    Leer, wenn die vorangehende Ausführung nicht dasselbe Instrument zum
    selben Zeitpunkt ist.
    """
    if not execution:
        return ''
    if (execution.get('conid') != lot.get('conid')
            or execution.get('dateTime') != lot.get('dateTime')):
        return ''
    return execution.get('transactionID') or ''


# Trade fields without which option premiums cannot be computed or linked to
# the delivered stock: they would then be taxed twice (as Stillhalterprämie
# and inside the stock or fund result). Values are the field names in the Flex
# Query UI.
REQUIRED_TRADE_FIELDS = {'symbol': 'Symbol', 'conid': 'Conid',
                         'transactionID': 'Transaction ID',
                         'tradePrice': 'Trade Price'}
REQUIRED_OPTION_FIELDS = {'underlyingSymbol': 'Underlying Symbol',
                          'underlyingConid': 'Underlying Conid',
                          'openCloseIndicator': 'Open/Close Indicator'}


def validate_trade_fields(root, source_name=''):
    """Fail loudly when the Flex Query omits trade fields the tax logic needs.

    A field counts as missing only if no execution row carries it, i.e. it
    was not selected in the Flex Query at all. Real exports from a reduced
    query lacked symbol, underlyingSymbol and conid and were computed
    silently wrong (put premiums doubled in KAP-INV and Topf 1).
    """
    stmt = root.find('.//FlexStatement')
    scope = stmt if stmt is not None else root
    trades = scope.find('.//Trades')
    rows = [
        row for row in (trades if trades is not None else [])
        if row.tag == 'Trade'
        and row.get('levelOfDetail', '') in ('', 'EXECUTION')
    ]
    if not rows:
        return
    missing = [label for field, label in REQUIRED_TRADE_FIELDS.items()
               if not any(row.get(field) for row in rows)]
    options = [row for row in rows
               if row.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')]
    if options:
        missing += [label for field, label in REQUIRED_OPTION_FIELDS.items()
                    if not any(row.get(field) for row in options)]
    if missing:
        name = f" ({source_name})" if source_name else ''
        raise FlexExportError(
            f"Flex Query unvollständig{name}: In der Sektion Trades fehlen "
            f"die Felder {', '.join(missing)}. Ohne sie lassen sich "
            "Optionsprämien nicht berechnen und Andienungen nicht der "
            "gelieferten Aktie zuordnen; Prämien würden doppelt oder gar "
            "nicht versteuert. Bitte in der Flex Query unter Trades "
            "diese Felder aktivieren (am einfachsten alle Felder auswählen) "
            "und neu exportieren."
        )


def extract_open_options(stmt):
    """Keep the position snapshot separate from the additive trade history."""
    section = stmt.find('.//OpenPositions')
    if section is None:
        return None
    fields = (
        'assetCategory', 'conid', 'symbol', 'underlyingSymbol', 'underlyingConid',
        'expiry', 'putCall', 'strike', 'reportDate', 'position', 'positionValue',
        'side', 'currency', 'fxRateToBase', 'costBasisMoney', 'fifoPnlUnrealized',
        'levelOfDetail', 'multiplier', 'markPrice', 'openDateTime',
    )
    return [
        normalize_ibkr_row({field: row.get(field, '') for field in fields})
        for row in section.findall('OpenPosition')
        if row.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
        or (not row.get('assetCategory') and row.get('putCall') in ('P', 'C'))
    ]


def extract_option_short_sales(stmt):
    """Conids of options sold to open in this statement.

    A sale without ``openCloseIndicator`` may open a position and counts
    too. Without the prior-year XML, the FIFO can match a buyback of an
    older short with such a sale; the preview then must not take the
    remaining short for one opened before the tax year.
    """
    return sorted({
        row.get('conid') for row in stmt.iter('Trade')
        if row.get('levelOfDetail', 'EXECUTION') in ('EXECUTION', '')
        and row.get('assetCategory') in ('OPT', 'FOP', 'FSFOP')
        and (row.get('buySell') or '').startswith('SELL')
        and 'O' in (row.get('openCloseIndicator') or 'O')
        and row.get('conid')
    })


PUT_ASSIGNMENTS_CSV = 'other_account_put_assignments.csv'
PUT_ASSIGNMENT_FIELDS = ['accountId', 'symbol', 'currency', 'tradePrice',
                         'transactionID']


def extract_put_assignment_purchases(stmt):
    """Stock purchases that this statement booked through put assignments.

    IBKR books the delivered shares at the strike (``tradePrice``, code ``A``),
    while the later CLOSED_LOT carries the strike minus the option premium and
    the ``transactionID`` of this purchase. If the shares are moved to another
    account and sold there, that account has no trace of the assignment.
    """
    account = stmt.get('accountId', '')
    return [
        dict({f: row.get(f, '') for f in PUT_ASSIGNMENT_FIELDS},
             accountId=account or row.get('accountId', ''))
        for row in stmt.iter('Trade')
        if row.get('assetCategory') == 'STK'
        and row.get('levelOfDetail', 'EXECUTION') in ('EXECUTION', '')
        and row.get('transactionType') == 'BookTrade'
        and row.get('buySell') == 'BUY'
        and 'A' in [code.strip() for code in (row.get('notes') or '').split(';')]
        and row.get('transactionID')
    ]


def write_other_account_put_assignments(output_dir, rows):
    """Put assignments of the other uploaded accounts for calculate_tax."""
    if not rows:
        return
    path = os.path.join(output_dir, PUT_ASSIGNMENTS_CSV)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=PUT_ASSIGNMENT_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def extract_conversion_rates(root):
    """Extract ConversionRate elements (official IBKR daily rates) from XML."""
    rows = []
    for cr in root.findall('.//ConversionRate'):
        rows.append(normalize_ibkr_row({
            'reportDate': cr.get('reportDate', ''),
            'fromCurrency': cr.get('fromCurrency', ''),
            'toCurrency': cr.get('toCurrency', ''),
            'rate': cr.get('rate', ''),
        }))
    return rows


CONVERSION_RATE_FIELDS = ['reportDate', 'fromCurrency', 'toCurrency', 'rate']


def supplement_conversion_rates(output_dir, rows):
    """Add ConversionRates from other uploaded statements for missing days.

    IBKR's ConversionRates are the same official daily rates in every
    statement with the same base currency, so a day this account's exports
    lack (the purchase day of a position moved in from another account, which
    keeps its original opening date) can come from another upload. The
    account's own rows always win; only (reportDate, fromCurrency,
    toCurrency) keys missing from conversion_rates.csv are added. Returns the
    number of rows added.
    """
    path = os.path.join(output_dir, 'conversion_rates.csv')
    own = []
    if os.path.exists(path):
        with open(path, newline='', encoding='utf-8') as f:
            own = list(csv.DictReader(f))
    seen = {(r.get('reportDate'), r.get('fromCurrency'), r.get('toCurrency'))
            for r in own}
    added = []
    for row in rows:
        key = (row.get('reportDate'), row.get('fromCurrency'),
               row.get('toCurrency'))
        if not all(key) or key in seen:
            continue
        seen.add(key)
        added.append({f: row.get(f, '') for f in CONVERSION_RATE_FIELDS})
    if added:
        with open(path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=CONVERSION_RATE_FIELDS,
                                    extrasaction='ignore')
            writer.writeheader()
            writer.writerows(own + added)
    return len(added)


def extract_fx_from_root(root, base_curr, fx_fields=None):
    """Extract FX transactions from a parsed XML root element."""
    if fx_fields is None:
        fx_fields = FX_FIELDS
    stmtfunds_node = root.find('.//StmtFunds')
    if stmtfunds_node is None:
        return []
    fx_rows = []
    for row in stmtfunds_node:
        attrib = normalize_ibkr_row(row.attrib)
        if attrib.get('levelOfDetail') != 'Currency':
            continue
        if attrib.get('currency') == base_curr:
            continue
        record = {k: attrib.get(k, '') for k in fx_fields}
        fx_rows.append(record)
    return fx_rows


def extract_trades_from_root(root):
    """Extract EXECUTION-level trades from a parsed XML root element."""
    trades_node = root.find('.//Trades')
    if trades_node is None:
        return [], set()
    headers = set()
    rows = []
    for row in trades_node:
        if row.tag != 'Trade':
            continue
        attrib = normalize_ibkr_row(row.attrib)
        lod = attrib.get('levelOfDetail', '')
        if lod and lod != 'EXECUTION':
            continue
        headers.update(attrib.keys())
        rows.append(attrib.copy())
    return rows, headers


# Identität einer CorporateActions-Zeile für beide Merge-Pfade. Zeilen ohne
# transactionID (SUMMARY, ältere Exporte) und die alte/neue conid eines
# Splits teilen oft Zeitstempel und ID; erst Ebene, conid, Menge, actionID
# und Typ trennen sie (Issue #98: sonst geht ein Glied der Split-Kette
# verloren). Auf allen echten Exporten ohne Kollision innerhalb einer Datei.
CORPORATE_ACTION_KEY_FIELDS = ('transactionID', 'actionID', 'dateTime',
                               'levelOfDetail', 'conid', 'quantity', 'type')


def corporate_action_key(row):
    return tuple((row.get(field) or '').strip()
                 for field in CORPORATE_ACTION_KEY_FIELDS)


def extract_corporate_actions_from_root(root):
    """Extract CorporateActions rows (all levels) from a parsed XML root."""
    ca_node = root.find('.//CorporateActions')
    if ca_node is None:
        return [], set()
    headers = set()
    rows = []
    for row in ca_node:
        attrib = normalize_ibkr_row(row.attrib)
        headers.update(attrib.keys())
        rows.append(attrib.copy())
    return rows, headers


# Depotüberträge (Sektion Transfers) von Optionen. Das empfangende Konto
# braucht Eröffnungstag und Kostenbasis übertragener Shorts: ihre Prämie hat
# das abgebende Konto vereinnahmt, IBKRs Ergebnis im empfangenden Konto
# enthält sie beim Rückkauf trotzdem.
TRANSFER_CATEGORIES = ('OPT', 'FOP', 'FSFOP')
TRANSFERS_CSV = 'transfers.csv'


def extract_option_transfers_from_root(root):
    """Transfer- und TransferLot-Zeilen der Optionen aus dem ersten FlexStatement."""
    stmt = root.find('.//FlexStatement')
    node = (stmt if stmt is not None else root).find('.//Transfers')
    if node is None:
        return []
    rows = []
    for row in node:
        if row.tag not in ('Transfer', 'TransferLot'):
            continue
        attrib = normalize_ibkr_row(row.attrib)
        if attrib.get('assetCategory') in TRANSFER_CATEGORIES:
            # Ohne levelOfDetail im Export trägt nur der Tag die Zeilenart;
            # sonst zählte ein Eingang doppelt (Transfer und Lot).
            if not attrib.get('levelOfDetail'):
                attrib['levelOfDetail'] = (
                    'LOT' if row.tag == 'TransferLot' else 'TRANSFER')
            rows.append(attrib)
    return rows


def merge_option_transfers(row_groups):
    """Vereint die Übertragszeilen mehrerer Exporte, je Gruppe ein Export.

    TransferLot-Zeilen tragen keine transactionID. Zwei gleiche Zeilen eines
    Exports sind zwei Lots; dieselbe Zeile aus einem überlappenden Export ist
    ein Duplikat. Schlüssel: alle nichtleeren Felder plus Vorkommenszähler.
    """
    seen, merged = set(), []
    for rows in row_groups:
        occurrences = Counter()
        for row in rows:
            fingerprint = tuple(sorted(
                (field, value) for field, value in row.items()
                if value not in ('', None) and not field.startswith('__')))
            occurrences[fingerprint] += 1
            key = (fingerprint, occurrences[fingerprint])
            if key not in seen:
                seen.add(key)
                merged.append(row)
    return merged


def extract_fx_ledger(root):
    """Currency ledger of one statement in EUR terms, whatever the account base.

    One 'start' row per currency other than EUR, its bookings in the order of
    the export (IBKR's running balance follows it) and an 'end' row with the
    closing cash of the CashReport. ``eurRate`` is the executed rate of an
    exchange against EUR: both legs share the transactionID. A statement whose
    StmtFunds section or its level "Currency" is not in the export yields a
    single 'missing' row instead; an empty section means nothing was booked.
    """
    stmt = root.find('.//FlexStatement')
    scope = stmt if stmt is not None else root
    period_from, period_to = get_statement_period(stmt)
    # The base decides which rate series values this statement's bookings.
    period = {'periodFrom': period_from, 'periodTo': period_to,
              'baseCurrency': account_info_from_root(root)['currency']}
    funds = scope.find('.//StmtFunds')
    lines = [normalize_ibkr_row(row.attrib)
             for row in (funds if funds is not None else [])]
    currency_lines = [row for row in lines
                      if row.get('levelOfDetail') == 'Currency']
    if funds is None or (lines and not currency_lines):
        return [{'kind': 'missing', **period}]

    def number(value):
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    legs = {}
    for row in currency_lines:
        if (row.get('activityCode') == 'FOREX' and row.get('transactionID')
                and 'Leg' in row.get('activityDescription', '')):
            legs.setdefault(row['transactionID'], []).append(
                (row.get('currency'), number(row.get('amount')) or 0.0))

    def executed_rate(row):
        pair = legs.get(row.get('transactionID'), [])
        euro = [abs(amount) for curr, amount in pair if curr == 'EUR']
        other = [abs(amount) for curr, amount in pair if curr != 'EUR']
        if len(euro) != 1 or len(other) != 1 or not euro[0] or not other[0]:
            return ''
        return repr(euro[0] / other[0])

    starting, bookings = {}, {}
    for row in currency_lines:
        curr = row.get('currency')
        if not curr or curr == 'EUR':
            continue
        text = row.get('activityDescription', '')
        if text == 'Starting Balance':
            starting.setdefault(curr, number(row.get('balance')))
        elif text != 'Ending Balance' and number(row.get('amount')):
            bookings.setdefault(curr, []).append(row)
    cash = {row.get('currency'): row for row in scope.iter('CashReportCurrency')
            if row.get('levelOfDetail') == 'Currency'
            and row.get('currency') != 'EUR'}

    ledger = []
    for curr in sorted({*starting, *bookings, *cash}):
        rows = bookings.get(curr, [])
        # The balance before the first booking is the position the ledger
        # really starts from; the other sources only serve quiet currencies.
        first = number(rows[0].get('balance')) if rows else None
        report = cash.get(curr)
        opening = (first - number(rows[0].get('amount')) if first is not None
                   else starting.get(curr))
        if opening is None and report is not None:
            opening = number(report.get('startingCash'))
        closing = (number(report.get('endingCash'))
                   if report is not None else None)
        ledger.append({'kind': 'start', 'currency': curr, **period,
                       'amount': '' if opening is None else repr(opening)})
        ledger.extend({
            'kind': 'booking', **period,
            **{field: row.get(field, '') for field in (
                'currency', 'reportDate', 'date', 'activityCode',
                'activityDescription', 'amount', 'transactionID')},
            # The commission of an exchange shares its ID, not its rate.
            'eurRate': (executed_rate(row)
                        if row.get('activityCode') == 'FOREX'
                        and 'Leg' in row.get('activityDescription', '') else ''),
        } for row in rows)
        if closing is not None:
            ledger.append({'kind': 'end', 'currency': curr, **period,
                           'amount': repr(closing)})
    return ledger


def merge_fx_ledgers(ledgers):
    """Statement ledgers in time order without double-booked days.

    Exports of one account may overlap (CLI). A booking counts in the first
    statement that covers its day, so no key has to tell a repeated export
    from two equal bookings. Rows of a statement that adds no day are dropped.
    A statement without a ledger covers nothing and only stays if no other
    export contains its period.
    """
    merged, covered = [], ''
    ledgers = [rows for rows in ledgers if rows]
    complete = [(rows[0]['periodFrom'], rows[0]['periodTo'])
                for rows in ledgers if rows[0]['kind'] != 'missing']
    for rows in sorted(ledgers, key=lambda r: (r[0]['periodFrom'],
                                               r[0]['periodTo'])):
        start, end = rows[0]['periodFrom'], rows[0]['periodTo']
        if rows[0]['kind'] == 'missing':
            if not any(a <= start and end <= b for a, b in complete):
                merged.extend(rows)
            continue
        if covered and end <= covered:
            continue
        if covered and start <= covered:
            # The opening balance belongs to the already covered first day.
            rows = [row for row in rows
                    if row['kind'] == 'end'
                    or (row['kind'] == 'booking'
                        and row.get('reportDate', '') > covered)]
        merged.extend(rows)
        covered = end
    return merged


def write_fx_ledger(output_dir, ledgers):
    """Schreibt fx_ledger.csv immer, auch leer: kein Rest im Ordner."""
    rows = merge_fx_ledgers(ledgers)
    path = os.path.join(output_dir, FX_LEDGER_CSV)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=FX_LEDGER_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def write_option_transfers(output_dir, rows):
    """Schreibt transfers.csv immer, auch leer: kein veralteter Rest im Ordner."""
    headers = sorted({field for row in rows for field in row}) or ['assetCategory']
    path = os.path.join(output_dir, TRANSFERS_CSV)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)
    if rows:
        print(f"  Saved {len(rows)} Options-Übertragszeilen to {TRANSFERS_CSV}")


def extract_fx_multi_xml(xml_files, output_dir):
    """Extract and merge FX transactions and trades from multiple XML files (multi-year).

    Single tax-year XML: the latest XML is used for standard sections.
    Split tax-year XMLs: all XMLs touching the latest year are fully merged.
    Prior-year XMLs only contribute trades, FX transactions, ConversionRates,
    CorporateActions and option transfers for FIFO lot history and Stillhalter
    matching across years.
    """
    if not xml_files:
        return

    # Detect tax year from XML content (FlexStatement toDate) to find the main XML.
    def get_xml_period(path):
        try:
            t = ET.parse(path)
            stmt = t.getroot().find('.//FlexStatement')
            if stmt is not None:
                from_date, to_date = get_statement_period(stmt)
                return {
                    'path': path,
                    'from_date': from_date,
                    'to_date': to_date,
                }
        except ValueError:
            raise
        except (OSError, ET.ParseError):
            pass
        return {'path': path, 'from_date': '', 'to_date': ''}

    xml_periods = sorted(
        (get_xml_period(p) for p in xml_files),
        key=lambda x: (x['to_date'], x['from_date'], x['path'])
    )
    xml_files = [x['path'] for x in xml_periods]
    latest = xml_periods[-1]
    tax_year = latest['to_date'][:4] if latest['to_date'] else ''
    main_xml = latest['path']  # Latest end date = tax year

    if tax_year:
        tax_year_xmls = [
            x['path'] for x in xml_periods
            if x['from_date'][:4] == tax_year or x['to_date'][:4] == tax_year
        ]
    else:
        tax_year_xmls = [main_xml]
    tax_year_paths = set(tax_year_xmls)
    history_xmls = [x['path'] for x in xml_periods if x['path'] not in tax_year_paths]

    print(f"Multi-XML: {len(xml_files)} Dateien, Haupt-XML: {os.path.basename(main_xml)}")

    # 1. Parse the tax-year XMLs. If the tax year is split across several
    # exports, merge all normal sections from those files. Prior years remain
    # history-only and are merged below for Stillhalter/FX context.
    if len(tax_year_xmls) > 1:
        print(f"  Steuerjahr {tax_year}: {len(tax_year_xmls)} XMLs werden voll gemergt")
        extract_quarterly_xmls(tax_year_xmls, output_dir)
    else:
        parse_ibkr_xml(main_xml, output_dir)

    # 2. Detect base currency from main XML
    tree = ET.parse(main_xml)
    root = tree.getroot()
    base_curr = account_info_from_root(
        root, os.path.basename(main_xml))['currency']

    # 2b. Base currency of every prior-year XML. An account can switch its
    # base between EUR and USD; fxRateToBase of a prior-year row then converts
    # into that year's base, not into the tax year's. Its trade rows carry
    # the source base (HISTORY_BASE_FIELD) so the core converts them with
    # their own rate, and its FX rows describe balances in another base and
    # stay out of the FX history.
    history_bases = {}
    for xml_path in history_xmls:
        history_root = ET.parse(xml_path).getroot()
        name = os.path.basename(xml_path)
        # Validate here: the merge loop below only logs its errors.
        validate_trade_fields(history_root, name)
        history_base = account_info_from_root(history_root, name)['currency']
        if history_base != base_curr and history_base not in ('EUR', 'USD'):
            raise FlexExportError(
                f"Basiswährung {history_base} im Vorjahresexport ({name}) "
                "wird nicht unterstützt. Bitte das Vorjahr mit Basiswährung "
                "EUR oder USD exportieren."
            )
        history_bases[xml_path] = history_base
        if history_base != base_curr:
            print(f"  {name}: Basiswährung {history_base} (Steuerjahr "
                  f"{base_curr}); Vorjahreszeilen werden mit ihrem eigenen "
                  "Kurs umgerechnet.")

    # 3. Merge trades from history XMLs into trades.csv (for Stillhalter matching)
    if history_xmls:
        # Load existing trades from main XML
        trades_path = os.path.join(output_dir, 'trades.csv')
        existing_trades = []
        existing_headers = set()
        if os.path.exists(trades_path):
            with open(trades_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                existing_headers = set(reader.fieldnames or [])
                existing_trades = list(reader)

        def trade_occurrence_keys(rows):
            # F3b: identische Fills innerhalb einer Datei sind keine Duplikate.
            # Bei wiederholten Exporten die hoechste Vorkommenszahl behalten.
            occurrences = Counter()
            for row in rows:
                trade_id = (row.get('tradeID') or '').strip()
                if trade_id:
                    key = ('tradeID', trade_id)
                else:
                    # CSV-Hilfsfeld und durch Header-Union entstandene Leerwerte
                    # gehoeren nicht zur Identitaet der XML-Trade-Zeile.
                    fingerprint = tuple(sorted(
                        (field, value) for field, value in row.items()
                        if field not in ('__source_section__', 'tradeID',
                                         HISTORY_BASE_FIELD)
                        and value not in ('', None)
                    ))
                    occurrences[fingerprint] += 1
                    key = ('row', fingerprint, occurrences[fingerprint])
                yield row, key

        existing_keys = {key for _, key in trade_occurrence_keys(existing_trades)}
        added_history_trades = 0

        for xml_path in history_xmls:
            history_base = history_bases[xml_path]
            try:
                t = ET.parse(xml_path)
                r = t.getroot()
                rows, hdrs = extract_trades_from_root(r)
                existing_headers.update(hdrs)
                for row, key in trade_occurrence_keys(rows):
                    if key not in existing_keys:
                        existing_keys.add(key)
                        row['__source_section__'] = 'Trades'
                        if history_base != base_curr:
                            row[HISTORY_BASE_FIELD] = history_base
                        existing_trades.append(row)
                        added_history_trades += 1
            except Exception as e:
                print(f"  FEHLER bei Trades aus {xml_path}: {e}")

        if added_history_trades > 0:
            existing_headers.add('__source_section__')
            if any(base != base_curr for base in history_bases.values()):
                existing_headers.add(HISTORY_BASE_FIELD)
            sorted_h = sorted(existing_headers)
            with open(trades_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=sorted_h)
                writer.writeheader()
                writer.writerows(existing_trades)
            print(f"  Trades: {added_history_trades} historische Trades aus Vorjahren hinzugefügt (für Stillhalter-Matching)")

    # 3b. Merge CorporateActions from history XMLs. Ein Split nach einer
    # Vorjahres-Andienung steht nur im Vorjahres-Export; ohne ihn passen die
    # Lot-Stückzahlen des Steuerjahres nicht zur Andienung (Issue #98).
    # Duplikate bei überlappenden Exporten über corporate_action_key.
    if history_xmls:
        ca_path = os.path.join(output_dir, 'corporate_actions.csv')
        ca_rows = []
        ca_headers = set()
        if os.path.exists(ca_path):
            with open(ca_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                ca_headers = set(reader.fieldnames or [])
                ca_rows = list(reader)
        ca_seen = {corporate_action_key(row) for row in ca_rows}
        added_history_ca = 0
        history_ca_missing = False
        for xml_path in history_xmls:
            try:
                history_root = ET.parse(xml_path).getroot()
                rows, hdrs = extract_corporate_actions_from_root(history_root)
            except (OSError, ET.ParseError) as e:
                print(f"  FEHLER bei CorporateActions aus {xml_path}: {e}")
                history_ca_missing = True
                continue
            if corporate_actions_section(history_root) == 'missing':
                history_ca_missing = True
            for row in rows:
                key = corporate_action_key(row)
                if key in ca_seen:
                    continue
                ca_seen.add(key)
                row['__source_section__'] = 'CorporateActions'
                ca_rows.append(row)
                ca_headers.update(hdrs)
                added_history_ca += 1
        if added_history_ca:
            ca_headers.add('__source_section__')
            with open(ca_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=sorted(ca_headers))
                writer.writeheader()
                writer.writerows(ca_rows)
            print(f"  CorporateActions: {added_history_ca} Zeilen aus Vorjahren "
                  f"hinzugefügt (Splits zwischen Andienung und Verkauf)")
        # Ein Vorjahres-Export ohne die Sektion kann einen Split nach einer
        # Vorjahres-Andienung verbergen: Hinweis wie beim Steuerjahr.
        acct_path = os.path.join(output_dir, 'account_info.csv')
        if history_ca_missing and os.path.exists(acct_path):
            with open(acct_path, 'r', encoding='utf-8') as f:
                acct_rows = list(csv.DictReader(f))
            if acct_rows:
                acct_rows[0]['corporate_actions_section'] = 'missing'
                with open(acct_path, 'w', newline='', encoding='utf-8') as f:
                    writer = csv.DictWriter(
                        f, fieldnames=sorted(acct_rows[0].keys()))
                    writer.writeheader()
                    writer.writerow(acct_rows[0])

    # 3c. Options-Überträge aus Vorjahren: ein im Vorjahr übertragener Short,
    # der im Steuerjahr geschlossen wird, braucht seinen Übertrag als Beleg.
    if history_xmls:
        transfers_path = os.path.join(output_dir, TRANSFERS_CSV)
        groups = []
        if os.path.exists(transfers_path):
            with open(transfers_path, 'r', encoding='utf-8') as f:
                groups.append(list(csv.DictReader(f)))
        for xml_path in history_xmls:
            try:
                rows = extract_option_transfers_from_root(
                    ET.parse(xml_path).getroot())
                # Kurs der Zeile gilt für die Basis ihres eigenen Exports.
                history_base = history_bases.get(xml_path, base_curr)
                if history_base != base_curr:
                    for row in rows:
                        row[HISTORY_BASE_FIELD] = history_base
                groups.append(rows)
            except (OSError, ET.ParseError) as e:
                print(f"  FEHLER bei Transfers aus {xml_path}: {e}")
        write_option_transfers(output_dir, merge_option_transfers(groups))

    # 4. Merge FX transactions from ALL XMLs
    # Balances of another base are no FX lots of this one. The FX history
    # starts after the last prior year with another base (older years of the
    # same base do not connect); without it, from the tax year's opening
    # balance, as without any prior-year export.
    last_switch = max((i for i, path in enumerate(xml_files)
                       if history_bases.get(path, base_curr) != base_curr),
                      default=-1)
    all_fx = []
    for index, xml_path in enumerate(xml_files):
        if index <= last_switch:
            history_base = history_bases.get(xml_path, base_curr)
            print(f"  {os.path.basename(xml_path)}: FX-Einträge übersprungen "
                  f"(Basiswährung {history_base} statt {base_curr} "
                  "oder vor einem Basiswechsel)")
            continue
        try:
            t = ET.parse(xml_path)
            r = t.getroot()
            rows = extract_fx_from_root(r, base_curr)
            # Tag the source file for debugging
            from_date = ''
            stmt = r.find('.//FlexStatement')
            if stmt is not None:
                from_date, _ = get_statement_period(stmt)
            print(f"  {os.path.basename(xml_path)}: {len(rows)} FX-Einträge (ab {from_date})")
            all_fx.extend(rows)
        except Exception as e:
            print(f"  FEHLER bei {xml_path}: {e}")

    # Sort chronologically and deduplicate.
    #
    # WICHTIG: NICHT ueber transactionID allein deduplizieren. IBKR vergibt dieselbe
    # transactionID fuer jede Folgebuchung derselben Position — alle taeglichen
    # MTM-Abrechnungen eines Futures teilen sich eine ID (in echten Exporten
    # 40+ Zeilen "... Position MTM" an verschiedenen Tagen mit verschiedenen
    # Betraegen). Auch am selben Tag kollidieren fachlich verschiedene
    # Buchungen (z.B. "USD Borrow Fees" und "SYEP Interest" unter einer ID).
    # Ein ID-Key loeschte diese Zeilen als vermeintliche Duplikate, in echten
    # Exporten mit Netto-Betraegen im vier- bis fuenfstelligen USD-Bereich;
    # der kumulierte Saldo und damit die FIFO-Naeherung (Option C) wurden
    # dadurch verfaelscht.
    #
    # Beim Merge mehrerer XMLs sind Wiederholungen aus ueberlappenden
    # Exportzeiträumen nur dann Duplikate, wenn alle sechs fachlichen
    # Schluesselfelder uebereinstimmen: Waehrung, Datum, transactionID,
    # Buchungstext, Betrag und Saldo.
    all_fx.sort(key=lambda x: x.get('date', ''))
    seen_ids = set()
    deduped = []
    for row in all_fx:
        desc = row.get('activityDescription', '')
        if desc == 'Starting Balance':
            # Only keep the earliest Starting Balance per currency
            key = ('SB', row.get('currency', ''), row.get('date', ''))
        else:
            # accountId steht nicht in FX_FIELDS und waere hier redundant: Die
            # Extraktion laeuft je Konto (classify_xmls gruppiert vorher per accountId).
            key = (
                row.get('currency', ''),
                row.get('date', ''),
                row.get('transactionID', ''),
                desc,
                row.get('amount', ''),
                row.get('balance', ''),
            )
        if key in seen_ids:
            continue
        seen_ids.add(key)
        deduped.append(row)

    # Only keep the EARLIEST Starting Balance per currency (from earliest XML)
    sb_seen = set()
    final_rows = []
    for row in deduped:
        if row.get('activityDescription') == 'Starting Balance':
            curr = row.get('currency', '')
            if curr in sb_seen:
                continue
            sb_seen.add(curr)
        final_rows.append(row)

    # Write merged FX transactions
    fx_path = os.path.join(output_dir, 'fx_transactions.csv')
    sorted_h = sorted(FX_FIELDS)
    with open(fx_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=sorted_h)
        writer.writeheader()
        writer.writerows(final_rows)
    print(f"Saved {len(final_rows)} merged FX transactions to {fx_path} (aus {len(xml_files)} XMLs)")

    # 5. Merge ConversionRates from ALL XMLs (for Tageskurs-Korrektur across years)
    all_conv = []
    for xml_path in xml_files:
        try:
            t = ET.parse(xml_path)
            r = t.getroot()
            rows = extract_conversion_rates(r)
            all_conv.extend(rows)
        except Exception:
            pass
    # Deduplicate: keep first occurrence per (reportDate, fromCurrency, toCurrency)
    seen_conv = set()
    deduped_conv = []
    for row in all_conv:
        key = (row['reportDate'], row['fromCurrency'], row['toCurrency'])
        if key not in seen_conv:
            seen_conv.add(key)
            deduped_conv.append(row)
    if deduped_conv:
        cr_path = os.path.join(output_dir, 'conversion_rates.csv')
        with open(cr_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['reportDate', 'fromCurrency', 'toCurrency', 'rate'])
            writer.writeheader()
            writer.writerows(deduped_conv)
        print(f"Saved {len(deduped_conv)} merged ConversionRates to {cr_path} (aus {len(xml_files)} XMLs)")

    # 6. Currency ledger of ALL XMLs. It is measured in EUR, so a prior year
    # with another account base connects like any other.
    write_fx_ledger(output_dir, [
        extract_fx_ledger(ET.parse(path).getroot()) for path in xml_files])


def extract_quarterly_xmls(xml_files, output_dir):
    """Merge multiple quarterly XMLs (same account, same year) into combined CSVs.

    Unlike extract_fx_multi_xml (which takes only selected sections from history),
    this merges ALL sections from all XMLs for same-year quarterly exports.
    """
    if not xml_files:
        return

    # Sort by fromDate (Q1 first)
    def get_from_date(path):
        try:
            stmt = ET.parse(path).getroot().find('.//FlexStatement')
            from_date, _ = get_statement_period(stmt)
            return from_date
        except ValueError:
            raise
        except (OSError, ET.ParseError):
            return ''

    xml_files = sorted(xml_files, key=get_from_date)
    print(f"Quartals-Merge: {len(xml_files)} XMLs")

    # Collectors
    trades_seen, trades_rows, trades_headers = set(), [], set()
    lots_seen, lots_rows, lots_headers = set(), [], set()
    funds_seen, funds_rows, funds_headers = set(), [], set()
    instruments_seen, instruments_rows, instruments_headers = set(), [], set()
    cash_seen, cash_rows, cash_headers = set(), [], set()
    corp_seen, corp_rows, corp_headers = set(), [], set()
    pnl_agg, pnl_headers = {}, set()
    fx_pnl_seen, fx_pnl_rows = set(), []
    all_fx_currency = []
    all_conv_rates = []
    earliest_sb_date = None
    base_curr = 'EUR'
    tax_year = None
    acct_data = None
    ca_section_missing = False
    funds_gaps = []
    fx_ledgers = []
    fx_trans_count = 0
    statement_periods = []
    documents_seen = set()
    transfer_groups = []

    def occurrence_key(attrib, occurrences, period):
        # Ohne eindeutige ID sind auch zwei vollstaendig identische Zeilen
        # innerhalb eines Exports zwei Fills. Nur wiederholte Vorkommen aus
        # derselben Exportperiode deduplizieren, nicht echte Mehrfachausfuehrungen.
        fingerprint = tuple(sorted(attrib.items()))
        occurrences[fingerprint] += 1
        return period, fingerprint, occurrences[fingerprint]

    for xml_path in xml_files:
        try:
            root = ET.parse(xml_path).getroot()
        except Exception as e:
            print(f"  FEHLER beim Parsen von {xml_path}: {e}")
            continue

        stmt = root.find('.//FlexStatement')
        from_date, to_date = get_statement_period(stmt)
        document_key = hashlib.sha256(ET.tostring(root)).digest()
        if document_key in documents_seen:
            continue
        documents_seen.add(document_key)
        period = (from_date, to_date)
        statement_periods.append(period)
        trade_occurrences = Counter()
        lot_occurrences = Counter()
        fx_occurrences = Counter()
        print(f"  {os.path.basename(xml_path)}: {from_date} – {to_date}")

        # AccountInfo: first XML, a real section wins over a derived one.
        # All merged exports of one tax year must share the base currency,
        # otherwise their base-currency amounts cannot be summed.
        info = account_info_from_root(root, os.path.basename(xml_path))
        validate_trade_fields(root, os.path.basename(xml_path))
        if corporate_actions_section(root) == 'missing':
            ca_section_missing = True
        funds_gaps.append(funds_gap(root, info['currency']))
        fx_ledgers.append(extract_fx_ledger(root))
        if acct_data is not None and info['currency'] != base_curr:
            raise FlexExportError(
                "Unterschiedliche Basiswährungen im selben Steuerjahr: "
                f"{base_curr} und {info['currency']} "
                f"({os.path.basename(xml_path)}). Bitte alle Exporte eines "
                "Jahres mit derselben Basiswährung erzeugen."
            )
        if acct_data is None or (
                acct_data.get('account_info_source') == 'derived'
                and info.get('account_info_source') != 'derived'):
            acct_data = info
            base_curr = info['currency']
        if to_date and (tax_year is None or to_date > tax_year):
            tax_year = to_date[:4]

        # ── Trades (EXECUTION + Lot/CLOSED_LOT) ──
        trades_node = root.find('.//Trades')
        if trades_node is not None:
            last_execution = None
            for row in trades_node:
                attrib = normalize_ibkr_row(row.attrib)
                lod = attrib.get('levelOfDetail', '')

                # Lot / CLOSED_LOT
                if lod == 'CLOSED_LOT' or row.tag == 'Lot':
                    attrib['closingTransactionID'] = closing_transaction_id(
                        attrib, last_execution)
                    key = occurrence_key(attrib, lot_occurrences, period)
                    lots_headers.update(attrib.keys())
                    if key not in lots_seen:
                        lots_seen.add(key)
                        lots_rows.append(attrib.copy())
                    continue

                # Only Trade elements with EXECUTION
                if row.tag != 'Trade':
                    continue
                if lod and lod != 'EXECUTION':
                    continue
                last_execution = attrib

                tid = attrib.get('tradeID', '')
                key = ('tradeID', tid) if tid else occurrence_key(
                    attrib, trade_occurrences, period)
                if key not in trades_seen:
                    trades_seen.add(key)
                    trades_headers.update(attrib.keys())
                    rec = attrib.copy()
                    rec['__source_section__'] = 'Trades'
                    trades_rows.append(rec)

        # ── StmtFunds ──
        stmtfunds = root.find('.//StmtFunds')
        if stmtfunds is not None:
            for row in stmtfunds:
                attrib = normalize_ibkr_row(row.attrib)
                act = attrib.get('activityDescription', '')

                # Starting Balance: only keep from earliest XML (Q1)
                if act == 'Starting Balance':
                    date = attrib.get('date', '')
                    if earliest_sb_date is None:
                        earliest_sb_date = date
                    if date != earliest_sb_date:
                        continue

                tid = attrib.get('transactionID', '')
                if tid:
                    key = (tid, act)
                else:
                    key = (act, attrib.get('date', ''), attrib.get('currency', ''),
                           attrib.get('balance', ''), attrib.get('amount', ''))
                if key not in funds_seen:
                    funds_seen.add(key)
                    funds_headers.update(attrib.keys())
                    rec = attrib.copy()
                    rec['__source_section__'] = 'StmtFunds'
                    funds_rows.append(rec)

        # ── SecuritiesInfo ──
        secinfo = root.find('.//SecuritiesInfo')
        if secinfo is not None:
            for row in secinfo:
                attrib = normalize_ibkr_row(row.attrib)
                key = attrib.get('isin', '') or attrib.get('conid', '') or attrib.get('symbol', '')
                if key not in instruments_seen:
                    instruments_seen.add(key)
                    instruments_headers.update(attrib.keys())
                    rec = attrib.copy()
                    rec['__source_section__'] = 'SecuritiesInfo'
                    instruments_rows.append(rec)

        # ── CashTransactions ──
        ct_node = root.find('.//CashTransactions')
        if ct_node is not None:
            for row in ct_node:
                attrib = normalize_ibkr_row(row.attrib)
                key = (attrib.get('transactionID', ''), attrib.get('dateTime', ''),
                       attrib.get('type', ''))
                if key not in cash_seen:
                    cash_seen.add(key)
                    cash_headers.update(attrib.keys())
                    rec = attrib.copy()
                    rec['__source_section__'] = 'CashTransactions'
                    cash_rows.append(rec)

        # ── CorporateActions ──
        ca_node = root.find('.//CorporateActions')
        if ca_node is not None:
            for row in ca_node:
                attrib = normalize_ibkr_row(row.attrib)
                key = corporate_action_key(attrib)
                if key not in corp_seen:
                    corp_seen.add(key)
                    corp_headers.update(attrib.keys())
                    rec = attrib.copy()
                    rec['__source_section__'] = 'CorporateActions'
                    corp_rows.append(rec)

        # ── FIFOPerformanceSummaryInBase (aggregate per instrument) ──
        pnl_node = root.find('.//FIFOPerformanceSummaryInBase')
        if pnl_node is not None:
            for row in pnl_node:
                attrib = normalize_ibkr_row(row.attrib)
                pnl_headers.update(attrib.keys())
                # Ein Symbol kann nach Splits/Umstrukturierungen mehrere
                # Wertpapiere bezeichnen. Deren Ergebnisse nicht der ersten
                # ISIN zuschlagen (sonst erneute Buchung im Core-Fallback).
                key = tuple(attrib.get(field, '') for field in (
                    'accountId', 'assetCategory', 'conid', 'isin', 'symbol',
                    'currency', 'levelOfDetail',
                ))
                if key not in pnl_agg:
                    pnl_agg[key] = attrib.copy()
                else:
                    # Sum numeric PnL fields across quarters
                    # Both "total" prefixed (used by top_gains/top_losses) and
                    # unprefixed (used by BILL/BOND fallback in calculate_tax_report)
                    for field in ('totalRealizedPnl', 'totalRealizedSTPnl', 'totalRealizedLTPnl',
                                  'totalRealizedSTProfit', 'totalRealizedSTLoss',
                                  'totalRealizedLTProfit', 'totalRealizedLTLoss',
                                  'realizedSTProfit', 'realizedLTProfit',
                                  'realizedSTLoss', 'realizedLTLoss'):
                        if field in attrib or field in pnl_agg[key]:
                            old = float(pnl_agg[key].get(field, '0') or '0')
                            new = float(attrib.get(field, '0') or '0')
                            pnl_agg[key][field] = str(old + new)

        # ── FxTransactions (realized PnL) ──
        fxt = root.find('.//FxTransactions')
        if fxt is not None:
            fx_trans_count += len(list(fxt))
            for elem in fxt:
                if elem.get('levelOfDetail') == 'TRANSACTION' and elem.get('realizedPL'):
                    attrib = normalize_ibkr_row(elem.attrib)
                    key = occurrence_key(attrib, fx_occurrences, period)
                    if key not in fx_pnl_seen:
                        fx_pnl_seen.add(key)
                        fx_pnl_rows.append({f: attrib.get(f, '') for f in
                            ['reportDate', 'dateTime', 'functionalCurrency', 'fxCurrency',
                             'activityDescription', 'quantity', 'proceeds', 'cost',
                             'realizedPL', 'code', 'levelOfDetail']})

        # ── FX currency transactions + ConversionRates ──
        all_fx_currency.extend(extract_fx_from_root(root, base_curr))
        all_conv_rates.extend(extract_conversion_rates(root))
        transfer_groups.append(extract_option_transfers_from_root(root))

    # ═══════════════════════════════════════════════════════════════════════
    # Write all merged CSVs
    # ═══════════════════════════════════════════════════════════════════════

    def _write_csv(filename, rows, headers):
        if not rows:
            return
        h = set(headers)
        for r in rows:
            h.update(r.keys())
        path = os.path.join(output_dir, filename)
        with open(path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, sorted(h))
            writer.writeheader()
            writer.writerows(rows)
        print(f"  Saved {len(rows)} rows to {filename}")

    # Trades
    trades_headers.add('__source_section__')
    _write_csv('trades.csv', trades_rows, trades_headers)

    # CLOSED_LOT
    if lots_rows:
        _write_csv('closed_lots.csv', lots_rows, lots_headers)

    # StmtFunds
    funds_headers.add('__source_section__')
    _write_csv('statement_of_funds.csv', funds_rows, funds_headers)

    # SecuritiesInfo / financial_instruments
    instruments_headers.add('__source_section__')
    _write_csv('financial_instruments.csv', instruments_rows, instruments_headers)

    # CashTransactions
    cash_headers.add('__source_section__')
    _write_csv('cash_transactions.csv', cash_rows, cash_headers)

    # CorporateActions
    corp_headers.add('__source_section__')
    _write_csv('corporate_actions.csv', corp_rows, corp_headers)

    write_option_transfers(output_dir, merge_option_transfers(transfer_groups))

    # PnL Summary (aggregated)
    pnl_rows = list(pnl_agg.values())
    for r in pnl_rows:
        r['__source_section__'] = 'FIFOPerformanceSummaryInBase'
    pnl_headers.add('__source_section__')
    _write_csv('pnl_summary.csv', pnl_rows, pnl_headers)

    # FX realized PnL
    if fx_pnl_rows:
        fx_pnl_fields = ['reportDate', 'dateTime', 'functionalCurrency', 'fxCurrency',
                         'activityDescription', 'quantity', 'proceeds', 'cost',
                         'realizedPL', 'code', 'levelOfDetail']
        fx_pnl_path = os.path.join(output_dir, 'fx_realized_pnl.csv')
        with open(fx_pnl_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=fx_pnl_fields)
            writer.writeheader()
            writer.writerows(fx_pnl_rows)
        total_pnl = sum(float(r['realizedPL']) for r in fx_pnl_rows)
        print(f"  Saved {len(fx_pnl_rows)} FX realized PnL entries (Total: {total_pnl:,.2f})")

    # FX currency transactions (dedup, earliest Starting Balance only).
    # WICHTIG: NICHT ueber transactionID allein deduplizieren — IBKR vergibt
    # dieselbe ID fuer jede Folgebuchung derselben Position (siehe Kommentar in
    # extract_fx_multi_xml). Duplikat ist eine Zeile nur, wenn alle sechs
    # fachlichen Schluesselfelder uebereinstimmen: Waehrung, Datum,
    # transactionID, Buchungstext, Betrag und Saldo.
    all_fx_currency.sort(key=lambda x: x.get('date', ''))
    sb_seen_curr = set()
    seen_fx_keys = set()
    final_fx = []
    for row in all_fx_currency:
        desc = row.get('activityDescription', '')
        if desc == 'Starting Balance':
            curr = row.get('currency', '')
            if curr in sb_seen_curr:
                continue
            sb_seen_curr.add(curr)
            key = ('SB', curr)
        else:
            key = (
                row.get('currency', ''),
                row.get('date', ''),
                row.get('transactionID', ''),
                desc,
                row.get('amount', ''),
                row.get('balance', ''),
            )
        if key not in seen_fx_keys:
            seen_fx_keys.add(key)
            final_fx.append(row)

    if final_fx:
        fx_path = os.path.join(output_dir, 'fx_transactions.csv')
        sorted_h = sorted(FX_FIELDS)
        with open(fx_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=sorted_h)
            writer.writeheader()
            writer.writerows(final_fx)
        print(f"  Saved {len(final_fx)} merged FX transactions")

    # ConversionRates (dedup)
    seen_conv = set()
    deduped_conv = []
    for row in all_conv_rates:
        key = (row['reportDate'], row['fromCurrency'], row['toCurrency'])
        if key not in seen_conv:
            seen_conv.add(key)
            deduped_conv.append(row)
    if deduped_conv:
        cr_path = os.path.join(output_dir, 'conversion_rates.csv')
        with open(cr_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['reportDate', 'fromCurrency', 'toCurrency', 'rate'])
            writer.writeheader()
            writer.writerows(deduped_conv)
        print(f"  Saved {len(deduped_conv)} merged ConversionRates")

    write_funds_gaps(output_dir, funds_gaps)
    write_fx_ledger(output_dir, fx_ledgers)

    # AccountInfo
    if acct_data:
        acct_data['tax_year'] = tax_year or ''
        # Start of the gapless coverage: without it, a refund whose
        # distribution is missing from the export proves no year.
        acct_data['statement_coverage_from'] = coverage_start(
            statement_periods)
        acct_data['statement_coverage_to'] = max(end for _, end in statement_periods)
        acct_data['corporate_actions_section'] = (
            'missing' if ca_section_missing else 'present')
        acct_data['fx_transactions_count'] = str(fx_trans_count)
        acct_path = os.path.join(output_dir, 'account_info.csv')
        with open(acct_path, 'w', newline='', encoding='utf-8') as f:
            headers = sorted(acct_data.keys())
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()
            writer.writerow(acct_data)

    print(f"Quartals-Merge abgeschlossen: {len(trades_rows)} Trades, {len(funds_rows)} StmtFunds, "
          f"{len(fx_pnl_rows)} FX-PnL, {len(deduped_conv)} ConversionRates")


def parse_ibkr_xml(xml_file_path, output_dir):
    print(f"Parsing {xml_file_path}...")
    try:
        tree = ET.parse(xml_file_path)
        root = tree.getroot()
    except Exception as e:
        # NICHT schlucken: ein stiller return liesse calculate_tax auf leeren
        # CSVs laufen und produzierte einen Null-Report (0,00 EUR ueberall) —
        # in der GUI/stlite ohne sichtbare Fehlermeldung. Die Aufrufer
        # (app.py, CLI) behandeln die Exception sichtbar.
        raise ValueError(
            f"XML-Datei konnte nicht geparst werden "
            f"({os.path.basename(xml_file_path)}): {e}"
        ) from e

    # Multi-account check: the parser only reads the first FlexStatement
    # (root.find(...) returns the first match). Warn loudly if the export
    # bundles several accounts — otherwise the rest are silently dropped.
    flex_statements = root.findall('.//FlexStatement')
    if not flex_statements:
        raise ValueError(
            f"Kein FlexStatement in {os.path.basename(xml_file_path)} gefunden: "
            f"Ist das ein IBKR-Flex-Query-Export?"
        )
    if len(flex_statements) > 1:
        acct_ids = [s.get('accountId', '?') for s in flex_statements]
        print(f"WARNUNG: XML enthaelt {len(flex_statements)} Konten ({', '.join(acct_ids)}). "
              f"Es wird NUR das erste Konto ({acct_ids[0]}) verarbeitet. "
              f"Bitte pro Konto eine eigene Flex Query erstellen.")

    # Base currency before any CSV is written: a failure must not leave a
    # half-extracted directory behind.
    acct_data = account_info_from_root(root, os.path.basename(xml_file_path))
    validate_trade_fields(root, os.path.basename(xml_file_path))
    if acct_data.get('account_info_source') == 'derived':
        print(f"WARNUNG: Keine Account Information im Export; Basiswährung "
              f"{acct_data['currency']} aus den Buchungen abgeleitet.")

    # Define sections to extract
    # Mapping: XML Tag -> Output Filename
    sections = {
        'Trades': 'trades.csv',
        'CashTransactions': 'cash_transactions.csv',
        'CorporateActions': 'corporate_actions.csv',
        'SecuritiesInfo': 'financial_instruments.csv',
        'StmtFunds': 'statement_of_funds.csv',
        'FIFOPerformanceSummaryInBase': 'pnl_summary.csv'
    }
    
    closed_lot_rows = []  # CLOSED_LOT data for per-lot FX correction

    for section_tag, filename in sections.items():
        section_node = root.find(f'.//{section_tag}')
        
        if section_node is None:
            print(f"Section <{section_tag}> not found. Skipping.")
            continue
            
        print(f"Processing section: {section_tag}")
        
        # Get all children (rows)
        rows = list(section_node)
        if not rows:
            print(f"No rows found in {section_tag}")
            continue
            
        # Collect headers from all keys in all rows to handle optional attributes
        headers = set()
        data_rows = []
        skipped = 0

        last_execution = None
        for row in rows:
            attrib = normalize_ibkr_row(row.attrib)

            # For Trades: only keep EXECUTION-level rows (real trades).
            # CLOSED_LOT rows are saved separately for per-lot FX correction.
            if section_tag == 'Trades':
                lod = attrib.get('levelOfDetail', '')
                if lod == 'CLOSED_LOT':
                    lot = attrib.copy()
                    lot['closingTransactionID'] = closing_transaction_id(
                        lot, last_execution)
                    closed_lot_rows.append(lot)
                    skipped += 1
                    continue
                elif row.tag != 'Trade':
                    skipped += 1
                    continue
                elif lod and lod != 'EXECUTION':
                    skipped += 1
                    continue
                last_execution = attrib

            headers.update(attrib.keys())
            record = attrib.copy()
            record['__source_section__'] = section_tag

            data_rows.append(record)

        if skipped:
            print(f"  Filtered {skipped} non-EXECUTION rows from {section_tag}")


        # Write to CSV
        output_path = os.path.join(output_dir, filename)
        # Sort headers for consistency
        headers.add('__source_section__')
        sorted_headers = sorted(list(headers))
        
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=sorted_headers)
            writer.writeheader()
            writer.writerows(data_rows)
            
        print(f"Saved {len(data_rows)} rows to {output_path}")
    # Extract FX transactions from StmtFunds (levelOfDetail="Currency", non-base currency)
    # These are needed for FIFO-based foreign currency gain/loss calculation
    base_curr = acct_data['currency']

    fx_fields = ['date', 'settleDate', 'currency', 'fxRateToBase', 'activityCode',
                  'activityDescription', 'amount', 'debit', 'credit', 'balance',
                  'transactionID', 'levelOfDetail', 'assetCategory', 'symbol',
                  'buySell', 'tradeQuantity', 'tradePrice', 'tradeGross',
                  'tradeCommission']

    fx_rows = extract_fx_from_root(root, base_curr, fx_fields)

    if fx_rows:
        fx_path = os.path.join(output_dir, 'fx_transactions.csv')
        sorted_h = sorted(fx_fields)
        with open(fx_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=sorted_h)
            writer.writeheader()
            writer.writerows(fx_rows)
        print(f"Saved {len(fx_rows)} FX transactions to {fx_path}")

    # Save CLOSED_LOT data for per-lot FX correction
    if closed_lot_rows:
        cl_path = os.path.join(output_dir, 'closed_lots.csv')
        cl_fields = set()
        for r in closed_lot_rows:
            cl_fields.update(r.keys())
        sorted_cl = sorted(cl_fields)
        with open(cl_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=sorted_cl)
            writer.writeheader()
            writer.writerows(closed_lot_rows)
        print(f"Saved {len(closed_lot_rows)} CLOSED_LOT rows to {cl_path}")

    # Extract ConversionRates (official IBKR daily rates) — for accurate Tageskurs-Korrektur
    # ConversionRate is IBKR's official daily exchange rate, distinct from the BookTrade
    # settlement rate (16:20). BookTrade rates can differ by up to 1.7 cents.
    conv_rates_rows = extract_conversion_rates(root)
    if conv_rates_rows:
        cr_path = os.path.join(output_dir, 'conversion_rates.csv')
        with open(cr_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['reportDate', 'fromCurrency', 'toCurrency', 'rate'])
            writer.writeheader()
            writer.writerows(conv_rates_rows)
        print(f"Saved {len(conv_rates_rows)} ConversionRates to {cr_path}")

    # Extract MTM Performance Summary for CASH (FX positions) — plausibility reference
    mtm_section = root.find('.//MTMPerformanceSummaryInBase')
    if mtm_section is not None:
        mtm_rows = []
        mtm_headers = set()
        for row in mtm_section:
            attrib = normalize_ibkr_row(row.attrib)
            if attrib.get('assetCategory') != 'CASH':
                continue
            if attrib.get('symbol') == base_curr:
                continue
            record = attrib.copy()
            mtm_headers.update(record.keys())
            mtm_rows.append(record)

        if mtm_rows:
            mtm_path = os.path.join(output_dir, 'fx_mtm_summary.csv')
            sorted_h = sorted(mtm_headers)
            with open(mtm_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=sorted_h)
                writer.writeheader()
                writer.writerows(mtm_rows)
            print(f"Saved {len(mtm_rows)} FX MTM summary rows to {mtm_path}")

    # Extract fxTranslationGainLoss from CashReportCurrency (IBKR's own FX PnL calc)
    cash_report = root.find('.//CashReportCurrency[@levelOfDetail="BaseCurrency"][@currency="BASE_SUMMARY"]')
    if cash_report is None:
        # Try iterating
        for cr in root.iter('CashReportCurrency'):
            if cr.attrib.get('currency') == 'BASE_SUMMARY' and cr.attrib.get('levelOfDetail') == 'BaseCurrency':
                cash_report = cr
                break
    if cash_report is not None:
        fx_tgl = cash_report.attrib.get('fxTranslationGainLoss', '0')
        fx_tgl_path = os.path.join(output_dir, 'fx_translation.csv')
        with open(fx_tgl_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['fxTranslationGainLoss'])
            writer.writeheader()
            writer.writerow({'fxTranslationGainLoss': fx_tgl})
        print(f"Saved fxTranslationGainLoss: {fx_tgl} to {fx_tgl_path}")

    # Detect tax year from FlexStatement period
    flex_stmt = root.find('.//FlexStatement')
    tax_year_detected = None
    coverage_from = ''
    if flex_stmt is not None:
        from_date, to_date = get_statement_period(flex_stmt)
        coverage_from = coverage_start([(from_date, to_date)])
        if to_date and len(to_date) >= 4:
            tax_year_detected = to_date[:4]
            print(f"Steuerjahr erkannt: {tax_year_detected} "
                  f"(Zeitraum: {from_date or '?'} – {to_date})")

    # Detect and extract FxTransactions (IBKR's own FIFO PnL per FX event)
    fx_trans_node = root.find('.//FxTransactions')
    fx_trans_count = len(list(fx_trans_node)) if fx_trans_node is not None else -1
    if fx_trans_count > 0:
        print(f"FxTransactions: {fx_trans_count} Einträge gefunden (IBKR-internes FIFO)")
        fx_pnl_fields = ['reportDate', 'dateTime', 'functionalCurrency', 'fxCurrency',
                         'activityDescription', 'quantity', 'proceeds', 'cost', 'realizedPL',
                         'code', 'levelOfDetail']
        fx_pnl_rows = []
        for elem in fx_trans_node:
            row = normalize_ibkr_row({
                field: elem.get(field, '') for field in fx_pnl_fields
            })
            if row.get('levelOfDetail') == 'TRANSACTION' and row.get('realizedPL'):
                fx_pnl_rows.append(row)
        if fx_pnl_rows:
            fx_pnl_path = os.path.join(output_dir, 'fx_realized_pnl.csv')
            with open(fx_pnl_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=fx_pnl_fields)
                writer.writeheader()
                writer.writerows(fx_pnl_rows)
            total_pnl = sum(float(r['realizedPL']) for r in fx_pnl_rows)
            print(f"Saved {len(fx_pnl_rows)} FX realized PnL entries to {fx_pnl_path} (Total: {total_pnl:,.2f} EUR)")
    elif fx_trans_count == 0:
        print(f"FxTransactions: Sektion vorhanden aber leer (Flex Query Konfiguration prüfen)")
    else:
        print(f"FxTransactions: Sektion nicht vorhanden")

    # AccountInformation (or its derived minimum): always written, so the
    # core never falls back to a default tax year or base currency.
    acct_data['fx_transactions_count'] = str(fx_trans_count)
    if tax_year_detected:
        acct_data['tax_year'] = tax_year_detected
        acct_data['statement_coverage_to'] = to_date
    acct_data['statement_coverage_from'] = coverage_from
    acct_data['corporate_actions_section'] = corporate_actions_section(root)
    acct_path = os.path.join(output_dir, 'account_info.csv')
    with open(acct_path, 'w', newline='', encoding='utf-8') as f:
        headers = sorted(acct_data.keys())
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerow(acct_data)
    print(f"Saved account info (base currency: {acct_data.get('currency', '?')}) to {acct_path}")
    write_funds_gaps(output_dir, [funds_gap(root, base_curr)])
    write_fx_ledger(output_dir, [extract_fx_ledger(root)])
    write_option_transfers(
        output_dir, merge_option_transfers([extract_option_transfers_from_root(root)]))

if __name__ == "__main__":
    if len(sys.argv) > 2:
        xml_file = sys.argv[1]
        output_dir = sys.argv[2]
    else:
        xml_file = "input.xml"
        output_dir = "./"

    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    # Check for --history / --fx-history flag: additional XMLs for FX lots + Stillhalter matching
    history_files = []
    remaining_args = sys.argv[3:]
    for flag in ('--history', '--fx-history'):
        if flag in remaining_args:
            idx = remaining_args.index(flag)
            history_files = remaining_args[idx + 1:]
            break

    if history_files:
        # Multi-XML mode: main XML + history files
        all_xmls = history_files + [xml_file]
        extract_fx_multi_xml(all_xmls, output_dir)
    else:
        parse_ibkr_xml(xml_file, output_dir)
