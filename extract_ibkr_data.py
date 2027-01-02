import xml.etree.ElementTree as ET
import csv
import os
import sys

from ibkr_dates import (
    coverage_start,
    normalize_ibkr_date,
    normalize_ibkr_row,
    parse_ibkr_date,
)

# trades.csv column: base currency of the prior-year export a merged row comes
# from, set only where it differs from the tax year's base. Read by
# calculate_tax_report._source_base_currency.
HISTORY_BASE_FIELD = '__base_currency__'

# Ledger aller Währungen außer EUR, unabhängig von der Kontobasis (Issue #123).
# fx_transactions.csv lässt die Basiswährung weg; bei USD-Basis fehlt dort
# gerade das USD-Guthaben.
FX_LEDGER_CSV = 'fx_ledger.csv'


def rows_of(stmt, section):
    """Rows of a section as in the export, empty if it is missing."""
    node = stmt.find(section)
    return node if node is not None else ()


def executions(stmt):
    return (row for row in rows_of(stmt, 'Trades') if row.tag == 'Trade'
            and row.get('levelOfDetail', '') in ('', 'EXECUTION'))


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
    'Transfer': ('reportDate', 'date', 'dateTime'),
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


def account_info(stmt, source_name=''):
    """AccountInformation of the statement, never a silent default.

    Two real exports lack the section. The base currency then comes from the
    StmtFunds rows at levelOfDetail "BaseCurrency" (present in every real
    export), else from the currency of trades with fxRateToBase 1. If neither
    is unique, raise instead of guessing.
    """
    acct = stmt.find('AccountInformation')
    data = dict(acct.attrib) if acct is not None else {}
    if data.get('currency'):
        return data
    currencies = {row.get('currency') for row in rows_of(stmt, 'StmtFunds')
                  if row.get('levelOfDetail') == 'BaseCurrency'}
    currencies = currencies or {
        row.get('currency') for row in executions(stmt)
        if float(row.get('fxRateToBase') or 0) == 1}
    currencies -= {None, ''}
    if len(currencies) != 1:
        raise FlexExportError(
            f"Basiswährung nicht bestimmbar ({source_name}): Der Export "
            "enthält keine Sektion \"Account Information\" mit Währung, und aus "
            "den Buchungen lässt sich keine eindeutige Basiswährung ableiten. "
            "Bitte in der Flex Query die Sektion Account Information "
            "(mindestens Currency) aktivieren und neu exportieren."
        )
    data['currency'] = currencies.pop()
    return data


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
TRADES_GAPS_CSV = 'trades_gaps.csv'
PRIOR_TRANSACTION_TAXES_CSV = 'prior_transaction_taxes.csv'
PRIOR_CLOSED_LOTS_CSV = 'prior_closed_lots.csv'


def funds_gap(stmt, base_currency):
    """Row for funds_gaps.csv if the export lacks its cash bookings, else None.

    Without StmtFunds, dividends, interest and withholding tax are missing
    from the result. No gap: the section has rows, or the CashReport proves
    that nothing was booked, or the section was selected and is empty while
    no CashReport amount contradicts it. ``cash_report`` is 'complete',
    'partial' (fields not selected) or 'missing'.
    """
    funds = stmt.find('StmtFunds')
    if funds is not None and len(funds):
        return None
    summary = next((row for row in stmt.iter('CashReportCurrency')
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
            for row in executions(stmt))
    totals = {key: sum(amounts[f] for f in group)
              for key, group in CASH_REPORT_GROUPS.items()}
    booked = any(abs(amount) >= 0.005 for amount in amounts.values())
    if not booked and (funds is not None or state == 'complete'):
        return None
    from_date, to_date = statement_period(stmt)
    return {
        'accountId': stmt.get('accountId', ''),
        'fromDate': from_date, 'toDate': to_date, 'currency': base_currency,
        'cash_report': state, **{k: str(v) for k, v in totals.items()},
    }


# activityCodes that book a trade, an assignment or an exercise. FOREX, CORP
# (maturities, mergers) and ADJ (daily result of open futures) are left out:
# they occur without any trading.
TRADE_ACTIVITY_CODES = ('BUY', 'SELL', 'ASSIGN', 'EXE')
# A sale of these always moves cash and so has a SELL row in StmtFunds. An
# option that expires worthless has none.
CASH_BOOKED_CATEGORIES = ('STK', 'FUND', 'BOND', 'BILL')
# Securities a maturity or merger can close; a warrant can also expire.
REDEEMABLE_CATEGORIES = (*CASH_BOOKED_CATEGORIES, 'WAR')
SPLIT_TYPES = ('FS', 'RS', 'FI')
REALIZED_FIELDS = ('realizedSTProfit', 'realizedLTProfit', 'realizedSTLoss',
                   'realizedLTLoss', 'totalRealizedPnl')


def _has_amount(value):
    """Whether a number field shows an amount; an unreadable one proves none."""
    try:
        return abs(float(value or 0)) >= 0.005
    except ValueError:
        return False


def trades_gap(stmt):
    """Row for trades_gaps.csv if the export lacks its trades, else None.

    Without Trades, option premiums and the results of derivatives can be
    missing. An account that did not trade has no trades either, so a gap needs
    proof: trade bookings in StmtFunds, or realized results in the performance
    summary. Currencies do not count there. Neither do maturities and mergers
    of securities, which never appear in Trades: StmtFunds shows no sale, or
    the corporate action itself carries the result (a split does not).
    """
    if next(executions(stmt), None) is not None:
        return None
    funds = rows_of(stmt, 'StmtFunds')
    bookings = [row for row in funds
                if row.get('activityCode') in TRADE_ACTIVITY_CODES]
    # Each booking is listed once per level.
    bookings = [row for row in bookings
                if row.get('levelOfDetail') == 'BaseCurrency'] or bookings
    # Without the field the rows do not prove that nothing was sold.
    no_sale = not bookings and any(
        row.get('activityCode') is not None for row in funds)
    closed_by_action = {
        row.get('conid') for row in rows_of(stmt, 'CorporateActions')
        if row.get('conid') and (
            _has_amount(row.get('fifoPnlRealized'))
            or row.get('fifoPnlRealized') is None
            and row.get('type') not in SPLIT_TYPES)}

    def proves_trading(row):
        category = row.get('assetCategory')
        if not category or category == 'CASH':
            return False
        if category in CASH_BOOKED_CATEGORIES and no_sale:
            return False
        if (category in REDEEMABLE_CATEGORIES
                and row.get('conid') in closed_by_action):
            return False
        return any(_has_amount(row.get(field)) for field in REALIZED_FIELDS)

    instruments = {
        row.get('conid') or row.get('symbol')
        for row in rows_of(stmt, 'FIFOPerformanceSummaryInBase')
        if proves_trading(row)}
    if not bookings and not instruments:
        return None
    from_date, to_date = statement_period(stmt)
    return {
        'accountId': stmt.get('accountId', ''),
        'fromDate': from_date, 'toDate': to_date,
        'bookings': str(len(bookings)), 'instruments': str(len(instruments)),
    }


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
                          'openCloseIndicator': 'Open/Close Indicator',
                          'cost': 'Cost Basis'}


def validate_trade_fields(stmt, source_name=''):
    """Fail loudly when the Flex Query omits trade fields the tax logic needs.

    A field counts as missing only if no execution row carries it, i.e. it
    was not selected in the Flex Query at all. Real exports from a reduced
    query lacked symbol, underlyingSymbol and conid and were computed
    silently wrong (put premiums doubled in KAP-INV and Topf 1). Price and
    open/close indicator of an option decide on their own row whether its
    premium counts, so there a single empty value stops too.
    """
    rows = list(executions(stmt))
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
        raise FlexExportError(
            f"Flex Query unvollständig ({source_name}): In der Sektion Trades fehlen "
            f"die Felder {', '.join(missing)}. "
            + ("Ohne sie lassen sich Optionsprämien nicht berechnen und "
               "Andienungen nicht der gelieferten Aktie zuordnen; Prämien "
               "würden doppelt oder gar nicht versteuert. " if options else
               "Ohne sie lassen sich Verkäufe nicht sicher ihren Käufen und "
               "Kapitalmaßnahmen zuordnen. ")
            + "Bitte in der Flex Query unter Trades diese Felder aktivieren "
            "(am einfachsten alle Felder auswählen) und neu exportieren."
        )
    empty = [row for row in options
             if not (row.get('tradePrice') and row.get('openCloseIndicator'))]
    if empty:
        raise FlexExportError(
            f"{source_name}: In der Sektion Trades fehlt bei {len(empty)} von "
            f"{len(options)} Optionszeilen Trade Price oder Open/Close "
            f"Indicator, zum Beispiel {empty[0].get('symbol') or '?'}. Die "
            "Prämie wäre falsch. Bitte die Flex Query neu ausführen und die "
            "XML-Datei unverändert hochladen. Bleibt die Meldung, bitte den "
            "Fall auf GitHub melden, ohne Kontodaten."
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


def extract_conversion_rates(stmt):
    """ConversionRate elements (official IBKR daily rates)."""
    return [normalize_ibkr_row({f: cr.get(f, '') for f in (
        'reportDate', 'fromCurrency', 'toCurrency', 'rate')})
        for cr in stmt.iter('ConversionRate')]


def extract_fx_ledger(stmt, base_currency):
    """Currency ledger of one statement in EUR terms, whatever the account base.

    One 'start' row per currency other than EUR, its bookings in the order of
    the export (IBKR's running balance follows it) and an 'end' row with the
    closing cash of the CashReport. ``eurRate`` is the executed rate of an
    exchange against EUR: both legs share the transactionID. A statement whose
    StmtFunds section or its level "Currency" is not in the export yields a
    single 'missing' row instead; an empty section means nothing was booked.
    """
    period_from, period_to = statement_period(stmt)
    # The base decides which rate series values this statement's bookings.
    period = {'periodFrom': period_from, 'periodTo': period_to,
              'baseCurrency': base_currency}
    funds = stmt.find('StmtFunds')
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
    cash = {row.get('currency'): row for row in stmt.iter('CashReportCurrency')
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


def statement_period(stmt):
    return (normalize_ibkr_date(stmt.get('fromDate', '')),
            normalize_ibkr_date(stmt.get('toDate', '')))


def read_export(source, name=''):
    """The single FlexStatement of one XML file (path or file object).

    Errors name the file and what to do: one unusable file must not leave a
    plausible-looking partial report.
    """
    name = name or os.path.basename(source)
    try:
        root = ET.parse(source).getroot()
    except (ET.ParseError, ValueError) as exc:
        raise FlexExportError(
            f"{name} ist keine lesbare XML-Datei ({exc}). Bitte die Flex "
            "Query neu ausführen und die XML-Datei unverändert hochladen."
        ) from exc
    stmts = root.findall('.//FlexStatement')
    if not stmts:
        raise FlexExportError(
            f"{name} ist kein Flex-Query-Export von IBKR (kein FlexStatement "
            "enthalten). Bitte in IBKR eine Activity Flex Query im Format XML "
            "ausführen und diese Datei hochladen.")
    if len(stmts) > 1:
        raise FlexExportError(
            f"{name} enthält mehrere Konten "
            f"({', '.join(s.get('accountId', '?') for s in stmts)}). Bitte pro "
            "Konto eine eigene Flex Query exportieren und alle Dateien "
            "gemeinsam hochladen.")
    stmt, = stmts
    start, end = statement_period(stmt)
    if not (parse_ibkr_date(start) and parse_ibkr_date(end) and start <= end):
        raise FlexExportError(
            f"{name} hat keinen gültigen Berichtszeitraum "
            f"({start or '?'} bis {end or '?'}). Bitte in der Flex Query einen "
            "festen Zeitraum und das Datumsformat yyyy-MM-dd oder yyyyMMdd "
            "einstellen und neu exportieren.")
    info = account_info(stmt, name)
    return {'name': name, 'stmt': stmt, 'info': info,
            'account_id': stmt.get('accountId', ''),
            'currency': info['currency'], 'from_date': start, 'to_date': end}


def _check_export(export):
    """Reject an export whose rows cannot be assigned to one tax year or
    whose assignments cannot be linked to the delivered stock."""
    start, end = export['from_date'], export['to_date']
    earlier = (start[:4] != end[:4]
               and _first_booking_before(export['stmt'], int(end[:4])))
    if earlier:
        # A FIFO performance summary has no booking dates to filter by year.
        # A period that only reaches back to opening balances is harmless.
        raise FlexExportError(
            f"Der Bericht {export['name']} vom {start} bis {end} umfasst "
            f"mehrere Kalenderjahre und enthält Buchungen vor dem Jahr "
            f"{end[:4]} (erste am {earlier}). Bitte pro Kalenderjahr eine "
            "eigene XML exportieren und die Dateien gemeinsam hochladen. "
            "Jahressummen sind sonst nicht trennbar.")
    validate_trade_fields(export['stmt'], export['name'])


def _trades_and_lots(export, base):
    """EXECUTION rows and their CLOSED_LOTs in the order of the export."""
    trades, lots, last = [], [], None
    for row in rows_of(export['stmt'], 'Trades'):
        attrib = normalize_ibkr_row(row.attrib)
        # Without levelOfDetail only the tag tells a lot from its execution.
        if (attrib.get('levelOfDetail') == 'CLOSED_LOT'
                or row.tag == 'Lot' and not attrib.get('levelOfDetail')):
            attrib['closingTransactionID'] = closing_transaction_id(attrib, last)
            lots.append(attrib)
        elif row.tag == 'Trade' and attrib.get(
                'levelOfDetail', '') in ('', 'EXECUTION'):
            last = attrib
            if export['currency'] != base:
                attrib[HISTORY_BASE_FIELD] = export['currency']
            trades.append(attrib)
    return trades, lots


def _transaction_taxes(export, base):
    """TTAX bookings of an earlier year: the tax counts when the shares are sold."""
    rows = [normalize_ibkr_row(row.attrib)
            for row in rows_of(export['stmt'], 'StmtFunds')
            if (row.get('activityCode') or '').strip().upper() == 'TTAX']
    # Each booking is listed once per level.
    in_base = [r for r in rows if r.get('levelOfDetail') == 'BaseCurrency']
    rows = in_base or rows
    if export['currency'] != base:
        for row in rows:
            row[HISTORY_BASE_FIELD] = export['currency']
    return rows


def _option_transfers(export, base):
    rows = []
    for row in rows_of(export['stmt'], 'Transfers'):
        attrib = normalize_ibkr_row(row.attrib)
        if attrib.get('assetCategory') in ('OPT', 'FOP', 'FSFOP'):
            # Without levelOfDetail only the tag tells a lot from its transfer.
            attrib['levelOfDetail'] = attrib.get('levelOfDetail') or (
                'LOT' if row.tag == 'TransferLot' else 'TRANSFER')
            if export['currency'] != base:
                attrib[HISTORY_BASE_FIELD] = export['currency']
            rows.append(attrib)
    return rows


def _pnl_summary(exports):
    """FIFO summary per instrument, summed over the exports of the year."""
    total = {}
    for export in exports:
        for row in rows_of(export['stmt'], 'FIFOPerformanceSummaryInBase'):
            row = normalize_ibkr_row(row.attrib)
            # A symbol can name several securities after a split.
            key = tuple(row.get(f, '') for f in (
                'assetCategory', 'conid', 'isin', 'symbol', 'levelOfDetail'))
            if key in total:
                for f in ('realizedSTProfit', 'realizedLTProfit',
                          'realizedSTLoss', 'realizedLTLoss',
                          'totalRealizedPnl'):
                    total[key][f] = str(float(total[key].get(f) or 0)
                                        + float(row.get(f) or 0))
            else:
                total[key] = row
    return list(total.values())


def _fx_transactions(exports, base):
    """Currency rows of the base in force since the last switch of the base.

    Balances of another base are no FX lots of this one; older years of the
    same base do not connect. Only the first starting balance per currency
    opens the FIFO.
    """
    since = max((i + 1 for i, e in enumerate(exports) if e['currency'] != base),
                default=0)
    rows, opened = [], set()
    for export in exports[since:]:
        for row in rows_of(export['stmt'], 'StmtFunds'):
            if (row.get('levelOfDetail') != 'Currency'
                    or row.get('currency') == base):
                continue
            row = normalize_ibkr_row(row.attrib)
            if row.get('activityDescription') == 'Starting Balance':
                if row.get('currency') in opened:
                    continue
                opened.add(row.get('currency'))
            rows.append(row)
    return rows


def write_csv(output_dir, name, rows):
    """No rows, no file: calculate_tax reads a missing file as empty."""
    path = os.path.join(output_dir, name)
    if not rows:
        if os.path.exists(path):
            os.remove(path)
        return
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, sorted({k for row in rows for k in row}))
        writer.writeheader()
        writer.writerows(rows)


def order_exports(exports):
    """The exports of one account (read_export) by period, the tax year last.

    Raises if they cannot be calculated together. The app calls this for all
    accounts before it calculates the first one.
    """
    def booked_from(export):
        # What a period reaching back into the previous year books counts from
        # 1 January of its end year (_check_export).
        return max(export['from_date'], export['to_date'][:4] + '-01-01')

    exports = sorted(exports, key=booked_from)
    for export in exports:
        _check_export(export)
    for prev, cur in zip(exports, exports[1:]):
        if booked_from(cur) <= prev['to_date']:
            raise FlexExportError(
                f"Überlappende Berichtszeiträume: {prev['name']} "
                f"({prev['from_date']} bis {prev['to_date']}) und "
                f"{cur['name']} ({cur['from_date']} bis {cur['to_date']}). "
                "Buchungen würden doppelt gezählt. Bitte je Konto Exporte "
                "ohne Überschneidung hochladen.")
    year, base = exports[-1]['to_date'][:4], exports[-1]['currency']
    for export in exports:
        allowed = {base} if export['to_date'][:4] == year else {
            base, 'EUR', 'USD'}
        if export['currency'] not in allowed:
            raise FlexExportError(
                f"{export['name']} hat die Basiswährung {export['currency']}, "
                f"{exports[-1]['name']} hat {base}. Alle Exporte eines Jahres "
                "brauchen dieselbe Basiswährung; Vorjahre dürfen EUR oder USD "
                "haben.")
    return exports


def extract(exports, output_dir, other_rates=(), other_put_assignments=()):
    """All exports of one account (read_export) -> CSV folder for calculate_tax.

    The latest end date is the tax year. Its exports (one or several without
    overlap) supply every section. Earlier years supply only what a closing in
    the tax year refers to: trades, corporate actions, option transfers,
    transaction taxes, closed lots (for that tax and as proof of which option
    sale a closing used up), exchange rates and the currency ledger.
    ``other_rates`` and ``other_put_assignments`` come from the other exports of
    the upload.
    """
    exports = order_exports(exports)
    year, base = exports[-1]['to_date'][:4], exports[-1]['currency']
    current = [e for e in exports if e['to_date'][:4] == year]
    history = exports[:-len(current)]

    def section(name, chosen=current):
        return [normalize_ibkr_row(row.attrib)
                for e in chosen for row in rows_of(e['stmt'], name)]

    # Tax year first: on equal keys the engine keeps the first row.
    ordered = current + history
    executed = [_trades_and_lots(e, base) for e in ordered]
    rates = {}
    for row in [r for e in ordered for r in extract_conversion_rates(e['stmt'])
                ] + list(other_rates):
        key = row['reportDate'], row['fromCurrency'], row['toCurrency']
        if all(key):
            rates.setdefault(key, row)
    fx_rows = section('FxTransactions')
    write = {
        'trades.csv': [r for trades, _ in executed for r in trades],
        'closed_lots.csv': [
            r for _, lots in executed[:len(current)] for r in lots],
        # Kept apart: read only for the transaction tax of an earlier year
        # and to prove which option sale a closing used up.
        PRIOR_CLOSED_LOTS_CSV: [
            r for _, lots in executed[len(current):] for r in lots],
        'statement_of_funds.csv': section('StmtFunds'),
        PRIOR_TRANSACTION_TAXES_CSV: [
            r for e in history for r in _transaction_taxes(e, base)],
        'financial_instruments.csv': section('SecuritiesInfo'),
        'corporate_actions.csv': section('CorporateActions', ordered),
        'transfers.csv': [r for e in ordered for r in _option_transfers(e, base)],
        'pnl_summary.csv': _pnl_summary(current),
        'fx_realized_pnl.csv': [
            r for r in fx_rows if r.get('levelOfDetail') == 'TRANSACTION'
            and r.get('realizedPL')],
        'fx_transactions.csv': _fx_transactions(exports, base),
        FX_LEDGER_CSV: [r for e in exports
                        for r in extract_fx_ledger(e['stmt'], e['currency'])],
        'conversion_rates.csv': list(rates.values()),
        FUNDS_GAPS_CSV: [gap for e in current
                         if (gap := funds_gap(e['stmt'], base))],
        TRADES_GAPS_CSV: [gap for e in current if (gap := trades_gap(e['stmt']))],
        PUT_ASSIGNMENTS_CSV: list(other_put_assignments),
        'account_info.csv': [{
            'accountId': exports[-1]['account_id'], 'currency': base,
            'tax_year': year, 'fx_transactions_count': str(len(fx_rows)),
            'statement_coverage_from': coverage_start(
                [(e['from_date'], e['to_date']) for e in current]),
            'statement_coverage_to': exports[-1]['to_date'],
            # Without the section in any export a split stays invisible.
            'corporate_actions_section': 'present' if all(
                e['stmt'].find('CorporateActions') is not None
                for e in exports) else 'missing',
            # A total of only some exports is not the total of the year.
            'statement_total': 'present' if all(
                any(not row.get('assetCategory') and row.get('totalRealizedPnl')
                    for row in rows_of(e['stmt'], 'FIFOPerformanceSummaryInBase'))
                for e in current) else 'missing'}],
        **_fx_references(current, base),
    }
    for name, rows in write.items():
        write_csv(output_dir, name, rows)


def _fx_references(current, base):
    """Nur Vergleichswerte der Anzeige; bisher nur bei einem Export."""
    if len(current) != 1:
        return {}
    stmt = current[0]['stmt']
    return {
        'fx_mtm_summary.csv': [
            normalize_ibkr_row(r.attrib)
            for r in rows_of(stmt, 'MTMPerformanceSummaryInBase')
            if r.get('assetCategory') == 'CASH' and r.get('symbol') != base],
        'fx_translation.csv': [
            {'fxTranslationGainLoss': r.get('fxTranslationGainLoss', '0')}
            for r in stmt.iter('CashReportCurrency')
            if r.get('currency') == 'BASE_SUMMARY'
            and r.get('levelOfDetail') == 'BaseCurrency'][:1],
    }


if __name__ == '__main__':
    # python extract_ibkr_data.py <export.xml> [<weiterer export>...] <ordner>
    *files, folder = sys.argv[1:]
    os.makedirs(folder, exist_ok=True)
    extract(map(read_export, files), folder)
