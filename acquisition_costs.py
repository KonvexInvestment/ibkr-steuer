"""Original acquisition lots for inbound securities transfers and incomplete sales."""

import csv
import hashlib
import io
from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from ibkr_dates import parse_ibkr_date

CSV_FIELDS = (
    'Data Discriminator', 'Entry ID', 'Symbol', 'Currency', 'Quantity',
    'Acquisition Date', 'TotalCost', 'Editable',
)


@dataclass(frozen=True)
class PurchaseLot:
    day: str
    quantity: Decimal
    total_cost: Decimal


@dataclass(frozen=True)
class PurchaseGroup:
    entry_id: str
    symbol: str
    currency: str
    quantity: Decimal
    lots: tuple[PurchaseLot, ...]


def number(value):
    """Keep a missing value distinct from an explicitly reported zero."""
    try:
        parsed = Decimal(str(value).strip().replace(',', '.'))
    except InvalidOperation:
        return None
    if not parsed.is_finite() or not -1e20 < parsed < 1e20:
        return None
    return parsed


def day(value):
    parsed = parse_ibkr_date(value)
    return parsed.isoformat() if parsed else ''


def purchase_lot(date_value, quantity_value, cost_value):
    acquired = day(date_value)
    quantity = number(quantity_value)
    cost = number(cost_value)
    if not acquired or quantity is None or quantity <= 0 or cost is None or cost < 0:
        raise ValueError('Jede Kauftranche benötigt ein Datum, eine positive Stückzahl und gültige Gesamtkosten.')
    return PurchaseLot(acquired, quantity, cost)


def read_csv(data):
    """Read IBKR Position Transfer Basis files, including several Summary groups."""
    text = data.decode('utf-8-sig')
    reader = csv.DictReader(io.StringIO(text))
    if not set(CSV_FIELDS).issubset(reader.fieldnames or ()):
        raise ValueError('Erwartet wird eine IBKR-Anschaffungsdaten-CSV mit Summary- und Lot-Zeilen.')
    groups = []
    summary = None
    lots = []

    def finish():
        entry, symbol, currency, quantity = summary
        if not lots or sum(lot.quantity for lot in lots) != quantity:
            raise ValueError('Die Stückzahlen der Kauftranchen müssen zusammen der Summary-Stückzahl entsprechen.')
        groups.append(PurchaseGroup(entry, symbol, currency, quantity, tuple(lots)))

    for row in reader:
        if not any(row.values()):
            continue
        try:
            kind = (row['Data Discriminator'] or '').strip().lower()
            row_symbol = (row['Symbol'] or '').strip().upper()
            row_currency = (row['Currency'] or '').strip().upper()
            entry_id = (row['Entry ID'] or '').strip()
            if kind == 'summary':
                if summary is not None:
                    finish()
                quantity = number(row['Quantity'])
                if (not entry_id or not row_symbol or len(row_currency) != 3
                        or not row_currency.isalpha() or quantity is None or quantity <= 0):
                    raise ValueError('Summary benötigt Entry ID, Symbol, Währung und eine positive Stückzahl.')
                summary = (entry_id, row_symbol, row_currency, quantity)
                lots = []
            elif kind == 'lot' and summary is not None:
                if ((row_symbol and row_symbol != summary[1])
                        or (row_currency and row_currency != summary[2])):
                    raise ValueError('Symbol und Währung der Kauftranche weichen von der Summary ab.')
                lots.append(purchase_lot(row['Acquisition Date'], row['Quantity'], row['TotalCost']))
            else:
                raise ValueError('Erwartet wird eine Summary, gefolgt von ihren Lot-Zeilen.')
        except ValueError as exc:
            raise ValueError(f'Zeile {reader.line_num}: {exc}') from exc
    if summary is None:
        raise ValueError('Die CSV enthält keine Anschaffungsdaten.')
    finish()
    return groups


def write_csv(groups):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(CSV_FIELDS)
    for group in groups:
        writer.writerow(('Summary', group.entry_id, group.symbol, group.currency,
                         format(group.quantity, 'f'), '', '', 'N'))
        for lot in group.lots:
            writer.writerow(('Lot', '', group.symbol, group.currency,
                             format(lot.quantity, 'f'), lot.day,
                             format(lot.total_cost, 'f'), 'Y'))
    return output.getvalue()


def _position_key(row):
    return (row.get('conid'), row.get('currency'), row.get('direction'),
            day(row.get('date') or row.get('dateTime')))


def _quantity_by_day(lots):
    quantities = defaultdict(Decimal)
    for lot in lots:
        quantities[lot.day] += lot.quantity
    return dict(quantities)


def _broker_lots(rows, transfer_day, expected_quantity):
    result = []
    for row in rows:
        acquired = day(row.get('openDateTime'))
        cost = number(row.get('cost'))
        quantity = number(row.get('quantity'))
        if not (acquired and acquired <= transfer_day and cost and quantity):
            return ()
        result.append(PurchaseLot(acquired, abs(quantity), abs(cost)))
    return tuple(result) if sum(lot.quantity for lot in result) == expected_quantity else ()


def _conversion_key(row):
    isin = row.get('isin')
    timestamp = row.get('dateTime') or day(row.get('date'))
    quantity = number(row.get('quantity'))
    if row.get('type') == 'INTERDEPOT' and isin and timestamp and quantity:
        return isin, timestamp, abs(quantity)
    return None


def _internal_transfers(transfers, lots):
    """Find zero-cost reversals and evidenced changes of listing within one account."""
    offsets = defaultdict(list)
    for row in transfers:
        position = _position_key(row)
        if row.get('type') == 'INTERDEPOT' and number(row.get('cost')) == 0 and not lots[position]:
            offsets[position, row.get('dateTime')].append(row)
    reversed_ids = set()
    for rows in offsets.values():
        if len(rows) == 2:
            first, second = (number(row.get('quantity')) for row in rows)
            if first and second and first == -second:
                reversed_ids.update(map(id, rows))

    by_conversion = defaultdict(list)
    for row in transfers:
        key = _conversion_key(row)
        if key and id(row) not in reversed_ids:
            by_conversion[key].append(row)
    sources = {}
    for rows in by_conversion.values():
        if len(rows) != 2:
            continue
        outgoing, incoming = sorted(rows, key=lambda row: number(row['quantity']))
        source, target = map(_position_key, (outgoing, incoming))
        quantity = number(incoming['quantity'])
        if (quantity <= 0 or number(outgoing['quantity']) != -quantity
                or not source[0] or not target[0] or source[0] == target[0]):
            continue
        before = _broker_lots(lots[source], source[-1], quantity)
        after = _broker_lots(lots[target], target[-1], quantity)
        if before and after and _quantity_by_day(before) == _quantity_by_day(after):
            sources[id(incoming)] = {
                'symbol': outgoing.get('symbol', ''), 'currency': outgoing.get('currency', ''),
            }, source[0], before
    return reversed_ids, sources


def _case_id(kind, account_id, *values):
    key = repr((kind, account_id, *values)).encode('utf-8')
    return 'ibkr-steuer-' + hashlib.sha256(key).hexdigest()[:32]


def _case(kind, key, account_id, row, quantity, on_day, broker_lots=()):
    return {
        'id': key, 'kind': kind, 'account_id': account_id,
        'symbol': (row.get('symbol') or '').strip().upper(),
        'conid': row.get('conid') or '', 'currency': row.get('currency') or '',
        'quantity': quantity, 'date': on_day, 'broker_lots': broker_lots,
    }


def _transfer_cases(rows, account_id, year):
    incoming = [r for r in rows if r.get('direction') == 'IN'
                and r.get('assetCategory') == 'STK'
                and _position_key(r)[-1][:4] <= str(year)]
    lots = defaultdict(list)
    transfers = []
    for row in incoming:
        if row.get('levelOfDetail') == 'LOT':
            lots[_position_key(row)].append(row)
        elif row.get('levelOfDetail') == 'TRANSFER':
            transfers.append(row)
    owners = Counter(_position_key(r) for r in transfers)
    reversed_ids, conversion_sources = _internal_transfers(transfers, lots)
    keys = Counter()
    cases = []
    for row in transfers:
        position = _position_key(row)
        quantity = number(row.get('quantity'))
        if (id(row) in reversed_ids or not quantity or quantity <= 0
                or not position[0] or not position[-1]):
            continue
        # TransferLot and Transfer carry different transaction IDs in IBKR.
        # A same-day group is usable only with one transfer and full lot coverage.
        source = lots[position] if owners[position] == 1 else []
        broker_lots = _broker_lots(source, position[-1], quantity)
        identity = (position, row.get('transactionID'), row.get('dateTime'), quantity)
        keys[identity] += 1
        key = _case_id('transfer', account_id, identity, keys[identity])
        case = _case('transfer', key, account_id, row, quantity, position[-1], broker_lots)
        if broker_lots and id(row) in conversion_sources:
            (case['converted_from'], case['source_conid'],
             case['source_lots']) = conversion_sources[id(row)]
        case['opening_ids'] = tuple({v for r in [row, *source]
                                     if (v := r.get('transactionID')) and v != '0'})
        case['opening_days'] = tuple({d for r in source if (d := day(r.get('openDateTime')))})
        cases.append(case)
    return cases


def matching_case(group, cases):
    """Return a single case ID only on a stable exported binding or unique transfer."""
    eligible = [case for case in cases if case['currency'] == group.currency
                and case['quantity'] == group.quantity
                and all(lot.day <= case['date'] for lot in group.lots)]
    exact_symbol = [case for case in eligible if case['symbol'] == group.symbol]
    if group.entry_id.startswith('ibkr-steuer-'):
        exact = [case for case in exact_symbol if case['id'] == group.entry_id]
        return exact[0]['id'] if len(exact) == 1 else None
    possible = [case for case in exact_symbol if case['kind'] == 'transfer']
    if possible:
        return possible[0]['id'] if len(possible) == 1 else None
    # A CSV can carry a listing suffix absent from the Flex Query symbol.
    # Use this fallback only when the original dates and quantities also agree.
    if group.symbol.endswith('.F'):
        quantities = _quantity_by_day(group.lots)
        aliases = [case for case in eligible if case['kind'] == 'transfer'
                   and case['symbol'] == group.symbol.removesuffix('.F')
                   and _quantity_by_day(case['broker_lots']) == quantities]
        if len(aliases) == 1:
            return aliases[0]['id']
    return None


def _linked_transfer(lot, cases, account_openings):
    opener = lot.get('transactionID')
    opened = day(lot.get('openDateTime'))
    conid = lot.get('conid')
    if not conid or not opened or (conid, opened) in account_openings:
        return None
    candidates = [case for case in cases if case['conid'] == conid
                  and case['currency'] == lot.get('currency')
                  and case['date'] <= day(lot.get('reportDate') or lot.get('dateTime'))
                  and ((opener and opener in case['opening_ids'])
                       or opened == case['date'] or opened in case['opening_days'])]
    return candidates[0] if len(candidates) == 1 else None


def _use_entered_source_lots(cases, entries):
    """Let entered purchases of the original transfer replace IBKR's lots."""
    for case in cases:
        if not case.get('converted_from'):
            continue
        quantities = _quantity_by_day(case['source_lots'])
        entered = [entries[other['id']] for other in cases
                   if other['id'] in entries and other['conid'] == case['source_conid']
                   and other['currency'] == case['converted_from']['currency']
                   and other['date'] <= case['date']
                   and _quantity_by_day(entries[other['id']]) == quantities]
        if len(entered) == 1:
            case['source_lots'] = tuple(entered[0])


def _original_cost_rate(case, opened, rates):
    """EUR actually paid per unit of the converted cost for one purchase day.

    IBKR restates the cost in the new listing's currency at its own historical
    rate. The acquisition cost remains what was paid in the original currency,
    so converting the restated amount back at a daily rate would change it.
    """
    currency = case['converted_from']['currency']
    fx = 1.0 if currency == 'EUR' else rates.get((currency, opened), 0)
    paid = sum(lot.total_cost for lot in case['source_lots'] if lot.day == opened)
    restated = sum(lot.total_cost for lot in case['broker_lots'] if lot.day == opened)
    return float(paid / restated) * fx if fx and paid and restated else None


def _parts_for_close(purchases, quantity, opened):
    if sum(lot.quantity for lot in purchases) == quantity:
        return purchases
    same_day = [lot for lot in purchases if lot.day == opened]
    available = sum(lot.quantity for lot in same_day)
    if available == quantity:
        return same_day
    # A partial sale is unambiguous only if every candidate at the evidenced
    # opening date carries the same price and currency.
    prices = {lot.total_cost / lot.quantity for lot in same_day}
    if available >= quantity and len(prices) == 1:
        return [PurchaseLot(opened, quantity, quantity * prices.pop())]
    return []


def _rebuild_sale(trade, lots, plans, rates):
    """Rebuild only a fully closed, evidenced long stock execution."""
    quantity = number(trade.get('quantity'))
    net = number(trade.get('netCash'))
    if net is None:
        cash_parts = [number(trade.get(field)) for field in ('proceeds', 'ibCommission', 'taxes')]
        if all(part is not None for part in cash_parts):
            net = sum(cash_parts)
    currency = trade.get('currency')
    if (trade.get('assetCategory') != 'STK' or trade.get('buySell') != 'SELL'
            or trade.get('openCloseIndicator') != 'C' or trade.get('transactionType') != 'ExchTrade'
            or not quantity or quantity >= 0 or net is None or not currency
            or (number(trade.get('fxRateToBase')) or 0) <= 0):
        return None
    if (not all(lot.get('conid') == trade.get('conid') and lot.get('currency') == currency
                and lot.get('dateTime') == trade.get('dateTime')
                and lot.get('buySell') == 'SELL' and (number(lot.get('quantity')) or 0) > 0
                for lot in lots)
            or sum(number(lot['quantity']) for lot in lots) != -quantity):
        return None
    open_end = day(trade.get('tradeDate') or trade.get('dateTime'))
    result = []
    for lot in lots:
        parts = plans.get(id(lot))
        if not parts:
            if number(lot.get('cost')) is None or number(lot.get('fifoPnlRealized')) is None:
                return None
            result.append(lot)
            continue
        # All parts of one execution share one net sale price. Keep the
        # existing closing linkage and split only the supplied acquisition lots.
        for part in parts:
            fx = 1.0 if currency == 'EUR' else rates.get((currency, part.day), 0)
            if not fx or not open_end or part.day > open_end:
                return None
            result.append(dict(
                lot, cost=str(part.total_cost), quantity=str(part.quantity),
                openDateTime=part.day, transactionID='',
                fifoPnlRealized=str(net * part.quantity / abs(quantity) - part.total_cost),
                _acquisition_rate=fx,
            ))
    pnl = sum(number(lot['fifoPnlRealized']) for lot in result)
    basis = sum(number(lot['cost']) for lot in result)
    if abs(net - basis - pnl) > Decimal('0.02'):
        return None
    return result, pnl, basis


def apply_basis(trades, closed_lots, transfers, entries, account_id, year, rates):
    """Return lots and audit, applying only fully evidenced, balanced corrections."""
    transfers = _transfer_cases(transfers, account_id, year)
    _use_entered_source_lots(transfers, entries)
    purchase_cases = list(transfers)
    issues = []
    adjustments = []
    transfer_issues = [case for case in transfers
                       if not case['broker_lots'] and case['id'] not in entries]
    account_openings = {(t.get('conid'), day(t.get('tradeDate') or t.get('dateTime')))
                        for t in trades if t.get('buySell') == 'BUY'}
    by_close = defaultdict(list)
    pending = {}
    unknown_basis = set()
    plans = {}
    plan_transfers = {}
    counts = Counter()
    for lot in closed_lots:
        closed = day(lot.get('reportDate') or lot.get('dateTime'))
        if closed and closed[:4] != str(year):
            continue
        close_id = lot.get('closingTransactionID') or ''
        by_close[close_id].append(lot)
        stock_sale = lot.get('assetCategory') == 'STK' and lot.get('buySell') == 'SELL'
        linked = _linked_transfer(lot, transfers, account_openings) if stock_sale else None
        value = number(lot.get('cost'))
        qty = abs(number(lot.get('quantity')) or 0)
        identity = (close_id, lot.get('conid'), lot.get('dateTime'), lot.get('openDateTime'), qty)
        counts[identity] += 1
        key = _case_id('sale', account_id, identity, counts[identity])
        basis_missing = value is None or (value == 0 and linked is not None)
        override = key in entries or (linked and linked['id'] in entries)
        if not basis_missing and not override:
            if linked and linked.get('converted_from'):
                rate = _original_cost_rate(linked, day(lot.get('openDateTime')), rates)
                if rate:
                    lot['_acquisition_rate'] = rate
            continue
        if basis_missing:
            unknown_basis.add(id(lot))
        case = _case('sale', key, account_id, lot, qty, closed)
        case['linked_transfer'] = linked['id'] if linked else ''
        parts = entries.get(key, ())
        if not parts and linked:
            original = entries.get(linked['id'], linked['broker_lots'])
            parts = _parts_for_close(original, qty, day(lot.get('openDateTime')))
            if parts:
                plan_transfers[id(lot)] = linked['id']
        if close_id and qty and stock_sale and lot.get('_split_factor', 1.0) == 1.0:
            purchase_cases.append(case)
            if parts and sum(p.quantity for p in parts) == qty:
                plans[id(lot)] = parts
        pending[id(lot)] = case

    # Do not consume a transfer more than once across multiple selling fills.
    # Full/partial quantities are checked per acquisition date.
    by_transfer_day = defaultdict(Decimal)
    transfer_by_id = {case['id']: case for case in transfers}
    for oid, transfer_id in plan_transfers.items():
        for part in plans.get(oid, ()):
            by_transfer_day[transfer_id, part.day] += part.quantity
    for oid, transfer_id in plan_transfers.items():
        case = transfer_by_id[transfer_id]
        original = entries.get(transfer_id, case['broker_lots'])
        if any(by_transfer_day[transfer_id, part.day] > sum(
                p.quantity for p in original if p.day == part.day)
               for part in plans.get(oid, ())):
            plans.pop(oid, None)

    executions = defaultdict(list)
    for trade in trades:
        executions[trade.get('transactionID')].append(trade)
    replacements = {}
    for close_id, originals in by_close.items():
        targets = executions.get(close_id, ())
        if not close_id or len(targets) != 1 or not any(id(lot) in plans for lot in originals):
            continue
        if any(id(lot) in pending and id(lot) not in plans for lot in originals):
            continue
        trade = targets[0]
        rebuilt = _rebuild_sale(trade, originals, plans, rates)
        if rebuilt is None:
            continue
        rows, pnl, basis = rebuilt
        for original in originals:
            pending.pop(id(original), None)
        replacements[id(originals[0])] = rows
        for original in originals[1:]:
            replacements[id(original)] = []
        adjustments.append({
            'account_id': account_id, 'symbol': trade.get('symbol', ''),
            'date': day(trade.get('reportDate') or trade.get('dateTime')),
            'currency': trade.get('currency', ''), 'transaction_id': close_id,
            'original_pnl': trade.get('fifoPnlRealized'), 'adjusted_pnl': float(pnl),
            'original_cost': trade.get('cost'), 'adjusted_cost': float(basis),
        })
        trade['_acquisition_basis_adjusted'] = True
        trade['fifoPnlRealized'] = str(pnl)
        trade['cost'] = str(-basis)
    for oid, case in pending.items():
        issues.append(dict(case, entered=(oid in plans or case['id'] in entries
                                          or case['linked_transfer'] in entries)))
    corrected = []
    for lot in closed_lots:
        if id(lot) in pending and id(lot) in unknown_basis:
            corrected.append(dict(lot, cost='', _acquisition_basis_missing=True))
        else:
            corrected.extend(replacements.get(id(lot), [lot]))
    return corrected, {
        'cases': purchase_cases, 'missing': issues,
        'transfer_missing': transfer_issues, 'adjustments': adjustments,
    }
