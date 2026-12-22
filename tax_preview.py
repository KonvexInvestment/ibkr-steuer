"""Indicative tax on booked capital income and hypothetical option closes.

An OpenPositions snapshot is a stock, never a stream of income. Only the
latest statement per account can supply it. Neither estimates nor simulated
closes are written back to the filing values.
"""

from collections import Counter, defaultdict
from datetime import date, timedelta
from math import floor, isclose, isfinite

import calculate_tax_report as core
from etf_classification import get_foreign_tax_treaty_rate
from ibkr_dates import covers_year_start, parse_ibkr_date, statement_gaps

_CASH_INDICES = {'SPX', 'DAX', 'ESTX50', 'SMI'}


def _date_label(day):
    return date.fromisoformat(day).strftime('%d.%m.%Y')


def _number(row, field):
    try:
        value = float(row[field])
    except (ValueError, KeyError, TypeError):
        return None
    return value if isfinite(value) else None


def _leg(row, end, base, usd_rates, sales, purchases, prior=frozenset()):
    """Signed EUR liquidation cash and incremental Topf 2, per entire leg.

    ``prior`` holds shorts opened before the tax year without a loaded
    opening. Their premium belongs to the opening year; closing them only
    costs the buyback price, so the leg is still comparable.
    """
    day = parse_ibkr_date(row.get('reportDate'))
    expiry = parse_ibkr_date(row.get('expiry'))
    # A Sunday statement can contain Friday's closing prices.
    last_weekday = end - timedelta(days=max(0, end.weekday() - 4))
    if not day or not last_weekday <= day <= end or not expiry or expiry < end:
        raise ValueError("Kursdatum unpassend oder Option abgelaufen")
    qty = _number(row, 'position')
    strike = _number(row, 'strike')
    pc = row.get('putCall')
    mult = _number(row, 'multiplier')
    if (not qty or not qty.is_integer() or strike is None or pc not in ('P', 'C')
            or not mult or mult <= 0 or not row.get('conid')):
        raise ValueError("Kontraktdaten fehlen")
    if row.get('side') and row['side'].lower() != ('short' if qty < 0 else 'long'):
        raise ValueError("Positionsrichtung widersprüchlich")

    currency = row.get('currency')
    fx = 1.0 if currency == base else _number(row, 'fxRateToBase')
    if currency == 'EUR':
        fx = 1.0
    elif base == 'USD' and fx:
        try:
            fx *= core.get_rate_for_date(day, usd_rates) if usd_rates else 0
        except core.FxCurrencyError:
            fx = 0
    if not currency or not fx or fx <= 0 or not isfinite(fx):
        raise ValueError("kein Kurs nach EUR")

    price = _number(row, 'markPrice')
    basis = _number(row, 'costBasisMoney')
    pnl = _number(row, 'fifoPnlUnrealized')
    if price is None or price < 0 or basis is None or pnl is None:
        raise ValueError("Marktpreis, Kostenbasis oder Ergebnis fehlt")
    value = qty * mult * price
    reported = _number(row, 'positionValue') if row.get('positionValue') else value
    if (reported is None or not isfinite(value * fx) or not isfinite(pnl * fx)
            or (qty > 0 and basis < 0)
            or not isclose(value, reported, abs_tol=0.02)
            or not isclose(value - basis, pnl, abs_tol=0.02)):
        raise ValueError("Marktwert, Kostenbasis und Ergebnis widersprechen sich")

    premium = 0.0
    purchase_rate = ''
    key = (row['assetCategory'], row['conid'], currency)
    delta = value * fx
    if qty < 0 and not sales[key] and key in prior:
        pass
    elif qty < 0:
        lots = sales[key]
        if not lots:
            raise ValueError("Eröffnungsverkauf nicht belegt, ggf. Vorjahres-XML ergänzen")
        if (not isclose(sum(lot['quantity'] for lot in lots), -qty)
                or any(not lot['date'] or lot['date'] > day.isoformat() for lot in lots)):
            raise ValueError("Menge weicht von den belegten Eröffnungen ab, "
                             "z. B. nach Split oder Übertrag")
        premium = sum(lot['premium_eur'] for lot in lots)
    elif currency == 'EUR':
        delta -= basis
    else:
        # §20 Abs. 4 EStG: proceeds at today's rate, cost at purchase.
        purchase = purchases.get(key)
        if (not purchase or not isclose(purchase['quantity'], qty)
                or not isclose(purchase['cost'], basis, abs_tol=0.02)
                or purchase['date'] > day.isoformat()):
            raise ValueError("Kaufkosten oder Kaufkurs nicht belegt, Eröffnungs-XML ergänzen")
        delta -= purchase['cost_eur']
        purchase_rate = purchase.get('rate', '')
    # The short premium was already taxed on receipt, possibly last year.
    return {
        'qty': qty, 'strike': strike, 'pc': pc, 'day': day.isoformat(),
        'symbol': row.get('symbol') or row['conid'], 'premium': premium,
        'cash': value * fx, 'pnl': pnl * fx, 'delta': delta,
        'fx': fx, 'multiplier': mult, 'purchase_rate': purchase_rate,
    }


def _purchase_from_lots(summary, rows, eur_rates):
    """Purchase cost of a long without a loaded purchase, from its LOT rows.

    Open Positions state the opening day and cost of every lot. Only the
    rate of that day can be missing from the export; ``rate`` names its
    source (core.opening_day_rate). None unless the lots cover the position.
    """
    lots = [row for row in rows if row.get('levelOfDetail') == 'LOT'
            and all(row.get(f) == summary.get(f)
                    for f in ('conid', 'currency', 'assetCategory'))]
    quantity = cost = cost_eur = 0.0
    days, sources = [], set()
    for lot in lots:
        day = parse_ibkr_date(lot.get('openDateTime'))
        size, basis = _number(lot, 'position'), _number(lot, 'costBasisMoney')
        if not day or not size or size < 0 or basis is None:
            return None
        rate = core.opening_day_rate(summary['currency'], day, eur_rates)
        if rate is None:
            return None
        quantity += size
        cost += basis
        cost_eur += basis * rate[0]
        days.append(day.isoformat())
        sources.add(rate[1])
    if not lots or not isclose(quantity, _number(summary, 'position') or 0):
        return None
    return {'quantity': quantity, 'cost': cost, 'cost_eur': cost_eur,
            'date': max(days),
            'rate': next((s for s in ('substitute', 'ecb') if s in sources), 'daily')}


_RIGHT = {'C': 'Call', 'P': 'Put'}
UNNAMED = 'Optionsgruppe'


def _pattern(legs):
    """Name the holdings of one expiry by their exact geometry.

    Usual English strategy names, only for exact structures: ordered
    strikes, equal or 1:2 quantities, one side per contract. A group can
    combine independent trades, so the name describes the resulting
    holdings, not an intent. Anything else stays an ``UNNAMED`` group.
    """
    legs = sorted(legs, key=lambda leg: (leg['strike'], leg['pc']))
    long = [leg['qty'] > 0 for leg in legs]
    qty = [abs(leg['qty']) for leg in legs]
    pcs = [leg['pc'] for leg in legs]
    strikes = [leg['strike'] for leg in legs]
    side = 'Long' if long[0] else 'Short'
    same_qty = len(set(qty)) == 1
    if len(legs) == 1:
        return f"{side} {_RIGHT[pcs[0]]}"

    if len(legs) == 2 and pcs[0] != pcs[1]:
        put, call = (legs[0], legs[1]) if pcs[0] == 'P' else (legs[1], legs[0])
        if long[0] != long[1]:
            return UNNAMED
        if same_qty:
            if put['strike'] == call['strike']:
                return f"{side} Straddle"
            return f"{side} {'Strangle' if put['strike'] < call['strike'] else 'Guts'}"
        if put['strike'] == call['strike']:
            # Strip: two puts per call; Strap: two calls per put.
            if abs(put['qty']) == 2 * abs(call['qty']):
                return f"{side} Strip"
            if abs(call['qty']) == 2 * abs(put['qty']):
                return f"{side} Strap"
        return UNNAMED

    if len(legs) == 2:
        right = _RIGHT[pcs[0]]
        if long[0] == long[1]:
            return UNNAMED
        if same_qty:
            # Lower strike bought: bullish, for calls and puts alike.
            return f"{'Bull' if long[0] else 'Bear'} {right} Spread"
        buy, sell = (legs[0], legs[1]) if long[0] else (legs[1], legs[0])
        # Calls: the long leg below the short one; puts: above it.
        buy_inside = (buy['strike'] < sell['strike']) == (pcs[0] == 'C')
        if abs(sell['qty']) == 2 * abs(buy['qty']) and buy_inside:
            return f"{right} Ratio Spread"
        if abs(buy['qty']) == 2 * abs(sell['qty']) and not buy_inside:
            return f"{right} Backspread"
        # Two long legs inside one short (e.g. a ZEBRA) stay unnamed: the
        # name would claim an extrinsic offset the snapshot cannot show.
        return UNNAMED

    if len(legs) == 3 and len(set(pcs)) == 1:
        right = _RIGHT[pcs[0]]
        if (strikes[0] < strikes[1] < strikes[2]
                and qty[0] == qty[2] and qty[1] == 2 * qty[0]
                and long[0] == long[2] != long[1]):
            if isclose(strikes[1] - strikes[0], strikes[2] - strikes[1]):
                return f"{side} {right} Butterfly"
            return f"{'' if long[0] else 'Short '}{right} Broken-Wing Butterfly"
        return UNNAMED

    if len(legs) == 3 and same_qty:
        shorts = {leg['pc']: leg for leg in legs if leg['qty'] < 0}
        wing = [leg for leg in legs if leg['qty'] > 0]
        if len(shorts) == 2 and len(wing) == 1:
            put, call, wing = shorts['P'], shorts['C'], wing[0]
            if put['strike'] <= call['strike']:
                kind = 'Big' if put['strike'] == call['strike'] else 'Jade'
                if wing['pc'] == 'C' and wing['strike'] > call['strike']:
                    return f"{kind} Lizard"
                if wing['pc'] == 'P' and wing['strike'] < put['strike']:
                    return f"Reverse {kind} Lizard"
        return UNNAMED

    if len(legs) == 4 and same_qty and len(set(pcs)) == 1:
        if long[0] == long[3] != long[1] == long[2]:
            return f"{side} {_RIGHT[pcs[0]]} Condor"
        return UNNAMED

    if len(legs) == 4 and same_qty and pcs.count('P') == 2:
        puts = [leg for leg in legs if leg['pc'] == 'P']
        calls = [leg for leg in legs if leg['pc'] == 'C']
        sides = [puts[0]['qty'] > 0, puts[1]['qty'] > 0,
                 calls[0]['qty'] > 0, calls[1]['qty'] > 0]
        inner = puts[1]['strike'] - calls[0]['strike']
        if sides not in ([True, False, False, True], [False, True, True, False]) \
                or inner > 0:
            return UNNAMED
        credit = sides[0]
        if inner < 0:
            return 'Iron Condor' if credit else 'Reverse Iron Condor'
        return 'Iron Butterfly' if credit else 'Long Iron Butterfly'

    return UNNAMED


def strike_text(strike):
    """German strike text; up to ten significant digits keep FOP strikes
    such as 100.0625. Shared by group and leg labels."""
    return (f"{strike:.10g}" if strike.is_integer() or round(strike, 2) != strike
            else f"{strike:.2f}").replace('.', ',')


def position_label(group):
    """Readable legs, e.g. 'XYZ Put 50 short',
    'XYZ Bull Put Spread: Put 40 short, Put 45 long' or
    'XYZ 2× Iron Condor 30/35/50/55'."""
    legs = group['legs']
    strikes = [strike_text(leg['strike']) for leg in legs]
    unique = '/'.join(strike_text(k) for k in sorted({leg['strike'] for leg in legs}))
    sizes = {abs(leg['qty']) for leg in legs}
    unit = next(iter(sizes)) if len(sizes) == 1 else 1
    count = f"{unit:g}× " if unit != 1 else ''
    if group['is_box']:
        if len(legs) > 4:
            # Several boxes of one expiry: name the whole structure, since
            # the split into single boxes is not unique.
            return f"{group['trading_class']} Box Spreads aus {len(legs)} Legs {unique}"
        low, high = min(leg['strike'] for leg in legs), max(leg['strike'] for leg in legs)
        return (f"{group['trading_class']} {count}Box Spread "
                f"{strike_text(low)}/{strike_text(high)}")
    if len(legs) > 3:
        if group['pattern'] == UNNAMED:
            return f"{group['trading_class']} {UNNAMED} aus {len(legs)} Legs"
        return f"{group['trading_class']} {count}{group['pattern']} {unique}"
    parts = []
    for leg, strike in zip(legs, strikes):
        n = abs(leg['qty'])
        parts.append(f"{f'{n:g}× ' if n != 1 else ''}"
                     f"{_RIGHT[leg['pc']]} {strike} "
                     f"{'short' if leg['qty'] < 0 else 'long'}")
    named = '' if len(legs) == 1 or group['pattern'] == UNNAMED \
        else f"{group['pattern']}: "
    return f"{group['trading_class']} {named}" + ', '.join(parts)


def close_deadline(year):
    """Second-to-last weekday of the year.

    A trade on that day settles on the next weekday at the latest (T+1),
    so trade and settlement day both fall into the tax year. Exchange
    holidays before 28 December cannot move this date.
    """
    day = date(year, 12, 31)
    weekdays = 0
    while True:
        if day.weekday() < 5:
            weekdays += 1
            if weekdays == 2:
                return day
        day -= timedelta(days=1)


def _split_box(legs):
    """Isolate balanced synthetic forwards, leaving unrelated strikes alone."""
    strikes = defaultdict(dict)
    for leg in legs:
        pair = strikes[leg['strike']]
        if leg['pc'] in pair:
            raise ValueError("mehrdeutiger Kontrakt am selben Strike")
        pair[leg['pc']] = leg['qty']
    pairs = {k: p for k, p in strikes.items() if p.get('C', 0) * p.get('P', 0) < 0}
    calls = [p['C'] for p in pairs.values()]
    if not calls or not min(calls) < 0 < max(calls):
        return [], legs
    if sum(calls) or any(p['C'] != -p['P'] for p in pairs.values()):
        raise ValueError("Box wegen abweichender Mengen nicht eindeutig abgrenzbar")
    return ([leg for leg in legs if leg['strike'] in pairs],
            [leg for leg in legs if leg['strike'] not in pairs])


def _trading_class(row):
    # SPX and SPXW have different settlement times. Eurex: 'C OESX ...'.
    words = row['symbol'].split()
    if words and words[0] in ('C', 'P'):
        words = words[1:]
    return words[0] if words else ''


def _option_groups(account, latest, lots, bases, prior=frozenset(), rate_rows=()):
    rows = latest.get('open_options')
    if rows is None:
        return [], ['Open Positions fehlt'], False
    if not rows:
        return [], [], False
    sales = defaultdict(list)
    purchases = {(b['category'], b['conid'], b['currency']): b for b in bases}
    for lot in lots:
        sales[(lot['category'], lot['conid'], lot['currency'])].append(lot)
    # LOT rows describe the same holdings. Never add them to SUMMARY.
    summaries = [r for r in rows if r.get('levelOfDetail') == 'SUMMARY']
    ids = Counter(r['conid'] for r in summaries)
    missing = set()
    issues = []
    # Unknown identity fields must also quarantine the other potential
    # members. An empty expiry is not a separate, harmless expiry group.
    for r in rows:
        if r['levelOfDetail'] != 'SUMMARY' and r['conid'] in ids:
            continue
        root = r['underlyingSymbol'].strip()
        expiry = r['expiry'] if parse_ibkr_date(r['expiry']) else None
        if r['conid'] not in ids:
            missing.add((root, expiry))
            if not issues:
                issues.append('Positionen ohne SUMMARY')
        elif not (root and expiry and r['assetCategory'] and _trading_class(r)):
            missing.add((root, expiry))
    end = date.fromisoformat(latest['to_date'])
    base = latest['currency']
    rates = {}
    if base == 'USD':
        rates = core.fetch_ecb_rates(end.year)
        rates.update(core.usd_conversion_rates(latest['rates'], end.year))
    eur_rates = None
    for row in summaries:
        qty, basis = _number(row, 'position'), _number(row, 'costBasisMoney')
        key = (row['assetCategory'], row['conid'], row['currency'])
        known = purchases.get(key)
        if (not qty or qty < 0 or basis is None or row['currency'] in ('', 'EUR')
                or known and isclose(known['quantity'], qty)
                and isclose(known['cost'], basis, abs_tol=0.02)):
            continue
        if eur_rates is None:
            usd_rates = dict(rates)
            if base == 'USD':
                for year in {int(r['reportDate'][:4]) for r in rate_rows
                             if (r.get('reportDate') or '')[:4].isdigit()}:
                    for day, rate in core.usd_conversion_rates(rate_rows, year).items():
                        usd_rates.setdefault(day, rate)
            eur_rates = core.conversion_rates_to_eur(rate_rows, base, usd_rates)
        found = _purchase_from_lots(row, rows, eur_rates)
        if found:
            purchases[key] = found

    grouped = defaultdict(list)
    for row in summaries:
        key = (row['underlyingSymbol'], row['expiry'], row['assetCategory'],
               _trading_class(row))
        grouped[key].append(row)
    groups = []
    settlement_unknown = any(
        (not root or root in _CASH_INDICES)
        and (not day or latest['to_date'] <= day <= f"{end.year}-12-31")
        for root, day in missing
    )
    for key, positions in sorted(grouped.items()):
        underlying, expiry, category, trading_class = key
        index_due = (category == 'OPT' and underlying in _CASH_INDICES
                     and expiry[:4] == str(end.year))
        incomplete = any((not root or root == underlying) and (not day or day == expiry)
                         for root, day in missing)
        try:
            if (not underlying or not trading_class or incomplete
                    or any(ids[r['conid']] != 1 for r in positions)):
                raise ValueError("Bestand unvollständig oder mehrdeutig")
            legs = [_leg(r, end, base, rates, sales, purchases, prior)
                    for r in positions]
            if (len({(r['underlyingConid'], r['currency']) for r in positions}) > 1
                    or len({(leg['day'], leg['fx'], leg['multiplier']) for leg in legs}) > 1):
                raise ValueError("abweichende Kontraktdaten oder Kurse")
            legs.sort(key=lambda leg: (leg['strike'], leg['pc']))
            box, others = _split_box(legs)
        except ValueError as exc:
            issues.append(f"{underlying or '?'} {expiry} · {exc}")
            if (index_due and expiry >= latest['to_date'] and len(positions) >= 4
                    and {r['putCall'] for r in positions} >= {'P', 'C'}):
                settlement_unknown = True
            continue
        for members in (box, others):
            if not members:
                continue
            is_box = members is box
            group = {
                'account': account, 'underlying': underlying, 'expiry': expiry,
                'trading_class': trading_class,
                'pattern': 'Box Spread' if is_box else _pattern(members),
                'legs': members, 'expires_this_year': expiry[:4] == str(end.year),
                'is_box': is_box,
            }
            for field in ('cash', 'pnl', 'delta', 'premium'):
                group[field] = sum(leg[field] for leg in members)
            if is_box and index_due:
                # Cash-settled index box: sum(q * (S - K)) = -sum(q * K).
                # Replace today's liquidation value by the fixed payoff.
                payoff = -sum(leg['qty'] * leg['strike'] for leg in box if leg['pc'] == 'C')
                group['settlement'] = (payoff * box[0]['multiplier'] * box[0]['fx']
                                       + group['delta'] - group['cash'])
            groups.append(group)
    return groups, issues, settlement_unknown


def build_context(accounts, reports, uploads=None):
    """Sorted, validated statements for the accounts in the computation.

    ``uploads``: every uploaded account, also outside the tax year. Their
    ConversionRates supply purchase days, as in the computation itself.
    """
    periods = []
    ends = set()
    warnings = []
    partial = False
    covered = {}
    for account, entries in sorted(accounts.items()):
        end = entries[-1]['to_date']
        year = int(end[:4])
        spans = [(e['from_date'], e['to_date']) for e in entries
                 if e['to_date'][:4] == end[:4]]
        # Files of one account may differ in optional fields; use the
        # latest file that has each date.
        info = {field: next((e[field] for e in reversed(entries) if e.get(field)), '')
                for field in ('opened', 'funded', 'closed')}
        gaps, before_year_end = statement_gaps(
            spans, year, info['opened'], info['funded'], info['closed'])
        partial |= before_year_end or bool(gaps)
        # From 1 January on, not merely from the opening of a new account:
        # only then can a short without its opening sale be an older one.
        covered[account] = not gaps and covers_year_start(min(spans)[0], year)
        for start, stop in gaps:
            warnings.append(f"{account} · Zeitraum {start:%d.%m.%Y} bis {stop:%d.%m.%Y} "
                            "nicht im Export. Bitte auf fehlende Buchungen prüfen.")
        ends.add(end)
        periods.append(f"{account} · " + ', '.join(
            f"{_date_label(start)} – {_date_label(stop)}" for start, stop in spans
        ))
    if not partial:
        return None

    dates = ', '.join(_date_label(day) for day in sorted(ends))
    if len(ends) > 1:
        warnings.append("Die Konten haben unterschiedliche Stichtage.")
    groups, issues, blockers, notes = [], [], [], []
    settlement_unknown = False
    for (account, entries), report in zip(sorted(accounts.items()), reports):
        audit = report['audit']
        lots = audit['open_short_lots']
        latest = entries[-1]
        year = int(latest['to_date'][:4])
        # A missing short can also mean missing current-year income. Check
        # this independently of pricing and the order in which legs fail.
        quantities = Counter()
        for lot in lots:
            quantities[lot['category'], lot['conid'], lot['currency']] += lot['quantity']
        # A short without its opening sale counts as opened before the year
        # only if every LOT row is dated earlier and the LOT rows cover the
        # position. Without LOT rows, the export must cover the year from
        # 1 January and contain no opening sale of the contract: the FIFO
        # may have matched such a sale with the buyback of an older short.
        held = defaultdict(list)
        for row in latest.get('open_options') or []:
            if row['levelOfDetail'] == 'LOT':
                held[row['conid']].append(
                    (_number(row, 'position') or 0.0,
                     parse_ibkr_date(row.get('openDateTime'))))
        sold = {conid for e in entries if e['to_date'][:4] == str(year)
                for conid in e.get('short_sales') or ()}

        def older(conid, qty):
            if held[conid]:
                return (all(day and day.year < year for _, day in held[conid])
                        and isclose(sum(q for q, _ in held[conid]), qty))
            return covered[account] and conid not in sold

        prior, earlier = set(), []
        for row in latest.get('open_options') or []:
            qty = _number(row, 'position')
            key = row['assetCategory'], row['conid'], row['currency']
            if (row['levelOfDetail'] == 'SUMMARY' and qty and qty < 0
                    and not isclose(quantities[key], -qty)):
                label = row.get('symbol') or row['conid']
                if quantities[key]:
                    blockers.append(
                        f"{account} · {label}: offene Short-Menge {-qty:g} weicht von "
                        f"den belegten Eröffnungen ({quantities[key]:g}) ab, z. B. nach "
                        "Split oder Übertrag. Prämien dieser Position sind ungeprüft.")
                elif older(row['conid'], qty):
                    prior.add(key)
                    earlier.append(label)
                else:
                    blockers.append(
                        f"{account} · {label}: Eröffnungsverkauf nicht belegt. "
                        "Die Prämie fehlt womöglich in der Schätzung. Bitte Trades "
                        "und ggf. Vorjahres-XML ergänzen.")
        # Prämie eines übertragenen Shorts ist beim abgebenden Konto
        # zugeflossen. Fehlt dessen Export, fehlt sie auch in der Schätzung.
        absent = Counter(
            t.get('from_account') or '?'
            for t in audit.get('option_transfers_in') or []
            if t.get('side') == 'short' and (t.get('open_date') or '')[:4] == str(year)
            and (t.get('from_account') or '') not in accounts)
        for source, count in sorted(absent.items()):
            notes.append(
                f"{account} · {count} {year} eröffnete Short-Position(en) von "
                f"{source} übertragen. Ihre Prämien sind dort zugeflossen und "
                f"fehlen in der Schätzung, solange der Export von {source} fehlt.")
        if earlier:
            notes.append(
                f"{account} · {len(earlier)} Short-Position(en) vor {year} eröffnet, "
                f"nicht in diesem Export: {', '.join(earlier)}. Ihre Prämien gehören "
                "ins Eröffnungsjahr, für die Glattstellung zählt nur der Rückkaufpreis. "
                "Zum Abgleich die XML des Vorjahres mit hochladen.")
        positions, problems, unknown = _option_groups(
            account, latest, lots, audit.get('long_option_bases', []), prior,
            [row for others in (uploads or accounts).values() for e in others
             if e['currency'] == latest['currency'] for row in e.get('rates') or ()])
        estimated = [leg['symbol'] for g in positions for leg in g['legs']
                     if leg['purchase_rate'] in ('ecb', 'substitute')]
        if estimated:
            guessed = any(leg['purchase_rate'] == 'substitute'
                          for g in positions for leg in g['legs'])
            notes.append(
                f"{account} · {len(estimated)} Long-Position(en) ohne Kauf im Export: "
                f"{', '.join(estimated)}. Kauftag und Kaufkosten laut Open Positions, "
                + ("Wechselkurs des Kauftags teils nur geschätzt. "
                   if guessed else "umgerechnet zum EZB-Referenzkurs des Kauftags. ")
                + "Genauer wird es mit der XML des Kaufjahres.")
        settlement_unknown |= unknown
        groups.extend(positions)
        issues.extend(f"{account} · {problem}" for problem in problems)
    if any(g['expires_this_year'] and 'settlement' not in g for g in groups):
        warnings.append("Optionen laufen noch im Steuerjahr aus. Verfall, Ausübung "
                        "und Andienung können die Werte auch ohne Handel ändern.")
    if settlement_unknown:
        warnings.append("Mögliche Index-Box mit Verfall im Steuerjahr nicht bewertbar. "
                        "Der Steuereffekt der Glattstellungen bleibt offen.")
    return {
        'dates': dates, 'periods': periods, 'stichtag': max(ends),
        'warnings': warnings + notes + blockers,
        'blockers': blockers,
        'groups': sorted((g for g in groups if 'settlement' not in g),
                         key=lambda group: group['delta']),
        'pending': [g for g in groups if 'settlement' in g],
        'settlement_unknown': settlement_unknown,
        'issues': issues,
        'status': f"Teiljahr · {dates} · Vorläufig, nicht zur Abgabe",
    }


def withholding_for_estimate(final, report, funds):
    """Apply §32d(5) per distribution without changing filing values.

    The credit never exceeds what the form declares, separately for fund
    distributions (KAP-INV share of Zeile 41) and other income, so neither
    part fills a gap of the other. Variante B is a form reclassification:
    German withholding stays a prepayment and is taken out of Zeile 41.
    """
    events = report.get('audit', {}).get('preview_distributions', [])
    credit = {True: 0.0, False: 0.0}
    unverified = {True: 0.0, False: 0.0}
    for event in events:
        isin = event['isin']
        is_fund = isin in funds
        # An unconfirmed fund gets no credit on the form either.
        if is_fund and 'classification' in funds[isin] \
                and funds[isin]['classification'] is None:
            continue
        gross = event['gross'] if event['unidentified_payments'] <= 1 else 0
        result = core.calculate_creditable_foreign_tax(
            gross, event['withheld'], event['refunded'],
            funds.get(isin, {}).get('tfs_rate', 0), get_foreign_tax_treaty_rate(isin))
        credit[is_fund] += result['creditable_tax_eur']
        if result['status'] == 'dba_unverified':
            unverified[is_fund] += result['creditable_tax_eur']
    zeile_37 = report.get('zeile_37_kapitalertragsteuer_eur', final['zeile_37'])
    zeile_38 = report.get('zeile_38_solidaritaetszuschlag_eur', final['zeile_38'])
    moved = zeile_37 + zeile_38 - final['zeile_37'] - final['zeile_38']
    # Signed form parts: a refund surplus in one part reduces only that part.
    # estimate() floors the total at zero.
    fund_form = final.get('etf_wht', 0) if funds else 0.0
    other_form = final['quellensteuer'] - moved - fund_form
    fund_credit = min(credit[True], fund_form)
    other_credit = min(credit[False], other_form)
    return dict(final, quellensteuer=fund_credit + other_credit,
                unverified_credit=(min(unverified[True], max(0.0, fund_credit))
                                   + min(unverified[False], max(0.0, other_credit))),
                zeile_37=zeile_37, zeile_38=zeile_38)


def estimate(final, settings, delta=0.0):
    """Simple §32d estimate, no church tax, no personal-rate income.

    An unresolved FX section is missing from topf_2 and therefore from the
    estimate; compare() always adds a caution for it.
    """
    # Stock losses cannot reduce premiums or other non-stock gains.
    stocks = max(0, final['topf_1'] - settings.get('stock_loss', 0))
    other = (final['topf_2'] + final['zeile_7'] + final['etf_net_taxable']
             + delta - settings.get('other_loss', 0))
    available = max(0, stocks + other)
    taxable = max(0, available - settings.get('allowance', 0))
    gross = taxable * core.GERMAN_KEST_RATE
    credit = min(gross, max(0, final['quellensteuer']))
    tax = gross - credit
    # §4 SolzG: drop fractions of a cent.
    soli = floor(tax * 5.5 + 1e-9) / 100
    withheld = final['zeile_37'] + final['zeile_38']
    return {
        'available': available, 'taxable': taxable, 'tax': tax, 'soli': soli, 'credit': credit,
        'unverified_credit': min(credit, final.get('unverified_credit', 0)),
        'withheld': withheld, 'balance': round(tax + soli - withheld, 2),
    }


FX_CAUTION = ('FX ungeklärt: Das Fremdwährungsergebnis ist nicht ermittelt und fehlt '
              'in dieser Schätzung. Es kann die Reststeuer erhöhen oder senken.')


def compare(final, context, settings, prueffaelle=(), fx_caution=''):
    """Compare each group and the combined selection to one common baseline.

    Open Prüffälle, unproven short positions and an unresolved FX section do
    not hide the estimate. They are returned as cautions and shown next to it.
    """
    cautions = [*prueffaelle, *context.get('blockers', [])]
    if final.get('fx_incomplete'):
        cautions.insert(0, fx_caution or FX_CAUTION)
    settlement = sum(g['settlement'] for g in context['pending'])
    booked = estimate(final, settings)
    baseline = (None if context.get('settlement_unknown')
                else estimate(final, settings, settlement))

    def scenario(delta):
        if baseline is None:
            return None
        result = estimate(final, settings, settlement + delta)
        result['difference'] = round(result['balance'] - baseline['balance'], 2)
        result['offset'] = min(max(0, -delta), baseline['available'])
        result['excess'] = max(0, -delta - result['offset'])
        return result

    selected = set(settings.get('groups', []))
    chosen_legs = set(settings.get('legs', []))
    groups, legs = [], []
    for index, group in enumerate(context['groups']):
        groups.append(dict(group, scenario=scenario(group['delta'])))
        legs.extend(dict(leg, group=index) for leg in group['legs'])
    chosen = [leg for i, leg in enumerate(legs)
              if leg['group'] in selected or
              (i in chosen_legs and not groups[leg['group']]['is_box'])]
    delta = sum(leg['delta'] for leg in chosen)
    # Only positions which can actually be held beyond year-end, largest
    # reduction of this year's tax first. Effects of several groups do not
    # simply add up; the user selects them together for the joint effect.
    candidates = sorted(
        (i for i, g in enumerate(groups) if not g['expires_this_year']
         and g['scenario'] and g['scenario']['difference'] < 0),
        key=lambda i: (groups[i]['scenario']['difference'], i))
    # Trade by the deadline so that the settlement also falls into the year.
    # A statement already past it leaves only the last trading day.
    stichtag = context.get('stichtag')
    deadline = close_deadline(int(stichtag[:4])).isoformat() if stichtag else None
    return {
        **context, 'groups': groups, 'legs': legs, 'baseline': baseline,
        'booked': booked, 'settlement': settlement, 'cautions': cautions,
        'chosen': chosen, 'cash': sum(leg['cash'] for leg in chosen),
        'delta': delta, 'scenario': scenario(delta),
        'candidates': candidates,
        # Joint effect of closing every candidate; not the sum of the rows.
        'close_all': (scenario(sum(groups[i]['delta'] for i in candidates))
                      if candidates else None),
        'close_all_cash': sum(groups[i]['cash'] for i in candidates),
        'deadline': deadline if deadline and deadline >= stichtag else None,
    }
