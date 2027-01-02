"""Überleitung vom Ergebnis im Kontoauszug zur Zeile 19 der Anlage KAP.

Der Kontoauszug von Interactive Brokers nennt einen realisierten Gewinn, die
Steuererklärung einen anderen. Dieses Modul zerlegt den Unterschied je Konto in
benannte Posten und stellt sie als eigenständige HTML-Seite dar, dazu die
Zusammensetzung der Zeile 19 und die einzelnen Dividenden, Zinsen und
Quellensteuern. Es rechnet keine Steuerwerte, sondern liest nur, was
``calculate_tax`` und ``build_final_values`` schon ermittelt haben.
"""

from html import escape

from calculate_tax_report import (
    fmt_de, format_german_date, kap_zeilen, safe_float)

# Bis zu diesem Betrag ist ein Rest Rundung der angezeigten Cent-Beträge.
ROUNDING_LIMIT = 0.05
# Gemeinsam ausgewiesen: Die Kategorien trennen verkaufte und gekaufte Optionen nicht.
OPTION_ITEM = 'Stillhalter- und Termingeschäfte'
OPTION_CATEGORIES = ('Optionen', 'Stillhalterprämien', 'Futures', 'CFDs')
REPAYMENT_NOTE = ' Die Tilgung von Fremdwährungsschulden ist nicht angesetzt.'

STYLE = """
body { margin:0 auto; max-width:900px; padding:32px 24px; color:#1c2733;
  font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif; }
h1 { font-size:26px; line-height:1.25; margin:0 0 8px; }
h2 { font-size:18px; margin:32px 0 8px; }
h3 { font-size:15px; margin:24px 0 6px; }
p { margin:0 0 10px; }
.muted, td p { color:#5d6b7a; font-size:13px; }
td p { margin:2px 0 0; }
.review { border-left:4px solid #8a5a00; background:#fdf6e7; padding:12px 16px;
  margin:20px 0; }
.review ul { margin:6px 0 0; padding-left:20px; }
table { width:100%; border-collapse:collapse; font-variant-numeric:tabular-nums; }
th, td { text-align:left; vertical-align:top; padding:6px 8px;
  border-bottom:1px solid #dde3ea; }
th { font-size:13px; color:#5d6b7a; }
.num { text-align:right; white-space:nowrap; }
.bookings th:nth-child(1) { width:85px; } .bookings th:nth-child(3) { width:130px; }
.bookings th:nth-child(4) { width:90px; }
.composition { margin-bottom:6px; } .composition .num { width:110px; }
.sum td { font-weight:700; }
h2, h3 { break-after:avoid; }
tr { break-inside:avoid; }
.total td { font-weight:700; border-top:2px solid #1c2733; }
"""


def statement_total(report):
    """Realisiertes Ergebnis laut Kontoauszug, None ohne Gesamtzeile.

    Die Gesamtzeile der Performance-Übersicht trägt keine Kategorie.
    """
    totals = [row['realized'] for row in report['statement_summary']
              if not row['category']]
    return sum(totals) if totals else None


def _realized(report, condition):
    return sum(row['realized'] for row in report['statement_summary']
               if row['category'] and condition(row))


def _row_corrections(report, pools):
    """Korrekturen an den Geschäften der Anlage KAP, je Ursache in Euro.

    Aus den Zeilen statt aus den Summen des Audits: Nur die Zeile weiß, ob ihr
    Wertpapier in die Anlage KAP gehört. Fonds und Edelmetalle stehen mit ihrem
    ganzen Ergebnis schon in einem eigenen Posten.
    """
    totals = {'assignment': 0.0, 'transfer': 0.0, 'tax': 0.0}
    for row in report['trade_details']:
        if row.get('topf') not in pools:
            continue
        rate = safe_float(row.get('fxRateToBase'), 1.0)
        totals['assignment'] -= rate * safe_float(
            row.get('stillhalter_adjustment_raw'), 0.0)
        totals['transfer'] -= rate * safe_float(
            row.get('transfer_adjustment_raw'), 0.0)
        totals['tax'] += safe_float(row.get('transaction_tax_eur'), 0.0)
    return totals


def currency_note(report, amount):
    """Woher der Währungsposten ``amount`` kommt, nur soweit belegt."""
    source, meta = report['fx_source'], report['fx_option_a_meta']
    kap_zeile = kap_zeilen(report.get('tax_year'))
    if source == 'unresolved':
        return ('Das Währungsergebnis dieses Kontos ist nicht ermittelt und '
                f'fehlt in Zeile {kap_zeile[19]}.')
    if source == 'none':
        return f'Zeile {kap_zeile[19]} enthält für dieses Konto kein Währungsergebnis.'
    if source == 'csv':
        return ('Die App hat das Währungsergebnis aus dem hochgeladenen '
                'IBKR-Bericht (CSV) übernommen.')
    if source == 'fifo':
        # Diese Rechnung zählt Tilgungen nicht; belegt sind Schulden durch
        # Tage mit negativem Kontostand.
        has_debt = meta['correction_enabled'] and any(
            data['days_negative'] for data in report['fx_results'].values())
        return ('Die App hat das Währungsergebnis aus den Kontobewegungen '
                'gerechnet, nicht aus IBKRs Ergebnis je Buchung.'
                + (REPAYMENT_NOTE if has_debt else ''))
    has_debt = meta['correction_enabled'] and meta['debt_repayments']
    if source == 'ledger':
        return ('IBKR misst Währungsgewinne bei diesem Konto in US-Dollar. Die '
                'App hat das Ergebnis aus den Kontobewegungen in Euro gerechnet.'
                + (REPAYMENT_NOTE if has_debt else ''))
    parts, rest = [], amount
    if has_debt:
        result = meta['debt_repayment_pnl']
        rest += result
        parts.append(f'IBKR rechnet {fmt_de(result)} EUR aus der Tilgung von '
                     'Fremdwährungsschulden mit. Die App setzt sie nicht an.')
    if not is_explained(rest):
        parts.append(f"{'Weitere ' if has_debt else ''}{fmt_de(rest)} EUR: IBKRs "
                     'einzelne Währungsbuchungen ergeben eine andere Summe als '
                     'der Kontoauszug. Das ist hier nicht erklärt.')
    return ' '.join(parts)


def build_bridge(report, final, toggles):
    """Posten der Überleitung für ein Konto.

    Parameter: Einzelreport des Kontos, seine Endwerte und die wirksamen
    Schalter. Rückgabe: ``None`` ohne Gesamtzeile des Kontoauszugs oder bei
    einer anderen Basiswährung als Euro, sonst ``start``, ``steps``
    (Bezeichnung, Betrag, Erläuterung), ``rest`` und ``end``. Die auf Cent
    gerundeten Posten samt ``rest`` ergeben genau ``end``.
    """
    start = statement_total(report)
    if start is None or report['base_currency'] != 'EUR':
        return None
    audit = report['audit']
    fund_isins = report['kap_inv']['etf_by_isin'] if toggles['invstg'] else ()
    private_sale_isins = report['anlage_so'].get('by_isin') or ()
    pools = ['Topf1', 'Topf2'] + ([] if toggles['invstg'] else ['KAP-INV'])
    corrections = _row_corrections(report, pools)
    has_transfers = any(row.get('transferred_quantity')
                        for row in audit['zufluss_details'])
    # Prämien im Steuerjahr geschlossener Vorjahres-Shorts zieht schon
    # calculate_tax ab; zufluss_shift nimmt das ohne Zuflussprinzip zurück.
    prior_premiums = (final['zufluss_shift']
                      - max(audit['prior_zufluss_correction_eur'], 0))
    daily_rates = sum(
        report[key].get(pool, 0.0) for pool in pools
        for key in ('fx_corr_gain_adj', 'fx_corr_loss_adj')
    ) if toggles['tageskurs'] else 0.0
    currency = report['fx_total_gain'] + report['fx_total_loss'] - _realized(
        report, lambda row: row['category'] == 'CASH')
    steps = [
        ('Investmentfonds: gehören in die Anlage KAP-INV',
         -_realized(report, lambda row: row['isin'] in fund_isins), ''),
        ('Physische Edelmetalle: gehören in die Anlage SO',
         -_realized(report, lambda row: row['isin'] in private_sale_isins), ''),
        ('Dividenden' + (', ohne Ausschüttungen der Fonds' if fund_isins else ''),
         final['dividends'], ''),
        ('Zinsen', final['interest'], ''),
        ('Prämien verkaufter Optionen, die am Ende noch offen waren' + (
            ' oder übertragen wurden' if has_transfers else ''),
         # calculate_tax bucht sie nur, wenn nach Gebühren etwas bleibt.
         max(audit['zufluss_premium_eur'], 0), ''),
        ('Prämien, die schon im Jahr des Optionsverkaufs zu versteuern waren',
         prior_premiums, ''),
        ('Prämien angedienter Optionen: getrennt angesetzt, nicht mit dem '
         'Basiswert verrechnet',
         audit['stillhalter_premium_eur'] + corrections['assignment'], ''),
        ('Prämien übertragener Optionen: beim abgebenden Konto angesetzt',
         corrections['transfer'], ''),
        ('Transaktionssteuern, die das Ergebnis mindern', corrections['tax'], ''),
        ('Umrechnung von Kauf und Verkauf mit dem Wechselkurs des jeweiligen '
         'Tages', daily_rates, ''),
        ('Fremdwährung: gesamter Unterschied zum Kontoauszug', currency,
         currency_note(report, currency)),
    ]
    steps = [(label, round(amount, 2), note)
             for label, amount, note in steps if abs(amount) >= 0.005]
    start, end = round(start, 2), round(final['zeile_19'], 2)
    rest = round(end - start - sum(amount for _, amount, _ in steps), 2)
    return {'start': start, 'steps': steps, 'rest': rest, 'end': end}


def build_details(report, final, toggles):
    """Woraus Zeile 19 eines Kontos besteht und die Buchungen dahinter.

    Parameter wie bei ``build_bridge``. Rückgabe: ``items`` (Bezeichnung,
    Gewinn, Verlust; Verlust None bei laufenden Erträgen), ``total`` (Gewinn,
    Verlust), ``end``, ``stocks`` (Name des Aktienpostens), ``lines`` (Zeile in
    der Zählung von 2025 und Betrag) und ``bookings`` (Überschrift, Buchungen,
    Betrag laut App, Hinweis) für Dividenden, Zinsen und Quellensteuer.
    """
    kap_zeile = kap_zeilen(report['tax_year'])
    categories = {label: [values['gain'], values['loss']]
                  for label, values in report['topf2_by_category'].items()}
    if toggles['tageskurs']:
        for label, values in report['fx_corr_topf2_by_category'].items():
            gain, loss = categories.get(label, (0.0, 0.0))
            categories[label] = [gain + values['gain'], loss + values['loss']]
    options = [categories.pop(label, (0.0, 0.0)) for label in OPTION_CATEGORIES]
    # Dieselben Bausteine wie in build_final_values: Prämien des Vorjahres und
    # die von der Prämie getrennten Zahlungen.
    options_gain = (sum(gain for gain, _ in options) + final['zufluss_shift']
                    + final['short_close_gross'])
    options_loss = sum(loss for _, loss in options) - final['short_close_gross']
    currency = categories.pop('Devisen', (0.0, 0.0))
    stocks = ('Aktien und Fonds' if not toggles['invstg']
              and report['kap_inv']['etf_by_isin'] else 'Aktien')
    items = [
        (stocks, final['stocks_gain'], final['stocks_loss']),
        (OPTION_ITEM, options_gain, options_loss),
        *((label, *categories[label]) for label in sorted(categories)),
        ('Fremdwährung', *currency),
        ('Dividenden und Ausschüttungen', final['dividends'], None),
        ('Zinsen', final['interest'], None)]
    # Dieselben Buchungen, die build_final_values bei diesen Schaltern zählt.
    dividends, taxes = ['dividend'], ['foreign_tax', 'fund_tax']
    if not toggles['invstg']:
        dividends.append('fund_dividend')
    if toggles.get('variante_b') and abs(
            report['zeile_7_kapitalertraege_mit_inlaendischem_steuerabzug_eur']) > 0.01:
        dividends.append('domestic_dividend')
        taxes.append('domestic_tax')
    # Der Kontoauszug nennt auch diese Dividenden, die Liste sonst nicht.
    booked = {row['kind'] for row in report['income_bookings']}
    elsewhere = ' und '.join(
        text for kind, text in (
            ('fund_dividend', 'Ausschüttungen der Fonds (Anlage KAP-INV)'),
            ('domestic_dividend', 'deutsche Dividenden mit Steuerabzug '
                                  '(Anlage KAP, Zeile 7)'))
        if kind in booked and kind not in dividends)
    return {
        'items': [(label, round(gain, 2), None if loss is None else round(loss, 2))
                  for label, gain, loss in items
                  if abs(gain) >= 0.005 or abs(loss or 0) >= 0.005],
        'total': (
            round(final['stocks_gain'] + final['options_gain']
                  + final['dividends'] + final['interest'], 2),
            round(final['stocks_loss'] + final['options_loss'], 2)),
        'end': round(final['zeile_19'], 2),
        'stocks': stocks,
        'lines': {line: round(final[f'zeile_{line}'], 2) for line in (20, 22, 23)},
        'bookings': [
            (title, [row for row in report['income_bookings']
                     if row['kind'] in kinds], round(amount, 2), note)
            for title, kinds, amount, note in (
                ('Dividenden', dividends, final['dividends'],
                 elsewhere and f'Nicht enthalten: {elsewhere}.'),
                ('Zinsen', ['interest'], final['interest'], ''),
                # Einbehalten ist negativ gebucht, Zeile 41 zählt positiv.
                ('Quellensteuer' if 'domestic_tax' in taxes
                 else 'Ausländische Quellensteuer', taxes,
                 0 - final['quellensteuer'],
                 f'Einbehaltene Steuer steht mit Minus. Anlage KAP, Zeile {kap_zeile[41]}: '
                 f"{fmt_de(final['quellensteuer'])} EUR." if booked & set(taxes)
                 else ''))]}


def is_explained(rest):
    """Ob ein Rest nur aus gerundeten Cent-Beträgen besteht."""
    return abs(rest) <= ROUNDING_LIMIT


def _row(label, amount, note='', css=''):
    note = f'<p>{escape(note)}</p>' if note else ''
    return (f'<tr{css}><td>{escape(label)}{note}</td>'
            f'<td class="num">{fmt_de(amount or 0.0)}</td></tr>')


def _table(rows, rest, end, kap_zeile):
    """Tabelle, die mit Zeile 19 endet und einen Rest offen ausweist."""
    if rest:
        rows = rows + [_row('Rundung' if is_explained(rest)
                            else 'Übrige Unterschiede', rest)]
    return ('<table><thead><tr><th>Posten</th><th class="num">EUR</th></tr>'
            '</thead><tbody>' + ''.join(rows)
            + _row(f'Anlage KAP, Zeile {kap_zeile[19]}', end, css=' class="total"')
            + '</tbody></table>')


def _booking_text(row):
    """Beschreibung, bei einem Zahltag in einem anderen Jahr mit Buchungstag."""
    if row['date'][:4] == row['booked'][:4]:
        return row['description']
    return f"{row['description']} (gebucht am {format_german_date(row['booked'])})"


def _booking_row(cells, css=''):
    """Zeile einer Buchungsliste; die beiden letzten Zellen sind Beträge."""
    *texts, amount, amount_eur = map(escape, cells)
    return (f'<tr{css}>' + ''.join(f'<td>{text}</td>' for text in texts)
            + f'<td class="num">{amount}</td><td class="num">{amount_eur}</td></tr>')


def _bookings(title, rows, amount, note=''):
    """Alle Buchungen einer Art, je Währung mit Summe."""
    heading = f'<h3>{title}</h3>' + (
        f'<p class="muted">{escape(note)}</p>' if note else '')
    if not rows and not amount:
        return heading if note else ''
    lines, total = [], 0.0
    for currency in sorted({row['currency'] for row in rows}):
        chosen = sorted((row for row in rows if row['currency'] == currency),
                        key=lambda row: row['date'])
        lines += [_booking_row((
            format_german_date(row['date']), _booking_text(row),
            f"{fmt_de(row['amount'])} {currency}", fmt_de(row['amount_eur'])))
            for row in chosen]
        subtotal = sum(row['amount_eur'] for row in chosen)
        total += subtotal
        lines.append(_booking_row((
            '', f'Summe {currency}',
            f"{fmt_de(sum(row['amount'] for row in chosen))} {currency}",
            fmt_de(subtotal)), ' class="sum"'))
    rest = round(amount - total, 2)
    if rest:
        # Fonds: Der Teil, den die Teilfreistellung ausschließt.
        label = ('Quellensteuer der Fonds, die nicht angerechnet wird'
                 if any(row['kind'] == 'fund_tax' for row in rows)
                 else 'Rundung' if is_explained(rest) else 'Übrige Unterschiede')
        lines.append(_booking_row(('', label, '', fmt_de(rest))))
    return (heading + '<table class="bookings"><thead><tr>'
            '<th>Datum</th><th>Beschreibung</th><th class="num">Betrag</th><th class="num">EUR</th></tr></thead><tbody>'
            + ''.join(lines)
            + _booking_row(('', f'Summe {title}', '', fmt_de(amount)),
                           ' class="total"') + '</tbody></table>')


def _composition(details, kap_zeile):
    """Tabelle der Posten in Zeile 19 mit Gewinn, Verlust und Ergebnis."""
    def row(label, amounts, css=''):
        return (f'<tr{css}><td>{escape(label)}</td>' + ''.join(
            '<td class="num">' + ('' if amount is None else fmt_de(amount or 0.0))
            + '</td>' for amount in amounts) + '</tr>')

    items = [(label, (gain, loss, round(gain + (loss or 0.0), 2)))
             for label, gain, loss in details['items']]
    total = (*details['total'], details['end'])
    rest = [round(end - sum(amounts[column] or 0.0 for _, amounts in items), 2)
            for column, end in enumerate(total)]
    if any(rest):
        items.append(('Rundung' if all(map(is_explained, rest))
                      else 'Übrige Unterschiede', rest))
    lines = details['lines']
    return (
        '<table class="composition"><thead><tr><th>Posten</th>' + ''.join(
            f'<th class="num">{heading} EUR</th>'
            for heading in ('Gewinn', 'Verlust', 'Ergebnis'))
        + '</tr></thead><tbody>' + ''.join(row(*item) for item in items)
        + row('Summe', total)
        + row(f'Anlage KAP, Zeile {kap_zeile[19]}', (None, None, details['end']),
              ' class="total"')
        + '</tbody></table><p class="muted">'
        + ' '.join(f'{text} (Zeile {kap_zeile[line]}): {fmt_de(lines[line] or 0.0)} EUR.'
                   for text, line in ((f"Gewinne aus {details['stocks']}", 20),
                                      (f"Verluste ohne {details['stocks']}", 22),
                                      (f"Verluste aus {details['stocks']}", 23)))
        + (' Ein Minus in der Spalte Gewinn ist ein Abzug, zum Beispiel gezahlte '
           'Stückzinsen oder eine Prämie, die schon im Vorjahr zu versteuern war. '
           f'Es gehört nicht in Zeile {kap_zeile[22]}.'
           if any(gain < 0 for _, gain, _ in details['items']) else '')
        + '</p>')


def _details(details, kap_zeile):
    """Zusammensetzung der Zeile 19 und die Buchungen eines Kontos."""
    return (f'<h3>Woraus Zeile {kap_zeile[19]} besteht</h3>'
            + _composition(details, kap_zeile)
            + ''.join(_bookings(*group) for group in details['bookings']))


def _review(titles):
    """Kasten mit den offenen Prüffällen, leer ohne solche."""
    if not titles:
        return ''
    count = ('Ein offener Prüffall' if len(titles) == 1
             else f'{len(titles)} offene Prüffälle')
    return (f'<div class="review"><strong>{count}</strong>: Die Beträge können sich noch '
            'ändern. Einzelheiten stehen in der App im Bereich Prüffälle.<ul>'
            + ''.join(f'<li>{escape(title)}</li>' for title in titles)
            + '</ul></div>')


def build_page(accounts, zeile_19, tax_year, created_at, review_titles=(),
               remarks=()):
    """Eigenständige HTML-Seite mit der Überleitung aller Konten.

    ``accounts``: (Konto, Ergebnis von ``build_bridge``, Zeile 19 des Kontos,
    Ergebnis von ``build_details``).
    ``zeile_19``: der Wert, den die App für alle Konten zusammen anzeigt.
    ``remarks``: Vorbehalte zum ganzen Ergebnis, etwa ein Teiljahr.
    """
    kap_zeile = kap_zeilen(tax_year)
    parts = []
    for account, bridge, _end, details in accounts:
        parts.append(f'<h2>Konto {escape(account)}</h2>')
        if bridge is None:
            parts.append('<p>Der Export dieses Kontos enthält keine Gesamtsumme '
                         'des Kontoauszugs für das ganze Steuerjahr. Eine '
                         'Überleitung ist nicht möglich.</p>')
        else:
            parts.append(f'<h3>Vom Kontoauszug zur Zeile {kap_zeile[19]}: was sich ändert</h3>' + _table(
                [_row('Realisiertes Ergebnis laut Kontoauszug, alle '
                      'Vermögenswerte', bridge['start'], css=' class="total"')]
                + [_row(*step) for step in bridge['steps']],
                bridge['rest'], bridge['end'], kap_zeile))
        parts.append(_details(details, kap_zeile))
    if len(accounts) > 1:
        ends = [(account, round(end, 2)) for account, _, end, _ in accounts]
        total = round(zeile_19, 2)
        parts.append('<h2>Alle Konten zusammen</h2>' + _table(
            [_row(f'Konto {account}', end) for account, end in ends],
            round(total - sum(end for _, end in ends), 2), total,
            kap_zeile))
    title = f'Überleitung vom Kontoauszug zur Anlage KAP {tax_year}'
    return (
        '<!DOCTYPE html><html lang="de"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f'<title>{title}</title><style>{STYLE}</style></head><body><h1>{title}</h1>'
        f'<p class="muted">Erstellt: {escape(created_at)}</p>'
        + ''.join(f'<p><strong>{escape(remark)}</strong></p>' for remark in remarks)
        + _review(review_titles)
        + '<p>Der Kontoauszug von Interactive Brokers weist ein anderes Ergebnis '
        'aus als die Steuererklärung, weil er nicht nach deutschem Steuerrecht '
        'gerechnet ist. Ausgangspunkt ist die Gesamtzeile der Übersicht zur '
        'realisierten und unrealisierten Performance.</p>'
        + ''.join(parts) + '</body></html>')
