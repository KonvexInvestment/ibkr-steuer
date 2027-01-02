#!/usr/bin/env python3
"""Kaufsteuer (TTAX) aus dem Vorjahr, Verkauf im Steuerjahr.

Die Buchung steht im Export des Kaufjahres. Sie mindert den Gewinn im Jahr
des Verkaufs, anteilig nach verkauften Stücken. Alle Daten sind erfunden.
"""
import contextlib
import io
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from calculate_tax_report import calculate_tax  # noqa: E402
from tests.helpers import extract, read_csv  # noqa: E402
from ui_model import collect_notices  # noqa: E402

STOCK = ('accountId="U1" assetCategory="STK" subCategory="COMMON" symbol="TTE" '
         'description="TTE" conid="77" isin="FR0000120271" currency="EUR" '
         'fxRateToBase="1" multiplier="1" underlyingSymbol="" underlyingConid="" ')


def _trade(tid, side, day, quantity, pnl=0, tag='Trade', extra=''):
    level = 'CLOSED_LOT' if tag == 'Lot' else 'EXECUTION'
    code = 'O' if side == 'BUY' else 'C'
    return (
        f'<{tag} {STOCK}tradeID="{tid}" transactionID="{tid}" buySell="{side}" '
        f'openCloseIndicator="{code}" dateTime="{day} 10:00:00" tradeDate="{day}" '
        f'reportDate="{day}" quantity="{quantity}" tradePrice="50" closePrice="50" '
        f'proceeds="{-quantity * 50}" cost="{quantity * 50}" ibCommission="0" '
        f'taxes="0" fifoPnlRealized="{pnl}" transactionType="ExchTrade" notes="" '
        f'levelOfDetail="{level}" {extra}/>')


def _buy(day='2023-02-03', quantity=100, tid='1'):
    return _trade(tid, 'BUY', day, quantity)


def _sell(day, quantity=100, opened='2023-02-03', tid='2', buy='1'):
    return (_trade(tid, 'SELL', day, -quantity, 100)
            + _trade(buy, 'SELL', day, quantity, 100, 'Lot',
                     f'openDateTime="{opened} 10:00:00" '))


def _tax(day='2023-02-03', amount=-9, tid='5'):
    """Wie bei IBKR auf beiden Ebenen, Text ohne Stückzahl."""
    return ''.join(
        f'<StatementOfFundsLine {STOCK}activityCode="TTAX" tradeID="" '
        f'activityDescription="French Transaction Tax TTE -" transactionID="{tid}" '
        f'date="{day}" reportDate="{day}" amount="{amount}" '
        f'levelOfDetail="{level}" />' for level in ('BaseCurrency', 'Currency'))


def _lot(day, quantity, buy, opened='2023-02-03'):
    """Verkauftes Lot aus dem Kauf mit der ID ``buy``, leer: ohne Nachweis."""
    return _trade(buy, 'SELL', day, quantity, 100, 'Lot',
                  f'openDateTime="{opened} 10:00:00" ')


def _daily_tax(quantity):
    """Tagesbuchung mit Stückzahl, wie bei der französischen Steuer."""
    return _tax().replace('French Transaction Tax TTE -',
                          f'French Daily Trade Charge Tax TTE {quantity}')


def _in_dollar(text):
    return text.replace('currency="EUR"', 'currency="USD"')


RATES = ('</StmtFunds><ConversionRates>' + ''.join(
    f'<ConversionRate reportDate="{day}" fromCurrency="USD" toCurrency="EUR" '
    f'rate="{rate}" />' for day, rate in (
        ('2023-02-03', 0.9), ('2023-06-01', 0.95), ('2024-05-05', 0.8)))
    + '</ConversionRates><StmtFunds>')


def _run(*years, bases=None, files=None):
    """``years``: (Jahr, Geschäfte, Kontobuchungen).

    ``files`` nimmt Zeilen extrahierter Dateien auf: {Name: None}.
    """
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for year, trades, funds in years:
            paths.append(os.path.join(tmp, f'{year}.xml'))
            with open(paths[-1], 'w', encoding='utf-8') as handle:
                handle.write(
                    '<FlexQueryResponse><FlexStatements count="1"><FlexStatement '
                    f'accountId="U1" fromDate="{year}-01-01" toDate="{year}-12-31">'
                    '<AccountInformation accountId="U1" '
                    f'currency="{(bases or {}).get(year, "EUR")}" />'
                    f'<Trades>{trades}</Trades><StmtFunds>{funds}</StmtFunds>'
                    '</FlexStatement></FlexStatements></FlexQueryResponse>')
        out = os.path.join(tmp, 'out')
        os.mkdir(out)
        with contextlib.redirect_stdout(io.StringIO()):
            extract(paths, out)
            for name in files or ():
                files[name] = read_csv(out, name)
            return calculate_tax(out)


def _check(report, gain, statuses):
    audit = report['audit']['transaction_tax']
    assert abs(report['stocks_gain_eur'] - gain) < 1e-6, report['stocks_gain_eur']
    assert [item['status'] for item in audit['details']] == statuses, audit
    return audit


def _review_notice(report):
    notice, = [n for n in collect_notices(report)
               if n['id'] == 'unhandled_activity_codes']
    assert notice['class'] == 'prueffall', notice
    return notice['body']


def test_tax_of_the_purchase_year_reduces_the_gain_of_the_sale():
    audit = _check(_run((2023, _buy(), _tax()), (2024, _sell('2024-05-05'), '')),
                   91, ['applied_from_prior_year'])
    assert audit['applied_count'] == 1 and audit['applied_eur'] == 9


def test_year_of_purchase_stays_unchanged():
    _check(_run((2023, _buy(), _tax())), 0, ['deferred_open_position'])


def test_each_year_only_bears_the_shares_it_sold():
    """Vom Kauf 40 Stück 2023, 25 Stück 2024 und 35 Stück 2025 verkauft."""
    first = (2023, _buy() + _sell('2023-06-01', 40, tid='2'), _tax())
    second = (2024, _sell('2024-06-03', 25, tid='3'), '')
    third = (2025, _sell('2025-06-02', 35, tid='4'), '')
    _check(_run(first), 100 - 3.6, ['partially_applied'])
    audit = _check(_run(first, second), 100 - 2.25, ['applied_from_prior_year'])
    assert audit['deferred_eur'] == 0
    _check(_run(first, second, third), 100 - 3.15, ['applied_from_prior_year'])


def test_daily_tax_of_several_purchases_is_shared_by_the_sold_part():
    """Käufe von 30 und 70 Stück, 40 im Vorjahr und 60 im Steuerjahr verkauft."""
    for second_buy in ('2023-02-03 10:00:00', '2023-02-03 11:00:00'):
        def at(text):
            return text.replace('2023-02-03 10:00:00', second_buy)
        first = (2023, _buy(quantity=30) + at(_buy(quantity=70, tid='9'))
                 + _trade('2', 'SELL', '2023-06-01', -40, 100)
                 + _lot('2023-06-01', 30, '1') + at(_lot('2023-06-01', 10, '9')),
                 _daily_tax(100))
        second = (2024, _trade('3', 'SELL', '2024-06-03', -60, 100)
                  + at(_lot('2024-06-03', 60, '9')), '')
        _check(_run(first), 100 - 3.6, ['partially_applied'])
        _check(_run(first, second), 100 - 5.4, ['applied_from_prior_year'])


def test_shares_sold_before_are_not_counted_again():
    """Zwei Käufe derselben Sekunde, Lots ohne ID, Steuer nur auf 40 Stück.

    Nur die Lots des Vorjahres zeigen, dass diese 40 schon verkauft sind.
    """
    def years(sold):
        return ((2023, _buy(quantity=40) + _buy(quantity=60, tid='9')
                 + _trade('2', 'SELL', '2023-06-01', -sold, 100)
                 + _lot('2023-06-01', sold, ''), _daily_tax(40)),
                (2024, _trade('3', 'SELL', '2024-06-03', sold - 100, 100)
                 + _lot('2024-06-03', 100 - sold, ''), ''))
    _check(_run(*years(40)), 100, [])
    _check(_run(*years(10)), 100 - 9 * 30 / 40, ['applied_from_prior_year'])


def test_partial_sale_before_a_split():
    """40 von 100 verkauft, dann Split 2:1: Der Rest sind 120 Stücke."""
    first = (2023, _buy() + _sell('2023-06-01', 40), _tax())
    second = (2024, _sell('2024-05-05', 120, tid='3') + _split(), '')
    _check(_run(first, second), 100 - 5.4, ['applied_from_prior_year'])


def test_lots_of_the_prior_year_only_serve_the_tax():
    """Ohne TTAX rechnet das Steuerjahr mit und ohne diese Lots gleich."""
    def dollar_trades(text):
        return _in_dollar(text).replace('fxRateToBase="1"', 'fxRateToBase="0.9"')
    sold_before = _trade('2', 'SELL', '2023-06-01', -40, 100)
    lots = _lot('2023-06-01', 40, '1')
    second = (2024, dollar_trades(_sell('2024-05-05', 120, tid='3')) + _split(),
              RATES)
    for bases in ({}, {2023: 'USD'}, {2024: 'USD'}, {2023: 'USD', 2024: 'USD'}):
        reports = []
        for prior_lots in ('', lots):
            files = {'closed_lots.csv': None, 'prior_closed_lots.csv': None}
            first = (2023, dollar_trades(_buy() + sold_before + prior_lots), RATES)
            reports.append(_run(first, second, bases=bases, files=files))
            assert [lot['quantity'] for lot in files['closed_lots.csv']] == ['120']
            assert len(files['prior_closed_lots.csv']) == bool(prior_lots)
        without, with_lots = reports
        assert abs(without['fx_correction_total']) > 1
        assert with_lots == without
        assert collect_notices(with_lots) == collect_notices(without)


def test_tax_on_shares_not_sold_this_year_is_not_mentioned():
    bought = (2023, _buy(), _tax())
    _check(_run(bought, (2024, '', '')), 0, [])
    sold_before = (2023, _buy() + _sell('2023-06-01'), _tax())
    again = _buy('2024-02-05', tid='7') + _sell(
        '2024-05-06', opened='2024-02-05', tid='8', buy='7')
    _check(_run(sold_before, (2024, again, '')), 100, [])


def test_tax_without_matching_purchase_is_a_review_case():
    report = _run((2023, _buy(), _tax('2023-02-07')), (2024, _sell('2024-05-05'), ''))
    audit = _check(report, 100, ['unmatched'])
    assert audit['unmatched_count'] == 1
    assert 'kein_eindeutiger_trade' == audit['details'][0]['reason']
    body = _review_notice(report)
    assert '-9,00 EUR' in body and 'TTAX-Gründe' in body
    assert '1 TTAX-Buchung(en) aus einem Vorjahr' in body


def test_sale_under_an_unrelated_contract_number_is_a_review_case():
    """Umtausch ohne Split: Das Lot nennt den Kauf, aber eine andere conid."""
    sale = _sell('2024-05-05').replace('conid="77"', 'conid="88"')
    bought = (2023, _buy(), _tax())
    report = _run(bought, (2024, sale, ''))
    audit = _check(report, 100, ['unmatched'])
    assert audit['details'][0]['reason'] == 'kontraktnummer_gewechselt'
    assert '-9,00 EUR' in _review_notice(report)


def test_new_contract_number_between_two_sales_is_a_review_case():
    """Ein Teil unter der alten conid verkauft, der Rest unter einer neuen.

    Die Buchung zählt ganz oder gar nicht; der Rest darf nicht still fehlen.
    """
    renamed = _trade('4', 'SELL', '2024-08-01', -60, 100)
    bought = (2023, _buy(), _tax())
    lot = _lot('2024-08-01', 60, '1')
    two_buys = (2023, _buy(quantity=30) + _buy('2023-02-03', 70, tid='9'),
                _daily_tax(100))
    for first, sold, second_lot in (
            (bought, 40, lot),
            (two_buys, 30, _lot('2024-08-01', 60, '9'))):
        second = (2024, _sell('2024-05-05', sold)
                  + (renamed + second_lot).replace('conid="77"', 'conid="88"'), '')
        report = _run(first, second)
        audit = _check(report, 200, ['unmatched'])
        assert audit['details'][0]['reason'] == 'kontraktnummer_gewechselt'
        assert '-9,00 EUR' in _review_notice(report)


def test_missing_older_year_is_named_in_the_review_case():
    """40 Stück aus 2022 ohne Export, 50 aus dem besteuerten Kauf 2023."""
    bought = (2023, _buy(), _tax())
    sold = (2024, _trade('2', 'SELL', '2024-05-05', -90, 100)
            + _lot('2024-05-05', 40, '0', opened='2022-03-01')
            + _lot('2024-05-05', 50, '1'), '')
    report = _run(bought, sold)
    audit = _check(report, 100, ['unmatched'])
    assert (audit['details'][0]['reason']
            == 'closed_lot_abdeckung_unvollstaendig')
    assert 'diese XML mit hochladen' in _review_notice(report)
    older = (2022, _buy('2022-03-01', 40, tid='0'), '')
    _check(_run(older, bought, sold), 100 - 4.5, ['applied_from_prior_year'])


def _split(text='SPLIT 2 FOR 1', conids=(('77', 100),)):
    """Kapitalmaßnahme im Januar 2024, je conid eine Zeile mit Stückzahl."""
    return '</Trades><CorporateActions>' + ''.join(
        '<CorporateAction ' + STOCK.replace('conid="77"', f'conid="{conid}"')
        + f'type="FS" actionDescription="TTE(FR0000120271) {text} '
        f'(TTE, TTE, FR0000120271)" dateTime="2024-01-10 20:25:00" '
        f'reportDate="2024-01-10" quantity="{quantity}" actionID="55" '
        f'transactionID="9{conid}" />' for conid, quantity in conids
    ) + '</CorporateActions><Trades>'


def test_split_after_the_purchase_keeps_the_share():
    """Nach einem Split 2:1 sind 100 verkaufte Stücke die Hälfte des Kaufs."""
    sold = (2024, _sell('2024-05-05', 100) + _split(), '')
    _check(_run((2023, _buy(), _tax()), sold), 100 - 4.5,
           ['applied_from_prior_year'])


def test_split_without_known_ratio_is_a_review_case():
    sold = (2024, _sell('2024-05-05', 100) + _split('FORWARD SPLIT'), '')
    audit = _check(_run((2023, _buy(), _tax()), sold), 100, ['unmatched'])
    assert audit['details'][0]['reason'] == 'split_verhaeltnis_fehlt'


def test_split_with_a_new_contract_number_keeps_the_tax():
    sale = _sell('2024-05-05', 200).replace('conid="77"', 'conid="88"')
    sold = (2024, sale + _split(conids=(('77', -100), ('88', 200))), '')
    _check(_run((2023, _buy(), _tax()), sold), 91, ['applied_from_prior_year'])


def test_dollar_account_without_rates_is_a_review_case():
    """Konto 2023 in USD ohne Wechselkurse, 2024 in Euro: kein Abbruch."""
    report = _run((2023, _in_dollar(_buy()), _in_dollar(_tax())),
                  (2024, _in_dollar(_sell('2024-05-05')), ''),
                  bases={2023: 'USD'})
    audit = _check(report, 100, ['unmatched'])
    assert audit['details'][0]['reason'] == 'wechselkurs_fehlt'
    body = _review_notice(report)
    assert 'kein Wechselkurs' in body and '-9,00 USD' in body
    assert 'mit hochladen' not in body


def test_change_of_the_base_currency_in_both_directions():
    """40 von 100 Stück im Vorjahr verkauft, Steuer 9 in der alten Basis."""
    def years(tax):
        return ((2023, _in_dollar(_buy() + _sell('2023-06-01', 40)), tax),
                (2024, _in_dollar(_sell('2024-05-05', 60, tid='3')), RATES))
    # 9 USD zum Kurs des Kauftags (0,9), nicht zu dem des Verkaufs (0,8).
    _check(_run(*years(_in_dollar(_tax())), bases={2023: 'USD'}),
           100 - 9 * 0.9 * 0.6, ['applied_from_prior_year'])
    # 9 EUR bleiben 9 EUR; der Gewinn von 100 USD zählt 80 EUR.
    _check(_run(*years(_tax()), bases={2024: 'USD'}),
           80 - 9 * 0.6, ['applied_from_prior_year'])


def test_booking_on_both_levels_without_id_counts_once():
    _check(_run((2023, _buy(), _tax(tid='')), (2024, _sell('2024-05-05'), '')),
           91, ['applied_from_prior_year'])


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_'):
            test()
