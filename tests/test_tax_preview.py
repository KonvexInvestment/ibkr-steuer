"""Teiljahr, Positionsabgleich und Jahreswechsel. Nur synthetische Daten."""

import os
import sys
import unittest
import xml.etree.ElementTree as ET
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import calculate_tax_report as core
import extract_ibkr_data as extract
import tax_preview
import ui_model
from tests.test_ui_model import make_report


END = '2026-11-30'
EXPIRY = '2027-03-19'


def option(conid, strike, pc, qty, price, cost, root='SPX', expiry=EXPIRY):
    value = qty * price * 100
    return dict(
        assetCategory='OPT', levelOfDetail='SUMMARY', reportDate=END,
        currency='EUR', fxRateToBase='1', expiry=expiry,
        conid=str(conid), symbol=f'{root} {expiry} {pc}{strike}',
        underlyingSymbol=root, underlyingConid='100', strike=str(strike),
        putCall=pc, multiplier='100', position=str(qty), markPrice=str(price),
        positionValue=str(value), costBasisMoney=str(cost),
        fifoPnlUnrealized=str(value - cost), side='Short' if qty < 0 else 'Long',
    )


def box(expiry=EXPIRY):
    # Short box. Cash -9,900, pnl -50, premiums 10,200, close effect -10,250.
    return [
        option(1, 100, 'C', -1, 51, -5200, expiry=expiry),
        option(2, 100, 'P', 1, 2, 200, expiry=expiry),
        option(3, 200, 'C', 1, 1, 150, expiry=expiry),
        option(4, 200, 'P', -1, 51, -5000, expiry=expiry),
    ]


def butterfly():
    return [
        option(5, 90, 'C', 1, 12, 1250, 'ABC'),
        option(6, 100, 'C', -2, 6, -1300, 'ABC'),
        option(7, 110, 'C', 1, 2, 250, 'ABC'),
    ]


def sample_xml(rows, account='DEMO', start='2026-01-01', end=END, trades=True):
    response = ET.Element('FlexQueryResponse')
    statement = ET.SubElement(ET.SubElement(response, 'FlexStatements'), 'FlexStatement',
                              accountId=account, fromDate=start, toDate=end)
    ET.SubElement(statement, 'AccountInformation', accountId=account, currency='EUR')
    executions = ET.SubElement(statement, 'Trades')
    ET.SubElement(statement, 'StmtFunds')  # selected, nothing booked
    positions = ET.SubElement(statement, 'OpenPositions')
    for row in rows:
        ET.SubElement(positions, 'OpenPosition', row)
        if not trades or row['levelOfDetail'] != 'SUMMARY':
            continue
        qty = float(row['position'])
        attrs = {k: row[k] for k in (
            'assetCategory', 'conid', 'symbol', 'underlyingSymbol', 'strike', 'putCall',
            'expiry', 'multiplier', 'currency', 'fxRateToBase',
        )}
        ET.SubElement(
            executions, 'Trade', attrs, accountId=account, levelOfDetail='EXECUTION',
            tradeID=row['conid'], transactionID=row['conid'],
            underlyingConid=row['underlyingConid'], openCloseIndicator='O', transactionType='ExchTrade',
            quantity=str(qty), buySell='BUY' if qty > 0 else 'SELL',
            tradePrice=str(float(row['costBasisMoney']) / qty / 100), cost=row['costBasisMoney'],
            fifoPnlRealized='0', ibCommission='0', tradeDate=start, reportDate=start,
            dateTime=start + ' 12:00:00',
        )
    return ET.tostring(response, encoding='unicode')


def period(rows, start='2026-01-01', end=END):
    return {'open_options': rows, 'from_date': start, 'to_date': end, 'currency': 'EUR'}


def audit(rows):
    return {'audit': {'open_short_lots': [
        dict(category='OPT', conid=r['conid'], currency=r['currency'],
             date='2026-01-02', quantity=-float(r['position']),
             premium_eur=-float(r['costBasisMoney']))
        for r in rows if float(r['position']) < 0 and r['levelOfDetail'] == 'SUMMARY'
    ]}}


def context(rows, report=None):
    return tax_preview.build_context({'A': [period(rows)]}, [report or audit(rows)])


def final(amount):
    return ui_model.build_final_values(dict(
        make_report(), stocks_gain_eur=0, stocks_loss_eur=0, dividends_eur=amount,
        interest_eur=0, options_gain_eur=0, options_loss_eur=0,
        withholding_tax_eur=0), {})


class PreviewTests(unittest.TestCase):
    def test_box_and_butterfly(self):
        rows = box() + butterfly()
        rows.append(dict(rows[0], levelOfDetail='LOT'))
        ctx = context(rows)
        self.assertEqual(ctx['issues'], [])
        self.assertEqual([g['pattern'] for g in ctx['groups']], ['Box Spread', 'Long Call Butterfly'])
        group, fly = ctx['groups']
        self.assertEqual(group['cash'], -9900)
        self.assertEqual(group['pnl'], -50)
        self.assertEqual(group['premium'], 10200)
        self.assertEqual(group['delta'], -10250)
        self.assertEqual(fly['delta'], -1300)
        self.assertEqual(fly['pnl'], 0)
        # No partial box, no duplicated leg in the combined scenario.
        sim = tax_preview.compare(final(11000), ctx, {'groups': [1], 'legs': [0, 5]})
        self.assertEqual(len(sim['chosen']), 3)
        self.assertEqual(sim['delta'], -1300)
        sim = tax_preview.compare(final(11000), ctx, {'groups': [0, 1]})
        self.assertEqual(sim['scenario']['balance'], 0)
        self.assertEqual(sim['scenario']['offset'], 11000)
        self.assertEqual(sim['scenario']['excess'], 550)
        self.assertEqual(sim['scenario']['difference'], -2901.25)

    def test_fx_gap_is_always_a_caution(self):
        # compare() itself guarantees the caution, whoever calls it.
        ctx = context(box() + butterfly())
        gap = dict(final(11000), fx_incomplete=True)
        result = tax_preview.compare(gap, ctx, {})
        self.assertEqual(result['cautions'], [tax_preview.FX_CAUTION])
        self.assertEqual(result['booked']['taxable'], 11000)
        result = tax_preview.compare(gap, ctx, {}, fx_caution='FX ungeklärt (Konto A)')
        self.assertEqual(result['cautions'], ['FX ungeklärt (Konto A)'])
        self.assertEqual(tax_preview.compare(final(11000), ctx, {})['cautions'], [])

    def test_pending_box_settles_only_once(self):
        ctx = context(box('2026-12-18') + butterfly())
        self.assertEqual(len(ctx['groups']), 1)
        self.assertEqual(ctx['pending'][0]['settlement'], -10350)
        result = tax_preview.compare(final(11000), ctx, {'groups': [0]})
        self.assertEqual(result['booked']['taxable'], 11000)
        self.assertEqual(result['baseline']['taxable'], 650)
        self.assertEqual(result['scenario']['offset'], 650)
        self.assertEqual(result['scenario']['excess'], 650)

    def test_incomplete_pending_box_keeps_only_booked_estimate(self):
        rows = box('2026-12-18') + butterfly()
        rows[1]['markPrice'] = ''
        result = tax_preview.compare(final(11000), context(rows), {'groups': [0]})
        self.assertTrue(result['settlement_unknown'])
        self.assertEqual(result['booked']['taxable'], 11000)
        self.assertIsNone(result['scenario'])
        self.assertEqual(result['candidates'], [])

    def test_other_strikes_and_trading_classes(self):
        extra = option(8, 205, 'C', 1, 1, 100)
        rows = box() + [extra]
        self.assertEqual([g['pattern'] for g in context(rows)['groups']], ['Box Spread', 'Long Call'])
        rows[0]['symbol'] = 'SPXW 270319C100'
        self.assertFalse(any(g['is_box'] for g in context(rows)['groups']))
        rows = box()
        rows[0].update(position='-2', markPrice='25.5')
        self.assertIn("nicht eindeutig", context(rows)['issues'][0])
        self.assertFalse(context(rows)['groups'])

    def test_incomplete_group_never_becomes_a_suggestion(self):
        for changes in (dict(fifoPnlUnrealized='800'), dict(markPrice='NaN'),
                        dict(costBasisMoney=''), dict(positionValue='0'),
                        dict(currency=''), dict(multiplier=''),
                        dict(currency='USD', fxRateToBase=''), dict(reportDate='2026-09-10'),
                        dict(levelOfDetail='LOT'), dict(conid='')):
            rows = box()
            rows[0].update(**changes)
            ctx = context(rows, audit(box()))
            self.assertTrue(ctx['issues'], changes)
            self.assertFalse(ctx['groups'], changes)
        self.assertFalse(context(box() * 2)['groups'])
        # Missing opening with a gap at the start: never a suggestion.
        late = tax_preview.build_context({'A': [period(box(), start='2026-03-02')]},
                                         [audit([])])
        self.assertIn("Eröffnungsverkauf", late['issues'][0])
        self.assertFalse(late['groups'])
        rows = box()
        report = audit(rows)
        report['audit']['open_short_lots'][0]['quantity'] = 2
        self.assertFalse(context(rows, report)['groups'])

    def test_fx_and_prior_short(self):
        row = dict(box()[0], currency='USD', fxRateToBase='0.8')
        report = audit([row])
        report['audit']['open_short_lots'][0].update(date='2025-11-25', premium_eur=0)
        group = context([row], report)['groups'][0]
        self.assertEqual(group['delta'], -4080)
        self.assertEqual(group['pnl'], 80)
        self.assertEqual(group['premium'], 0)
        for src, dst, rate in [('USD', 'EUR', '0.8'), ('EUR', 'USD', '1.25')]:
            latest = dict(period([row]), currency='USD', rates=[
                dict(reportDate=END, fromCurrency=src, toCurrency=dst, rate=rate),
            ])
            ctx = tax_preview.build_context({'A': [latest]}, [report])
            self.assertEqual(ctx['groups'][0]['delta'], -4080)
        self.assertEqual(core.usd_conversion_rates([dict(
            reportDate=END, fromCurrency='EUR', toCurrency='USD', rate='nan')], 2026), {})

    def test_coverage_and_no_stale_positions(self):
        history = period(box(), '2025-01-01', '2025-12-31')
        q1 = period(box(), '2026-01-02', '2026-03-31')
        rest = period([], '2026-04-01', '2026-12-31')
        accounts = {'A': [history, q1, rest]}
        self.assertIsNone(tax_preview.build_context(accounts, [audit([])]))
        rest.update(from_date='2026-05-01', open_options=None)
        ctx = tax_preview.build_context(accounts, [audit([])])
        self.assertTrue(ctx['warnings'])
        self.assertIn('01.04.2026 bis 30.04.2026', ctx['warnings'][0])
        self.assertFalse(ctx['groups'])
        self.assertTrue(ctx['issues'])
        accounts['B'] = [period(box())]
        ctx = tax_preview.build_context(accounts, [audit([]), audit(box())])
        self.assertEqual(len(ctx['warnings']), 2)
        self.assertEqual([g['account'] for g in ctx['groups']], ['B'])

    def test_account_opening_and_year_end_weekend(self):
        opened = dict(period([], '2023-04-03', '2023-12-29'), opened='20230403')
        self.assertIsNone(tax_preview.build_context({'A': [opened]}, [audit([])]))
        opened.update(to_date='2023-11-30')
        ctx = tax_preview.build_context({'A': [opened]}, [audit([])])
        self.assertFalse(ctx['warnings'])

    def test_no_tax_effect_when_income_already_offset(self):
        ctx = context(box())
        sim = tax_preview.compare(final(0), ctx, {'groups': [0]})
        self.assertEqual(sim['candidates'], [])
        self.assertEqual(sim['scenario']['difference'], 0)
        self.assertEqual(sim['scenario']['excess'], 10250)
        self.assertEqual(tax_preview.compare(final(12000), ctx, {})['candidates'], [0])
        # An open Prüffall is shown next to the estimate, it does not hide it.
        warned = tax_preview.compare(final(12000), ctx, {}, ['Fondsart bestätigen'])
        self.assertEqual(warned['cautions'], ['Fondsart bestätigen'])
        self.assertEqual(warned['booked'], tax_preview.compare(final(12000), ctx, {})['booked'])
        self.assertEqual(warned['candidates'], [0])

    def test_candidates_list_every_reducing_group_by_saving(self):
        result = tax_preview.compare(final(12000), context(box() + butterfly()), {})
        diffs = [result['groups'][i]['scenario']['difference']
                 for i in result['candidates']]
        self.assertEqual(len(diffs), 2)
        self.assertTrue(all(d < 0 for d in diffs))
        self.assertEqual(diffs, sorted(diffs))
        december = tax_preview.compare(
            final(12000), context(box('2026-12-18') + butterfly()), {})
        self.assertEqual(
            [december['groups'][i]['pattern'] for i in december['candidates']],
            ['Long Call Butterfly'])

    def test_close_all_is_the_joint_effect_with_deadline(self):
        ctx = context(box() + butterfly())
        result = tax_preview.compare(final(9000), ctx, {})
        joint = tax_preview.compare(final(9000), ctx, {'groups': result['candidates']})
        single = sum(result['groups'][i]['scenario']['difference']
                     for i in result['candidates'])
        # Income caps the joint effect below the sum of the single rows.
        self.assertEqual(result['close_all']['difference'], joint['scenario']['difference'])
        self.assertEqual(result['close_all']['difference'], -2373.75)
        self.assertLess(single, result['close_all']['difference'])
        self.assertAlmostEqual(result['close_all_cash'], joint['cash'])
        self.assertEqual(ctx['stichtag'], END)
        self.assertEqual(result['deadline'], '2026-12-30')
        # A statement past the deadline leaves only the last trading day.
        late = tax_preview.compare(final(9000), dict(ctx, stichtag='2028-12-29'), {})
        self.assertIsNone(late['deadline'])
        none = tax_preview.compare(final(0), ctx, {})
        self.assertEqual(none['candidates'], [])
        self.assertIsNone(none['close_all'])

    def test_close_deadline_leaves_a_settlement_day(self):
        # Thursday, Friday, Sunday and Monday as 31 December.
        for year, day in ((2026, 30), (2027, 30), (2028, 28), (2029, 28)):
            with self.subTest(year=year):
                self.assertEqual(tax_preview.close_deadline(year), date(year, 12, day))

    def test_position_label(self):
        def group(legs, pattern, is_box=False):
            return {'trading_class': 'X', 'pattern': pattern, 'is_box': is_box,
                    'legs': [{'qty': q, 'pc': pc, 'strike': k} for q, pc, k in legs]}
        label = tax_preview.position_label
        self.assertEqual(label(group([(-1, 'P', 50.0)], 'Short Put')), 'X Put 50 short')
        self.assertEqual(label(group([(-3, 'P', 20.0)], 'Short Put')), 'X 3× Put 20 short')
        self.assertEqual(label(group([(-1, 'P', 1.2), (1, 'C', 1.25)], 'Optionsgruppe')),
                         'X Put 1,20 short, Call 1,25 long')
        self.assertEqual(label(group([(-1, 'P', 40.0), (1, 'P', 45.0)], 'Bear Put Spread')),
                         'X Bear Put Spread: Put 40 short, Put 45 long')
        self.assertEqual(label(group([(1, 'C', 2.375)], 'Long Call')), 'X Call 2,375 long')
        legs = [(1, 'C', 1.0), (-1, 'C', 2.0), (1, 'C', 3.0), (-1, 'P', 4.0)]
        self.assertEqual(label(group(legs, 'Optionsgruppe')), 'X Optionsgruppe aus 4 Legs')
        self.assertEqual(label(group(legs, 'Box Spread', True)), 'X Box Spread 1/4')
        legs = [(2, 'P', 30.0), (-2, 'P', 35.0), (-2, 'C', 50.0), (2, 'C', 55.0)]
        self.assertEqual(label(group(legs, 'Iron Condor')), 'X 2× Iron Condor 30/35/50/55')
        legs = [(1, 'P', 30.0), (-1, 'P', 40.0), (-1, 'C', 40.0), (1, 'C', 50.0)]
        self.assertEqual(label(group(legs, 'Iron Butterfly')), 'X Iron Butterfly 30/40/50')
        legs = [(3, 'C', 100.0), (-3, 'P', 100.0), (-3, 'C', 200.0), (3, 'P', 200.0)]
        self.assertEqual(label(group(legs, 'Box Spread', True)), 'X 3× Box Spread 100/200')
        legs = [(2, 'C', 5000.0), (-2, 'P', 5000.0), (-2, 'C', 5100.0), (2, 'P', 5100.0),
                (2, 'C', 5400.0), (-2, 'P', 5400.0), (-2, 'C', 5500.0), (2, 'P', 5500.0)]
        self.assertEqual(label(group(legs, 'Box Spread', True)),
                         'X Box Spreads aus 8 Legs 5000/5100/5400/5500')
        legs = [(1, 'P', 99.9375), (-1, 'P', 100.0625), (-1, 'C', 100.1875), (1, 'C', 100.3125)]
        self.assertEqual(label(group(legs, 'Iron Condor')),
                         'X Iron Condor 99,9375/100,0625/100,1875/100,3125')
        self.assertEqual(label(group([(1, 'P', 100.0625)], 'Long Put')), 'X Put 100,0625 long')
        legs = [(3, 'P', 6750.0), (-6, 'P', 6900.0), (3, 'P', 7000.0)]
        self.assertEqual(label(group(legs, 'Put Broken-Wing Butterfly')),
                         'X Put Broken-Wing Butterfly: 3× Put 6750 long, '
                         '6× Put 6900 short, 3× Put 7000 long')

    def test_strategy_names(self):
        # Exact structures only, one expiry per group; legs in any order.
        def name(*legs):
            return tax_preview._pattern(
                [{'qty': q, 'pc': pc, 'strike': float(k)} for q, pc, k in legs])
        cases = {
            'Short Put': [(-2, 'P', 50)],
            'Long Call': [(1, 'C', 50)],
            'Bull Put Spread': [(1, 'P', 40), (-1, 'P', 45)],
            'Bear Put Spread': [(-1, 'P', 40), (1, 'P', 45)],
            'Bull Call Spread': [(3, 'C', 40), (-3, 'C', 45)],
            'Bear Call Spread': [(-1, 'C', 40), (1, 'C', 45)],
            'Put Ratio Spread': [(-4, 'P', 40), (2, 'P', 45)],
            'Call Ratio Spread': [(1, 'C', 40), (-2, 'C', 45)],
            'Put Backspread': [(2, 'P', 40), (-1, 'P', 45)],
            'Call Backspread': [(-1, 'C', 40), (2, 'C', 45)],
            'Short Straddle': [(-1, 'P', 50), (-1, 'C', 50)],
            'Long Strangle': [(1, 'P', 45), (1, 'C', 55)],
            'Short Strangle': [(-10, 'P', 5400), (-10, 'C', 6200)],
            'Long Guts': [(1, 'C', 45), (1, 'P', 55)],
            'Long Strip': [(2, 'P', 50), (1, 'C', 50)],
            'Short Strap': [(-1, 'P', 50), (-2, 'C', 50)],
            'Long Call Butterfly': [(5, 'C', 600), (-10, 'C', 620), (5, 'C', 640)],
            'Short Put Butterfly': [(-1, 'P', 90), (2, 'P', 100), (-1, 'P', 110)],
            'Put Broken-Wing Butterfly': [(3, 'P', 6750), (-6, 'P', 6900), (3, 'P', 7000)],
            'Short Call Broken-Wing Butterfly': [(-1, 'C', 90), (2, 'C', 100), (-1, 'C', 120)],
            'Jade Lizard': [(-1, 'P', 95), (-1, 'C', 105), (1, 'C', 110)],
            'Big Lizard': [(-1, 'P', 100), (-1, 'C', 100), (1, 'C', 105)],
            'Reverse Jade Lizard': [(1, 'P', 93), (-1, 'P', 95), (-1, 'C', 105)],
            'Reverse Big Lizard': [(1, 'P', 95), (-1, 'P', 100), (-1, 'C', 100)],
            'Long Put Condor': [(1, 'P', 90), (-1, 'P', 95), (-1, 'P', 105), (1, 'P', 110)],
            'Short Call Condor': [(-1, 'C', 90), (1, 'C', 95), (1, 'C', 105), (-1, 'C', 110)],
            'Iron Condor': [(2, 'P', 2300), (-2, 'P', 2350), (-2, 'C', 2800), (2, 'C', 2850)],
            'Reverse Iron Condor': [(-1, 'P', 90), (1, 'P', 95), (1, 'C', 105), (-1, 'C', 110)],
            'Iron Butterfly': [(1, 'P', 90), (-1, 'P', 100), (-1, 'C', 100), (1, 'C', 110)],
            'Long Iron Butterfly': [(-1, 'P', 90), (1, 'P', 100), (1, 'C', 100), (-1, 'C', 110)],
        }
        for expected, legs in cases.items():
            with self.subTest(expected):
                self.assertEqual(name(*legs), expected)
                self.assertEqual(name(*reversed(legs)), expected)
        unnamed = [
            [(1, 'P', 40), (1, 'P', 45)],                      # two longs
            [(1, 'P', 40), (-3, 'P', 45)],                     # 1:3
            [(-2, 'C', 40), (1, 'C', 45)],                     # short below long, 2:1
            [(2, 'C', 110), (-1, 'C', 120)],                   # 2:1 inside, ZEBRA unproven
            [(-1, 'P', 40), (2, 'P', 45)],                     # same for puts
            [(1, 'P', 50), (-1, 'C', 50)],                     # synthetic, no box
            [(1, 'P', 45), (2, 'C', 55)],                      # strangle 1:2
            [(1, 'C', 90), (-2, 'C', 100), (2, 'C', 110)],     # 1:2:2
            [(1, 'C', 90), (-1, 'C', 100), (1, 'C', 110)],     # 1:1:1
            [(-1, 'P', 105), (-1, 'C', 95), (1, 'C', 110)],    # put above call
            [(-1, 'P', 95), (-1, 'C', 105), (1, 'C', 100)],    # wing inside
            [(1, 'P', 90), (-1, 'P', 105), (-1, 'C', 95), (1, 'C', 110)],  # crossed
            [(1, 'P', 90), (-2, 'P', 95), (-1, 'C', 105), (1, 'C', 110)],  # unequal
            [(1, 'C', 90), (-1, 'C', 95), (1, 'C', 105), (-1, 'C', 110)],  # alternating
            [(1, 'C', 90), (-1, 'C', 95), (1, 'C', 100), (-1, 'C', 105), (1, 'C', 110)],
        ]
        for legs in unnamed:
            with self.subTest(legs=legs):
                self.assertEqual(name(*legs), tax_preview.UNNAMED)

    def test_prior_year_shorts_are_compared_with_a_hint(self):
        none = {'audit': {'open_short_lots': []}}
        # Export from 1 January without the opening sales: opened earlier.
        ctx = tax_preview.build_context({'A': [period(box())]}, [none])
        self.assertEqual(ctx['blockers'], [])
        self.assertEqual(ctx['issues'], [])
        note, = [w for w in ctx['warnings'] if 'vor 2026 eröffnet' in w]
        self.assertIn('2 Short-Position(en)', note)
        group, = ctx['groups']
        self.assertEqual(group['premium'], 0)
        self.assertEqual(group['delta'], -10250)  # buyback only, as with lots
        # A LOT dated in the tax year proves a missing current-year opening.
        dated = dict(box()[0], levelOfDetail='LOT', openDateTime='2026-03-02 10:00:00')
        ctx = tax_preview.build_context({'A': [period(box() + [dated])]}, [none])
        self.assertEqual(len(ctx['blockers']), 1)
        self.assertIn('Eröffnungsverkauf nicht belegt', ctx['blockers'][0])
        self.assertEqual(ctx['groups'], [])
        # Without LOT dates, a gap at the start leaves the opening unproven.
        late = period(box(), start='2026-03-02')
        ctx = tax_preview.build_context({'A': [late]}, [none])
        self.assertEqual(len(ctx['blockers']), 2)
        self.assertFalse([w for w in ctx['warnings'] if 'vor 2026 eröffnet' in w])
        # LOT dates before the year settle it despite the gap.
        old = [dict(r, levelOfDetail='LOT', openDateTime='20251103;101500')
               for r in box() if float(r['position']) < 0]
        late = period(box() + old, start='2026-03-02')
        ctx = tax_preview.build_context({'A': [late]}, [none])
        self.assertEqual(ctx['blockers'], [])
        self.assertEqual(len(ctx['groups']), 1)

    def test_prior_year_needs_dated_lots_or_no_sale_this_year(self):
        none = {'audit': {'open_short_lots': []}}

        def shorts(ctx):
            return sorted(b.split(':')[0] for b in ctx['blockers'])

        # Without LOT rows, a sale of the same contract this year may have
        # been used up by the FIFO for an older buyback: stays a caution.
        sold = dict(period(box()), short_sales=['1'])
        ctx = tax_preview.build_context({'A': [sold]}, [none])
        self.assertEqual(shorts(ctx), ['A · SPX 2027-03-19 C100'])
        note, = [w for w in ctx['warnings'] if 'vor 2026 eröffnet' in w]
        self.assertIn('1 Short-Position(en)', note)
        # A LOT without a readable date, or LOT rows that do not cover the
        # position, prove nothing.
        undated = dict(box()[0], levelOfDetail='LOT', openDateTime='')
        old = dict(box()[3], levelOfDetail='LOT', openDateTime='2025-11-03 10:00:00')
        ctx = tax_preview.build_context({'A': [period(box() + [undated, old])]}, [none])
        self.assertEqual(shorts(ctx), ['A · SPX 2027-03-19 C100'])
        rows = box()
        rows[0] = dict(rows[0], position='-2')
        part = dict(rows[0], levelOfDetail='LOT', position='-1',
                    openDateTime='2025-11-03 10:00:00')
        ctx = tax_preview.build_context({'A': [period(rows + [part])]}, [none])
        self.assertIn('A · SPX 2027-03-19 C100', shorts(ctx))
        # An account opened this year has no older positions, although its
        # statement has no gap from the opening on.
        new = dict(period(box(), start='2026-04-22'), opened='20260417',
                   funded='20260422')
        ctx = tax_preview.build_context({'A': [new]}, [none])
        self.assertEqual(len(ctx['blockers']), 2)
        self.assertFalse([w for w in ctx['warnings'] if 'nicht im Export' in w])
        # Account dates from an earlier file of the year still count.
        first = dict(period([], start='2026-04-22', end='2026-06-30'),
                     opened='20260417', funded='20260422')
        second = period(box(), start='2026-07-01')
        ctx = tax_preview.build_context({'A': [first, second]}, [none])
        self.assertFalse([w for w in ctx['warnings'] if 'nicht im Export' in w])

    def test_long_from_earlier_year_uses_its_lot_rows(self):
        # Kauf im Vorjahr ohne dessen XML: Kauftag und Kosten stehen in den
        # LOT-Zeilen, USD wird zum EZB-Kurs des Kauftags umgerechnet.
        import calculate_tax_report as ct
        from datetime import date
        usd = dict(currency='USD', fxRateToBase='0.80')
        row = dict(option(5, 90, 'C', 2, 12, 2600, 'ABC'), **usd)
        def lot(cost, day):
            return dict(row, levelOfDetail='LOT', position='1',
                        costBasisMoney=str(cost), openDateTime=f'{day} 10:00:00')
        days = ('2025-10-14', '2025-11-04')
        lots = [lot(1200, days[0]), lot(1400, days[1])]
        ctx = context([row] + lots)
        group, = ctx['groups']
        ecb = ct.fetch_ecb_rates(2025)
        cost_eur = sum(cost * ecb[date.fromisoformat(day)]
                       for cost, day in zip((1200, 1400), days))
        self.assertAlmostEqual(group['delta'], 2400 * 0.80 - cost_eur, places=6)
        self.assertTrue(any('ohne Kauf im Export' in w and 'EZB-Referenzkurs' in w
                            for w in ctx['warnings']))
        # Mit dem Tageskurs im Export braucht es keinen Vorbehalt.
        rated = dict(period([row] + lots), rates=[
            dict(reportDate=day, fromCurrency='USD', toCurrency='EUR', rate='0.85')
            for day in days])
        ctx = tax_preview.build_context({'A': [rated]}, [audit([row])])
        self.assertAlmostEqual(ctx['groups'][0]['delta'], 2400 * 0.80 - 2600 * 0.85,
                               places=6)
        self.assertFalse(any('ohne Kauf im Export' in w for w in ctx['warnings']))
        # Der Kurs kann auch aus einem Konto außerhalb des Steuerjahres kommen.
        other = dict(rated, open_options=[])
        plain = period([row] + lots)
        ctx = tax_preview.build_context(
            {'A': [plain]}, [audit([row])], {'A': [plain], 'B': [other]})
        self.assertAlmostEqual(ctx['groups'][0]['delta'], 2400 * 0.80 - 2600 * 0.85,
                               places=6)
        # USD-Basis: USD/EUR des Kauftags aus den ConversionRates.
        dollar = dict(period([dict(row, fxRateToBase='1'),
                              *(dict(part, fxRateToBase='1') for part in lots)]),
                      currency='USD', rates=[
            dict(reportDate=day, fromCurrency='EUR', toCurrency='USD', rate=str(1 / rate))
            for day, rate in ((days[0], 0.85), (days[1], 0.85), (END, 0.80))])
        ctx = tax_preview.build_context({'A': [dollar]}, [audit([row])])
        self.assertAlmostEqual(ctx['groups'][0]['delta'], 2400 * 0.80 - 2600 * 0.85,
                               places=6)
        # Ein belegter Kauf geht vor, unvollständige Lots zählen nicht.
        report = audit([row])
        report['audit']['long_option_bases'] = [dict(
            category='OPT', conid='5', currency='USD', quantity=2, cost=2600,
            cost_eur=2000, date='2026-01-05')]
        self.assertAlmostEqual(context([row] + lots, report)['groups'][0]['delta'],
                               2400 * 0.80 - 2000, places=6)
        for broken in (lots[:1], [lots[0], dict(lots[1], openDateTime='')],
                       [lots[0], dict(lots[1], costBasisMoney='1300')]):
            ctx = context([row] + broken)
            self.assertEqual(ctx['groups'], [])
            self.assertIn('Kaufkosten oder Kaufkurs nicht belegt', ctx['issues'][0])

    def test_option_short_sales_from_executions(self):
        root = ET.fromstring(sample_xml(box()))
        statement = root.find('.//FlexStatement')
        trades = statement.find('Trades')
        ET.SubElement(trades, 'Trade', assetCategory='OPT', conid='9',
                      levelOfDetail='EXECUTION', buySell='SELL', openCloseIndicator='C')
        ET.SubElement(trades, 'Trade', assetCategory='OPT', conid='8',
                      levelOfDetail='CLOSED_LOT', buySell='SELL', openCloseIndicator='O')
        ET.SubElement(trades, 'Trade', assetCategory='OPT', conid='7',
                      levelOfDetail='EXECUTION', buySell='SELL')
        self.assertEqual(extract.extract_option_short_sales(statement), ['1', '4', '7'])

    def test_statement_gaps_respect_funding_and_closing(self):
        from datetime import date
        from ibkr_dates import statement_gaps
        # Eröffnet 17.04., erste Einzahlung 22.04.: Auszug ab 22.04. ist lückenlos.
        self.assertEqual(statement_gaps([('2025-04-22', '2025-12-31')], 2025,
                                        '20250417', '20250422'), ([], False))
        # Konto am 30.06. geschlossen: kein offenes Jahresende.
        self.assertEqual(statement_gaps([('2025-01-01', '2025-06-30')], 2025,
                                        closed='20250630'), ([], False))
        # Ein Auszug nach der Schließung erzeugt keine Lücke.
        self.assertEqual(statement_gaps(
            [('2025-01-01', '2025-06-30'), ('2025-08-01', '2025-12-31')], 2025,
            closed='20250630'), ([], False))
        gaps, open_end = statement_gaps(
            [('2025-01-01', '2025-03-31'), ('2025-07-01', '2025-12-31')], 2025)
        self.assertEqual(gaps, [(date(2025, 4, 1), date(2025, 6, 30))])
        self.assertFalse(open_end)
        self.assertEqual(statement_gaps([('2026-01-01', '2026-12-11')], 2026),
                         ([], True))
        # Auszug beginnt vor Eröffnung und Einzahlung: kein Teiljahr.
        self.assertEqual(statement_gaps([('2021-01-04', '2021-12-31')], 2021,
                                        '20210122', '20201223'), ([], False))
        # Fehlender Auszug zwischen Eröffnung und erstem Export bleibt sichtbar.
        gaps, _ = statement_gaps([('2021-04-01', '2021-12-31')], 2021, '20210122')
        self.assertEqual(gaps, [(date(2021, 1, 22), date(2021, 3, 31))])

    def test_prior_year_booking_check_uses_booking_day(self):
        statement = ET.fromstring(
            '<FlexStatement><Trades>'
            '<Trade levelOfDetail="EXECUTION" tradeDate="2025-12-29" reportDate="2026-01-02"/>'
            '<Trade levelOfDetail="CLOSED_LOT" tradeDate="2024-05-02" reportDate="2024-05-02"/>'
            '</Trades><StmtFunds>'
            '<StatementOfFundsLine activityDescription="Starting Balance" amount="0" reportDate="2025-12-31"/>'
            '</StmtFunds></FlexStatement>')
        self.assertEqual(extract._first_booking_before(statement, 2026), '')
        ET.SubElement(statement.find('StmtFunds'), 'StatementOfFundsLine',
                      activityCode='', amount='-12.5', reportDate='2025-12-31')
        self.assertEqual(extract._first_booking_before(statement, 2026), '2025-12-31')

    def test_usd_base_rate_helpers(self):
        from datetime import date
        rows = [
            dict(fromCurrency='USD', toCurrency='EUR', reportDate='2026-03-02', rate='0.9'),
            dict(fromCurrency='EUR', toCurrency='USD', reportDate='2026-03-02', rate='1.2'),
            dict(fromCurrency='EUR', toCurrency='USD', reportDate='2026-03-03', rate='1.25'),
        ]
        # Booked values only use direct quotes; the inverse EUR -> USD row of
        # a USD-base export must not enter the EUR series.
        self.assertEqual(core._daily_conversion_rates(rows, 'EUR', inverse=False),
                         {('USD', '2026-03-02'): 0.9})
        self.assertAlmostEqual(
            core._daily_conversion_rates(rows, 'EUR')[('USD', '2026-03-03')], 0.8)
        # Income dated 29.12. and booked 02.01. uses the booking day's rate
        # when the earlier year has none.
        rates = {date(2026, 1, 2): 0.9}
        row = dict(amount='100', currency='USD', date='2025-12-29',
                   reportDate='2026-01-02')
        self.assertAlmostEqual(core._stmtfund_value_eur(row, 'USD', rates), 90)
        with self.assertRaises(core.FxCurrencyError):
            core._stmtfund_value_eur(dict(row, reportDate='2025-12-29'), 'USD', rates)
        self.assertEqual(core.get_rate_for_booking(
            date(2025, 12, 29), date(2026, 1, 2), rates), 0.9)
        # Within one year a missing rate stays an error.
        with self.assertRaises(core.FxCurrencyError):
            core.get_rate_for_booking(date(2026, 3, 16), date(2026, 3, 17), rates)

    def test_compact_xml(self):
        xml = sample_xml(box()).replace(END, '20261130').replace(EXPIRY, '20270319')
        rows = extract.extract_open_options(ET.fromstring(xml))
        self.assertEqual(rows[0]['expiry'], EXPIRY)
        self.assertEqual(rows[0]['reportDate'], END)
        self.assertEqual(context(rows)['groups'][0]['pattern'], 'Box Spread')
