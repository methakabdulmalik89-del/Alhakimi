"""V1.5.6.8.1: offline RSI-6 parity against BingX chart, 2026-12-08 13:00 UTC+3.

Newest-first closes transcribed from supplied REST snapshots; the first price
is a live 14:00 snapshot, all remaining prices are closed 1h candles.
The chart references below are for 13:00 only. No network or Telegram calls.
"""
import unittest
from decimal import Decimal, localcontext
from unittest.mock import patch

import scanner as s
import ws_probe as ws

TARGET = 1796724000000  # 2026-12-08 10:00 UTC / 13:00 Yemen
TOLERANCE = 0.01  # RSI points, not percent
# symbol: (BingX chart RSI6, chart close, newest-first REST closes)
FIXTURES = {
    'BTC-USDT': ('55.52', '47544.4', '''
47859.9 47544.4 47509.4 47781.6 47589.7 47582.0 47529.5 47291.6 47040.4 46811.4
46848.6 46937.3 47400.5 47669.6 47673.4 47657.7 47637.2 47439.7 47294.3 47439.9
47595.2 46504.6 46592.9 46863.9 47570.0 47585.8 48064.7 48545.6 47843.4 48089.0
47801.5 47482.9 47170.8 47226.4 46579.1 46173.4 46404.0 45787.4 46504.9 46768.4
46672.9 46053.7 46432.5 46662.2 46394.1 45967.4 46038.8 46470.5 44957.8 44931.5
44595.9 43942.3 43987.6 43599.9 43953.3 44014.9 44130.7 43724.5 43511.4 43103.0
43061.1 42876.0 43647.2 43210.1 43181.7 43556.6 44394.6 43341.2 42246.3 42931.9
42240.9 41308.7 43442.4 44112.5 44333.0 45175.8 44822.9 44944.3 44287.2 44538.8
44103.9 44001.1 43360.0 43985.7 45473.5 45990.8 48052.8 48775.8 48767.2 48968.1
50164.3 50673.5 51127.4 51464.9 51863.0 51960.8 51103.4 51241.4 50474.8 51155.2
50590.4 51448.2 51504.5 51643.2 52026.1 51987.8 52518.7 52859.1 52825.9 53694.0
'''),
    'ETH-USDT': ('57.41', '1450.13', '''
1457.38 1450.13 1443.02 1446.04 1441.18 1452.32 1449.26 1444.32 1437.89 1428.75
1428.65 1434.21 1442.31 1452.74 1450.84 1456.44 1454.13 1454.95 1449.74 1446.96
1472.21 1450.86 1455.12 1463.77 1478.31 1483.09 1502.64 1503.39 1488.81 1488.97
1484.84 1479.69 1467.60 1469.53 1445.04 1430.85 1431.41 1425.79 1439.92 1451.27
1449.89 1443.49 1439.81 1451.21 1435.49 1424.72 1417.26 1434.73 1404.58 1411.61
1407.23 1397.00 1401.14 1390.54 1387.82 1390.97 1391.29 1368.95 1351.93 1333.26
1328.91 1319.94 1339.16 1319.19 1312.19 1330.07 1356.85 1313.24 1287.33 1310.16
1294.22 1281.19 1378.12 1398.89 1390.34 1408.72 1409.00 1405.92 1396.30 1401.33
1389.16 1386.98 1364.63 1394.08 1413.93 1406.96 1502.78 1538.07 1548.12 1540.37
1552.11 1555.01 1556.63 1565.97 1579.15 1579.81 1566.53 1568.46 1546.26 1550.21
1546.38 1554.60 1546.83 1574.01 1588.81 1589.82 1600.86 1610.92 1613.87 1632.74
'''),
    'XRP-USDT': ('64.01', '0.7957', '''
0.7978 0.7957 0.7923 0.7931 0.7905 0.7950 0.7947 0.7923 0.7875 0.7848
0.7845 0.7846 0.7868 0.7926 0.7901 0.7932 0.7884 0.7909 0.7882 0.7844
0.7976 0.7813 0.7824 0.7892 0.7986 0.8012 0.8101 0.8078 0.7888 0.7918
0.7825 0.7810 0.7764 0.7796 0.7720 0.7684 0.7694 0.7644 0.7727 0.7790
0.7736 0.7694 0.7721 0.7802 0.7779 0.7706 0.7693 0.7761 0.7468 0.7491
0.7468 0.7423 0.7481 0.7401 0.7405 0.7390 0.7428 0.7411 0.7448 0.7357
0.7376 0.7297 0.7418 0.7315 0.7324 0.7333 0.7440 0.7271 0.7094 0.7229
0.7256 0.7116 0.7351 0.7478 0.7506 0.7523 0.7474 0.7422 0.7340 0.7337
0.7192 0.7228 0.7089 0.7196 0.7348 0.7271 0.7703 0.7756 0.7748 0.7782
0.7856 0.8007 0.8023 0.8154 0.8241 0.8242 0.8165 0.8139 0.8140 0.8247
0.8298 0.8445 0.8339 0.8409 0.8499 0.8498 0.8551 0.8633 0.8501 0.8651
'''),
    'BNB-USDT': ('48.97', '449.81', '''
449.53 449.81 449.15 450.84 449.41 451.30 452.81 449.73 448.73 446.47
445.33 446.74 450.06 450.73 451.17 451.78 451.20 450.92 450.02 449.05
453.53 448.19 448.64 449.83 456.74 457.32 463.52 467.20 462.58 463.87
461.43 461.78 460.17 462.71 459.96 457.82 458.40 455.21 460.93 462.96
461.60 457.81 459.03 460.83 456.63 453.12 450.21 456.79 442.86 444.17
442.92 439.54 439.47 435.70 437.53 438.57 438.77 435.20 434.89 427.01
424.94 422.44 428.17 424.48 423.02 425.29 432.17 422.17 413.52 419.74
417.90 413.29 432.29 436.25 439.19 445.56 443.31 440.53 435.68 435.96
429.43 428.42 422.00 425.86 430.86 432.61 473.22 479.26 483.00 481.44
490.10 495.51 498.19 503.62 507.45 506.76 500.09 499.70 495.45 500.35
502.81 509.45 506.15 506.87 512.56 513.62 518.80 520.73 519.07 524.50
'''),
    'DOGE-USDT': ('58.42', '0.04895', '''
0.04903 0.04895 0.04901 0.04918 0.04875 0.04873 0.04869 0.04863 0.04828 0.04810
0.04807 0.04830 0.04855 0.04891 0.04907 0.04905 0.04905 0.04889 0.04879 0.04879
0.04950 0.04887 0.04894 0.04921 0.04983 0.05012 0.05032 0.05056 0.04994 0.05004
0.04970 0.04971 0.04930 0.04974 0.04898 0.04886 0.04900 0.04844 0.04903 0.04943
0.04941 0.04923 0.04900 0.04923 0.04905 0.04822 0.04773 0.04885 0.04682 0.04659
0.04647 0.04582 0.04615 0.04571 0.04544 0.04527 0.04535 0.04507 0.04522 0.04463
0.04453 0.04415 0.04489 0.04403 0.04385 0.04359 0.04473 0.04333 0.04225 0.04326
0.04357 0.04242 0.04469 0.04500 0.04548 0.04614 0.04623 0.04618 0.04619 0.04579
0.04531 0.04554 0.04443 0.04559 0.04702 0.04747 0.05269 0.05386 0.05402 0.05398
0.05451 0.05496 0.05469 0.05566 0.05594 0.05588 0.05517 0.05527 0.05489 0.05508
0.05538 0.05609 0.05520 0.05559 0.05610 0.05618 0.05691 0.05709 0.05639 0.05716
'''),
    'DOT-USDT': ('87.12', '0.5428', '''
0.5388 0.5428 0.5407 0.5376 0.5317 0.5320 0.5319 0.5320 0.5310 0.5280
0.5240 0.5258 0.5271 0.5271 0.5319 0.5239 0.5218 0.5189 0.5168 0.5124
0.5197 0.5129 0.5118 0.5129 0.5217 0.5206 0.5214 0.5247 0.5198 0.5210
0.5209 0.5235 0.5182 0.5234 0.5227 0.5205 0.5219 0.5188 0.5224 0.5278
0.5259 0.5216 0.5236 0.5316 0.5311 0.5288 0.5273 0.5295 0.5184 0.5176
0.5150 0.5081 0.5102 0.5070 0.5037 0.5051 0.5111 0.5085 0.5067 0.5048
0.5091 0.5041 0.5099 0.5018 0.4967 0.4969 0.5060 0.4917 0.4778 0.4865
0.4839 0.4705 0.4952 0.4993 0.5030 0.5046 0.5073 0.5069 0.5038 0.5079
0.5061 0.5020 0.4881 0.4945 0.5081 0.5091 0.5644 0.5786 0.5746 0.5672
0.5810 0.5905 0.5852 0.5938 0.5989 0.5981 0.5939 0.5957 0.5920 0.5999
0.6004 0.6168 0.6108 0.6162 0.6247 0.6247 0.6321 0.6389 0.6386 0.6548
'''),
    'ADA-USDT': ('61.92', '0.1297', '''
0.1302 0.1297 0.1296 0.1296 0.1289 0.1294 0.1294 0.1290 0.1285 0.1278
0.1278 0.1283 0.1292 0.1299 0.1304 0.1304 0.1293 0.1292 0.1287 0.1285
0.1302 0.1294 0.1297 0.1299 0.1308 0.1311 0.1317 0.1316 0.1300 0.1298
0.1295 0.1300 0.1288 0.1297 0.1283 0.1283 0.1289 0.1272 0.1285 0.1292
0.1291 0.1286 0.1289 0.1294 0.1292 0.1265 0.1261 0.1280 0.1273 0.1241
0.1246 0.1232 0.1225 0.1233 0.1220 0.1227 0.1214 0.1222 0.1225 0.1223
0.1226 0.1220 0.1204 0.1221 0.1208 0.1200 0.1205 0.1233 0.1203 0.1165
0.1184 0.1177 0.1150 0.1197 0.1206 0.1215 0.1226 0.1223 0.1215 0.1211
0.1209 0.1188 0.1186 0.1154 0.1172 0.1214 0.1221 0.1329 0.1351 0.1347
0.1346 0.1356 0.1372 0.1366 0.1381 0.1395 0.1398 0.1379 0.1382 0.1373
0.1380 0.1383 0.1405 0.1382 0.1390 0.1401 0.1404 0.1417 0.1415 0.1408
'''),
    'LINK-USDT': ('69.14', '7.498', '''
7.524 7.498 7.470 7.469 7.407 7.435 7.432 7.431 7.416 7.383
7.337 7.373 7.415 7.447 7.483 7.463 7.467 7.467 7.441 7.438
7.529 7.434 7.472 7.466 7.603 7.639 7.697 7.727 7.632 7.632
7.644 7.661 7.612 7.640 7.563 7.508 7.543 7.473 7.547 7.591
7.562 7.533 7.555 7.622 7.623 7.530 7.480 7.559 7.398 7.450
7.390 7.349 7.363 7.352 7.355 7.396 7.434 7.379 7.384 7.299
7.273 7.237 7.344 7.255 7.217 7.235 7.376 7.177 6.960 7.116
7.132 6.997 7.396 7.429 7.490 7.593 7.559 7.516 7.443 7.481
7.396 7.336 7.241 7.368 7.556 7.460 8.039 8.183 8.229 8.188
8.280 8.332 8.311 8.428 8.506 8.524 8.459 8.476 8.428 8.433
8.460 8.532 8.456 8.509 8.545 8.571 8.646 8.661 8.592 8.715
'''),
    'AVAX-USDT': ('85.07', '5.800', '''
5.785 5.800 5.758 5.727 5.680 5.697 5.683 5.645 5.602 5.576
5.569 5.562 5.569 5.626 5.644 5.639 5.632 5.627 5.616 5.609
5.671 5.604 5.610 5.637 5.715 5.729 5.778 5.823 5.778 5.779
5.760 5.767 5.726 5.752 5.689 5.653 5.668 5.629 5.667 5.716
5.697 5.672 5.674 5.728 5.708 5.615 5.598 5.642 5.513 5.507
5.492 5.435 5.446 5.418 5.410 5.425 5.470 5.442 5.437 5.383
5.351 5.301 5.371 5.323 5.277 5.300 5.399 5.270 5.143 5.216
5.214 5.095 5.357 5.421 5.445 5.515 5.480 5.458 5.415 5.437
5.360 5.354 5.238 5.293 5.436 5.407 5.849 5.948 5.941 5.909
5.947 5.988 5.981 6.055 6.106 6.129 6.066 6.066 6.029 6.052
6.043 6.138 6.073 6.121 6.170 6.162 6.223 6.272 6.232 6.313
'''),
    'SOL-USDT': ('63.24', '60.014', '''
60.317 60.014 60.020 59.876 59.480 59.853 59.873 59.646 59.293 59.127
59.067 58.953 59.115 59.178 59.294 59.517 59.503 59.620 60.014 59.924
61.293 60.886 60.896 61.483 62.191 62.126 62.752 62.594 61.674 61.719
61.369 61.738 61.397 61.667 61.043 60.719 61.159 60.579 61.491 62.225
61.928 61.646 61.789 62.396 61.693 61.065 60.703 61.418 59.956 59.869
59.381 58.915 59.250 58.496 58.734 58.660 59.150 59.070 58.846 57.294
56.585 56.155 57.200 56.536 56.194 56.170 56.915 55.711 54.138 55.291
55.132 53.917 56.426 56.697 56.797 57.575 57.767 57.531 57.005 56.935
56.248 56.200 55.081 56.118 57.569 56.506 60.681 62.269 62.099 62.428
63.923 64.238 64.285 64.856 65.955 66.088 66.621 67.090 66.571 66.985
66.981 67.718 66.833 67.414 68.074 68.170 68.645 69.219 68.735 69.829
'''),
}


def fixture_rows(symbol):
    expected, close, data = FIXTURES[symbol]
    prices = data.split()
    if len(prices) != 110 or Decimal(prices[1]) != Decimal(close):
        raise ValueError('incorrect fixture length or reference close: ' + symbol)
    # Original REST snapshots were newest first, with consecutive hourly times.
    return [dict(time=TARGET + (1-i)*s.HOUR, close=p)
            for i, p in enumerate(prices)]


def reference_rsi(rows):
    """Independent Decimal calculation using smoothed absolute movement.

    RSI = 100 * smoothed positive movement / smoothed absolute movement.
    Seed with the first six changes, then use Wilder smoothing (alpha=1/6).
    """
    with localcontext() as ctx:
        ctx.prec = 40
        prices = [Decimal(r['close']) for r in sorted(rows, key=lambda r:r['time'])]
        changes = [b-a for a,b in zip(prices, prices[1:])]
        positive = sum((max(d, Decimal(0)) for d in changes[:6]), Decimal(0)) / 6
        total = sum(abs(d) for d in changes[:6]) / 6
        for d in changes[6:]:
            positive += (max(d, Decimal(0))-positive)/6
            total += (abs(d)-total)/6
        return float(100*positive/total) if total else 50.0


class RSI6ParityTests(unittest.TestCase):
    def test_closed_chart_parity_all_ten(self):
        self.assertEqual(set(FIXTURES), set(ws.SYMBOLS_10))
        for symbol, (expected, close, _) in FIXTURES.items():
            with self.subTest(symbol=symbol):
                rows = fixture_rows(symbol)[1:]
                stamp, last, actual, count = s.validate_candles(rows, 0, TARGET+1)
                self.assertEqual((stamp, last, count), (TARGET, close, 109))
                self.assertAlmostEqual(actual, reference_rsi(rows), places=9)
                delta = abs(actual-float(expected))
                print(f'RSI6 PARITY {symbol} chart={expected} scanner={actual:.9f} '
                      f'abs_delta={delta:.9f} candles={count}', flush=True)
                self.assertLessEqual(delta, TOLERANCE)
                self.assertEqual(s.signal(actual), s.signal(float(expected)))

    def test_live_rest_snapshot_against_decimal_reference(self):
        for symbol in FIXTURES:
            with self.subTest(symbol=symbol):
                rows = fixture_rows(symbol)
                stamp, last, actual, count = s.validate_candles(rows, 0, TARGET+s.HOUR+1)
                self.assertEqual((stamp, last, count), (TARGET+s.HOUR, rows[0]['close'], 110))
                self.assertAlmostEqual(actual, reference_rsi(rows), places=9)

    def test_repeated_ws_updates_replace_current_candle(self):
        import json
        for symbol in FIXTURES:
            with self.subTest(symbol=symbol):
                rows = fixture_rows(symbol)
                current = TARGET+s.HOUR
                live_price = rows[0]['close']
                # Two synthetic updates followed by the actual REST snapshot close.
                # This is a deterministic replay, not captured live WS traffic.
                latest = {}
                report = ws.fresh_report(180, (symbol,))
                report['pilot'] = '10-symbol'
                socket = unittest.mock.Mock()
                with patch.object(ws, 'log'), patch.object(s, 'bingx', return_value=rows):
                    for i, price in enumerate((rows[1]['close'], live_price, live_price)):
                        frame = json.dumps({'code':0, 'dataType':symbol+'@kline_1h',
                            's':symbol, 'data':[{'T':current, 'c':price}]})
                        ws.handle_frame(socket, frame, report, {}, latest, current+i+1)
                    ws.validate_rest(latest, report)
                self.assertEqual(len(latest), 1)
                self.assertEqual(report['candle_frames'][symbol], 3)
                self.assertEqual(report['invalid_updates'], 0)
                self.assertEqual(report['rest'][symbol]['status'], 'ok')
                self.assertEqual(report['rest'][symbol]['history_count'], 110)
                self.assertEqual(report['valid_updates'][symbol], 1)
                self.assertAlmostEqual(report['rsi6'][symbol], reference_rsi(rows), places=9)
                socket.send.assert_not_called()

    def test_50_pilot_replay_uses_exact_200_candles(self):
        # Synthetic history for testing the 50-pilot branch's 200-candle gate.
        # Not a numerical chart comparison or a substitute for live data.
        import json
        symbol = 'BTC-USDT'
        current = TARGET+s.HOUR
        history = [dict(time=current-(199-i)*s.HOUR, close=str(100+i%13))
                   for i in range(199)]
        rest_live = dict(time=current, close='101')  # must be excluded
        latest = {}
        report = ws.fresh_report(180, (symbol,))
        report['pilot'] = '50-symbol'
        with patch.object(ws, 'log'), patch.object(s, 'bingx', return_value=history+[rest_live]) as fetch:
            for i, price in enumerate(('102','104','103','103')):
                frame = json.dumps({'code':0, 'dataType':symbol+'@kline_1h',
                    's':symbol, 'data':[{'T':current, 'c':price}]})
                ws.handle_frame(unittest.mock.Mock(), frame, report, {}, latest, current+i+1)
            ws.validate_rest(latest, report)
        self.assertEqual(report['invalid_updates'], 0)
        self.assertEqual(report['candle_frames'][symbol], 4)
        self.assertEqual(report['valid_updates'][symbol], 1)
        self.assertEqual(report['rest'][symbol]['history_count'], 200)
        self.assertEqual(report['rest'][symbol]['reference_hour'], current)
        self.assertAlmostEqual(report['rsi6'][symbol],
            reference_rsi(history+[dict(time=current, close='103')]), places=9)
        fetch.assert_called_once_with('/openApi/swap/v3/quote/klines',
            symbol=symbol, interval='1h', limit=200, endTime=current-1)

    def test_signal_thresholds_without_rounding(self):
        for value, expected in ((0,'LONG'),(4.999999,'LONG'),(5,'LONG'),
                                (5.000001,None),(97.999999,None),(98,'SHORT'),
                                (98.000001,'SHORT'),(100,'SHORT')):
            with self.subTest(value=value):
                self.assertEqual(s.signal(value), expected)

    def test_rsi_computed_extreme_zones(self):
        for end, expected in ((5-0.0001,'LONG'),(5+0.0001,None),
                              (98-0.0001,None),(98+0.0001,'SHORT')):
            with self.subTest(target=end):
                # Six price changes, one gain and one loss; the others are zero.
                # Integer-scaled construction avoids ambiguity at exact thresholds.
                gain = end * 100
                loss = (100-end)*100
                prices = [20000,20000+gain,20000+gain-loss]+[20000+gain-loss]*4
                value = s.rsi6(prices)
                self.assertAlmostEqual(value,end,places=9)
                self.assertEqual(s.signal(value),expected)


if __name__ == '__main__':
    unittest.main(verbosity=2)
