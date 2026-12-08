"""V1.6.4.4: offline regressions for scanner REST transport integration.

All HTTP responses and pacing delays are simulated. No live API or Telegram.
"""
import io
import json
import unittest
from contextlib import ExitStack
from email.message import Message
from unittest.mock import patch
from urllib.error import HTTPError

import scanner as s
from rest_rate_limiter import AdaptiveRestLimiter

PATH = '/openApi/swap/v3/quote/klines'
OTHER_PATH = '/openApi/swap/v2/quote/contracts'


class Clock:
    def __init__(self):
        self.now = 100.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def response(obj, retry_after=None):
    raw = io.BytesIO(json.dumps(obj).encode('utf-8'))
    raw.headers = Message()
    if retry_after is not None:
        raw.headers['Retry-After'] = str(retry_after)
    return raw


def http_error(code, retry_after=None):
    headers = Message()
    if retry_after is not None:
        headers['Retry-After'] = str(retry_after)
    return HTTPError(s.BASE + PATH, code, 'simulated', headers, None)


class RestIntegrationTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.clock = Clock()
        self.limiter = AdaptiveRestLimiter(clock=self.clock, sleep=self.clock.sleep)
        self.metrics = {}
        stack.enter_context(patch.object(s, 'REST_LIMITER', self.limiter))
        stack.enter_context(patch.object(s, 'REST_MAX_PACING_WAIT', 90.0))
        stack.enter_context(patch.object(s, 'METRICS', self.metrics))
        stack.enter_context(patch.object(s, 'event'))
        stack.enter_context(patch.object(s.time, 'sleep', self.clock.sleep))
        self.transport = stack.enter_context(patch.object(s, 'urlopen'))
        self.starts = []
        self.results = []
        self.transport.side_effect = self.send

    def send(self, req, timeout):
        self.assertEqual(timeout, 12)
        self.starts.append(self.clock())
        result = self.results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    def request(self, path=PATH):
        return s.bingx(path, symbol='BTC-USDT', interval='1h', limit=3)

    def assert_counts(self, attempts, retries, limits, failures, successes):
        self.assertEqual(self.metrics.get('rest_attempts', 0), attempts)
        self.assertEqual(self.metrics.get('rest_retries', 0), retries)
        self.assertEqual(self.metrics.get('rest_rate_limits', 0), limits)
        self.assertEqual(len(self.metrics.get('rest_request_seconds', [])), attempts)
        snap = self.limiter.snapshot()
        self.assertEqual(snap['acquired'], attempts)
        self.assertEqual(snap['rate_limit'], limits)
        self.assertEqual(snap['failure'], failures)
        self.assertEqual(snap['success'], successes)
        self.assertEqual(snap['in_flight'], 0)
        self.assertEqual(self.transport.call_count, attempts)

    def test_success_and_query(self):
        self.results = [response({'code': 0, 'data': [{'close': '10'}]})]
        self.assertEqual(self.request(), [{'close': '10'}])
        url = self.transport.call_args.args[0].full_url
        self.assertIn('symbol=BTC-USDT', url)
        self.assertIn('interval=1h', url)
        self.assertIn('limit=3', url)
        self.assert_counts(1, 0, 0, 0, 1)

    def test_shared_pacing_across_endpoints(self):
        self.results = [response({'code': 0, 'data': []}) for _ in range(2)]
        self.request(); self.request(OTHER_PATH)
        self.assertAlmostEqual(self.starts[1] - self.starts[0], 1.05)
        self.assert_counts(2, 0, 0, 0, 2)

    def test_100410_then_success(self):
        self.results = [response({'code': 100410}), response({'code': 0, 'data': []})]
        self.assertEqual(self.request(), [])
        self.assertAlmostEqual(self.starts[1] - self.starts[0], 12)
        self.assertEqual(self.clock.sleeps, [12])
        self.assert_counts(2, 1, 1, 0, 1)

    def test_repeated_100410_and_three_attempt_cap(self):
        self.results = [response({'code': 100410}) for _ in range(3)]
        with self.assertRaisesRegex(RuntimeError, 'API 100410'):
            self.request()
        self.assertEqual(self.starts, [100, 112, 136])
        self.assertEqual(self.limiter.snapshot()['cooldown_remaining_seconds'], 48)
        self.assert_counts(3, 2, 3, 0, 0)

    def test_http_429_then_success(self):
        self.results = [http_error(429), response({'code': 0, 'data': []})]
        self.request()
        self.assertEqual(self.starts, [100, 112])
        self.assert_counts(2, 1, 1, 0, 1)

    def test_http_retry_after(self):
        self.results = [http_error(429, 35), response({'code': 0, 'data': []})]
        self.request()
        self.assertEqual(self.starts, [100, 135])
        self.assert_counts(2, 1, 1, 0, 1)

    def test_api_retry_after(self):
        self.results = [response({'code': 100410}, 40), response({'code': 0, 'data': []})]
        self.request()
        self.assertEqual(self.starts, [100, 140])
        self.assert_counts(2, 1, 1, 0, 1)

    def test_long_cooldown_defers_other_endpoints(self):
        self.results = [http_error(429, 120), response({'code': 0, 'data': []})]
        for path in (PATH, OTHER_PATH):
            with self.assertRaisesRegex(RuntimeError, 'pacing wait budget exceeded'):
                self.request(path)
        self.assertEqual(self.metrics['rest_pacing_deferred'], 2)
        self.assertEqual(self.limiter.snapshot()['deferred'], 2)
        self.assertEqual(self.limiter.snapshot()['cooldown_remaining_seconds'], 120)
        self.assert_counts(1, 0, 1, 0, 0)
        self.clock.sleep(120)
        self.assertEqual(self.request(OTHER_PATH), [])
        self.assert_counts(2, 0, 1, 0, 1)

    def test_permanent_api_error_no_retry(self):
        self.results = [response({'code': 100400})]
        with self.assertRaisesRegex(RuntimeError, 'API 100400'):
            self.request()
        self.assert_counts(1, 0, 0, 1, 0)

    def test_permanent_http_error_no_retry(self):
        self.results = [http_error(403)]
        with self.assertRaisesRegex(RuntimeError, 'HTTP 403'):
            self.request()
        self.assert_counts(1, 0, 0, 1, 0)

    def test_transient_errors_retry_and_release(self):
        self.results = [http_error(503), OSError('simulated'), response({'code': 0, 'data': []})]
        self.request()
        self.assert_counts(3, 2, 0, 2, 1)
        self.assertGreaterEqual(self.starts[2] - self.starts[1], 2)

    def test_invalid_and_unexpected_responses_release_permit(self):
        self.results = [response({'code': 0}), response([]), TypeError('simulated')]
        with self.assertRaisesRegex(TypeError, 'simulated'):
            self.request()
        self.assert_counts(3, 2, 0, 3, 0)
        self.results = [response({'code': 0, 'data': []})]
        self.assertEqual(self.request(), [])
        self.assert_counts(4, 2, 0, 3, 1)


if __name__ == '__main__':
    unittest.main()
