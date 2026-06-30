
import aiohttp
import asyncio
import time
import signal
import logging
import os
from datetime import timedelta
from typing import Callable
from .ratelimiting import NoRateLimiter

# Threshold in seconds to warn about requests lagging behind target rate.
LAG_WARN_DURATION = 1.0

class AsyncHTTPExecuter:
    """
    An implementation of an async HTTP executer class with rate limiting and
    concurrency control.
    """
    def __init__(self, async_http_func: Callable[[aiohttp.ClientSession], None], rate_limiter=NoRateLimiter(), max_concurrency=12):
        """
        Creates a new executer.
        :param async_http_func: A callable function that takes aiohttp.ClientSession to use to perform request.
        :param rate_limiter: Rate limiter object to use, defaults to NoRateLimiter.
        :param max_concurrency: Maximum number of concurrent requests, defaults to 12.
        """
        self.async_http_func = async_http_func
        self.rate_limiter = rate_limiter
        self.max_concurrency = max_concurrency
        self.max_lag_warn = timedelta(seconds=5).seconds
        self.terminate = False
        # Hard ceiling: never allow more than this many in-flight (safety valve).
        # When rate limiter is set above server capacity, tasks pile up.
        # 50K is high enough to drain any Azure token bucket, low enough to not crash.
        self.abs_max_concurrency = int(os.environ.get("BENCH_ABS_MAX_CONCURRENCY", "50000"))

    def run(self, call_count=None, duration=None):
        """
        Runs the executer. If call_count and duration not specified, it will run until cancelled.
        :param call_count: Number of calls to execute, default infinite.
        :param duration: Duration in second for the run, default infinite.
        """
        asyncio.run(self._run(call_count=call_count, duration=duration))

    async def _run(self, call_count=None, duration=None):
        orig_sigint_handler = signal.signal(signal.SIGINT, self._terminate)
        orig_sigterm_handler = signal.signal(signal.SIGTERM, self._terminate)
        # disable all TCP limits for highly parallel loads
        conn = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=conn) as session:
            start_time = time.time()
            calls_made = 0
            request_tasks = set()
            while (call_count is None or calls_made < call_count) and (duration is None or (time.time() - start_time) < duration) and not self.terminate:
                async with self.rate_limiter:
                    # Soft limit: log a warning when we exceed the requested concurrency.
                    # We do NOT block here — that would couple send rate to completion rate
                    # and prevent triggering Azure rate limits above server capacity.
                    if len(request_tasks) > self.max_concurrency:
                        if len(request_tasks) > self.abs_max_concurrency:
                            # Hard ceiling: wait to avoid OOM / port exhaustion.
                            wait_start_time = time.time()
                            _, crs_pending = await asyncio.wait(request_tasks, return_when=asyncio.FIRST_COMPLETED)
                            request_tasks = crs_pending
                            waited = time.time() - wait_start_time
                            if waited > LAG_WARN_DURATION:
                                logging.warning(f"hit abs_max_concurrency={self.abs_max_concurrency}, waited {round(waited, 3)}s")
                        elif len(request_tasks) % 1000 == 0:
                            # Log every 1000 in-flight so we can verify the fix is working.
                            logging.warning(f"NO-BLOCK MODE: {len(request_tasks)} requests in-flight (rate limiter pacing, NOT blocking)")
                    v = asyncio.create_task(self.async_http_func(session))
                    request_tasks.add(v)
                    calls_made += 1

            if len(request_tasks) > 0:
                logging.info(f"waiting for {len(request_tasks)} requests to drain")
                await asyncio.wait(request_tasks)

        signal.signal(signal.SIGINT, orig_sigint_handler)
        signal.signal(signal.SIGTERM, orig_sigterm_handler)

    def _terminate(self, *args):
        if not self.terminate:
            logging.warning("got terminate signal, draining. signal again to exit immediately.")
            self.terminate = True
        else:
            logging.info("forcing program exit")
            os._exit(0)
