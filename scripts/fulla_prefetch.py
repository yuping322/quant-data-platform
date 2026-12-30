"""Overlap independent, dated requests without unbounded futures or concurrent writes."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor


def ordered_pages(client, api, requests, **common):
    """At most three whole responses in flight. Providers must opt in to shared throttling."""
    with_workers = getattr(client, "parallel_pages", False) is True
    if not with_workers:
        for params in requests:
            yield client.pages(api, **params, **common)
        return

    # map() on Python 3.12 submits the entire iterator. A slow page could
    # otherwise retain years of full-market frames or outlive a failed gate.
    waiting = deque()
    with ThreadPoolExecutor(max_workers=3) as pool:
        for params in requests:
            waiting.append(pool.submit(client.pages, api, **params, **common))
            if len(waiting) >= 3:
                yield waiting.popleft().result()
        while waiting:
            yield waiting.popleft().result()
