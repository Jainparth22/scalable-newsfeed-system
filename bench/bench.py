"""Measures the fan-out trade-off on this machine:  python -m bench.bench"""
import platform
import statistics
import tempfile
import time
from pathlib import Path

from app.feed import FeedService


def ms(fn, repeat):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000)
    return statistics.median(samples)


def service(name):
    feed = FeedService(str(Path(tempfile.mkdtemp()) / f"{name}.db"), celebrity_threshold=10 ** 9)
    feed.init(seed=False)
    return feed


def add_users(feed, n):
    with feed.db(write=True) as conn:
        conn.executemany("INSERT INTO users VALUES (?, ?)",
                         [(f"u{i:06}", "x") for i in range(n)])


print(f"{platform.system()} python={platform.python_version()} (medians of 5 runs)")
print("\nCost of publishing one post with fan-out-on-write")
for followers in (10, 1000, 10000):
    feed = service("w")
    add_users(feed, followers + 1)
    with feed.db(write=True) as conn:
        conn.executemany("INSERT INTO follows VALUES (?, 'u000000')",
                         [(f"u{i:06}",) for i in range(1, followers + 1)])

    def publish():
        feed.create_post("u000000", "x")
        feed.drain()

    print(f"  followers={followers:<6} {ms(publish, 5):8.1f} ms")

print("\nCost of loading a feed (20 posts per followed author)")
for following in (10, 100, 1000):
    feed = service("r")
    add_users(feed, following + 1)
    now = time.time()
    with feed.db(write=True) as conn:
        for i in range(1, following + 1):
            conn.execute("INSERT INTO follows VALUES ('u000000', ?)", (f"u{i:06}",))
            posts = [(f"{i}-{j}", f"u{i:06}", "x", now - j * 60 - i, "write") for j in range(20)]
            conn.executemany("INSERT INTO posts VALUES (?, ?, ?, ?, ?)", posts)
            conn.executemany("INSERT INTO feed_items VALUES ('u000000', ?, ?)",
                             [(p[0], p[3]) for p in posts])
    results = {s: ms(lambda s=s: feed.feed("u000000", s), 5) for s in ("write", "read")}
    print(f"  following={following:<5} precomputed={results['write']:6.1f} ms  "
          f"merge-on-read={results['read']:6.1f} ms")
