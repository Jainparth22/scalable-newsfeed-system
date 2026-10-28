from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.api import Settings, create_app
from app.feed import FeedService


class Clock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        self.now += 1
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def feed(tmp_path, clock):
    service = FeedService(str(tmp_path / "f.db"), celebrity_threshold=3, batch_size=2, clock=clock)
    service.init(seed=False)
    for user in ("author", "reader", "a", "b", "c", "d", "e"):
        service.create_user(user, user)
    return service


def texts(feed, user="reader", strategy="hybrid", **kw):
    return [p["text"] for p in feed.feed(user, strategy, **kw)["posts"]]


# ---- fan-out ----------------------------------------------------------------------
def test_write_post_is_delivered_by_the_worker_not_the_request(feed):
    feed.follow("reader", "author")
    feed.create_post("author", "p1")
    assert texts(feed, strategy="write") == []      # eventual consistency
    assert texts(feed, strategy="read") == ["p1"]
    feed.drain()
    assert texts(feed, strategy="write") == ["p1"]
    assert texts(feed) == ["p1"]


def test_celebrity_post_is_merged_at_read_time(feed):
    for user in ("reader", "a", "b"):
        feed.follow(user, "author")
    post = feed.create_post("author", "big")
    assert post["fanout_strategy"] == "read" and feed.pending() == 0
    assert texts(feed, strategy="write") == []
    assert texts(feed) == ["big"] and texts(feed, strategy="read") == ["big"]


def test_crossing_the_threshold_loses_and_duplicates_nothing(feed):
    feed.follow("reader", "author")
    feed.create_post("author", "while small")
    feed.drain()
    feed.follow("a", "author")
    feed.follow("b", "author")
    feed.create_post("author", "while famous")
    assert sorted(texts(feed)) == ["while famous", "while small"]
    feed.unfollow("a", "author")
    feed.unfollow("b", "author")
    feed.create_post("author", "small again")
    feed.drain()
    assert sorted(texts(feed)) == ["small again", "while famous", "while small"]


def test_batched_fanout_resumes_after_a_crash(tmp_path, feed, clock):
    for user in ("reader", "a", "b", "c", "d"):
        feed.follow(user, "author")
    feed.threshold = 100
    feed.create_post("author", "p")
    assert feed.fanout_step()                      # first batch of two
    assert feed.pending() == 1
    restarted = FeedService(feed.path, 100, 2, clock)  # new process, same database
    restarted.drain()
    for user in ("reader", "a", "b", "c", "d"):
        assert texts(restarted, user, "write") == ["p"]
    assert restarted.pending() == 0


def test_failed_batch_is_retried_without_duplicates(feed):
    feed.follow("reader", "author")
    feed.create_post("author", "p")
    with pytest.raises(RuntimeError):
        with feed.db(write=True) as conn:
            conn.execute("DELETE FROM outbox")
            raise RuntimeError("crash before commit")
    assert feed.pending() == 1
    feed.drain()
    feed.drain()
    assert texts(feed) == ["p"]


# ---- follow changes and deletion ----------------------------------------------------
def test_follow_backfills_and_unfollow_removes_only_that_author(feed):
    feed.create_post("author", "old")
    feed.create_post("a", "from a")
    feed.follow("reader", "a")
    feed.follow("reader", "author")
    assert sorted(texts(feed, strategy="write")) == ["from a", "old"]
    feed.unfollow("reader", "author")
    assert texts(feed) == ["from a"]


def test_deleted_post_disappears_and_only_owner_can_delete(feed):
    feed.follow("reader", "author")
    post = feed.create_post("author", "oops")
    feed.drain()
    assert not feed.delete_post(post["post_id"], "reader")
    assert feed.delete_post(post["post_id"], "author")
    assert texts(feed) == [] and feed.pending() == 0


# ---- ranking and pagination -------------------------------------------------------------
def make_posts(feed, n):
    feed.follow("reader", "author")
    ids = [feed.create_post("author", f"p{i}")["post_id"] for i in range(n)]
    feed.drain()
    return ids


def all_pages(feed, limit=3, between=lambda: None):
    seen, cursor = [], None
    while True:
        page = feed.feed("reader", cursor=cursor, limit=limit)
        seen += [p["post_id"] for p in page["posts"]]
        cursor = page["next_cursor"]
        if not cursor:
            return seen
        between()


def test_engagement_lifts_a_post_and_likes_are_unique(feed):
    ids = make_posts(feed, 3)
    assert feed.feed("reader")["posts"][0]["post_id"] == ids[2]
    for user in ("a", "b", "c"):
        feed.like(ids[0], user)
    assert feed.like(ids[0], "a") == 3
    assert feed.feed("reader")["posts"][0]["post_id"] == ids[0]


def test_pagination_returns_every_post_once(feed):
    ids = make_posts(feed, 11)
    for user in ("a", "b", "c", "d"):
        feed.like(ids[1], user)
    seen = all_pages(feed)
    assert len(seen) == 11 and set(seen) == set(ids)


def test_pages_are_stable_while_posts_and_likes_arrive(feed):
    ids = make_posts(feed, 10)
    expected = [p["post_id"] for p in feed.feed("reader", limit=50)["posts"]]
    extra = iter(range(100))

    def churn():
        i = next(extra)
        feed.create_post("author", f"new{i}")
        feed.drain()
        for user in ("a", "b", "c", "d", "e"):
            feed.like(ids[i % 10], user)

    assert all_pages(feed, between=churn) == expected
    assert len(feed.feed("reader", limit=50)["posts"]) > 10  # a refresh sees the new ones


def test_last_full_page_has_no_cursor(feed):
    make_posts(feed, 3)
    assert feed.feed("reader", limit=3)["next_cursor"] is None


# ---- API ----------------------------------------------------------------------------
@pytest.fixture
def client(tmp_path):
    app = create_app(Settings(db_path=str(tmp_path / "api.db"), run_worker=False, seed=True))
    with TestClient(app) as c:
        yield c


def test_seed_demonstrates_both_strategies(client):
    users = {u["user_id"]: u for u in client.get("/api/users").json()}
    assert users["eve"]["is_celebrity"] and not users["bob"]["is_celebrity"]
    strategies = {p["fanout_strategy"] for p in client.get("/api/feed/alice").json()["posts"]}
    assert strategies == {"read", "write"}


def test_api_errors(client):
    assert client.get("/api/feed/nobody").status_code == 404
    assert client.get("/api/feed/alice?cursor=junk").status_code == 400
    assert client.get("/api/feed/alice?strategy=magic").status_code == 422
    assert client.get("/api/feed/alice?limit=0").status_code == 422
    assert client.post("/api/follow", json={"follower_id": "bob", "target_id": "bob"}).status_code == 400
    assert client.post("/api/posts", json={"user_id": "ghost", "text": "x"}).status_code == 404
    assert client.post("/api/posts/none/like", json={"user_id": "bob"}).status_code == 404
    assert client.post("/api/users", json={"user_id": "bob", "name": "x"}).status_code == 400


def test_concurrent_likes_and_posts(client):
    post = client.get("/api/feed/alice").json()["posts"][0]["post_id"]
    with ThreadPoolExecutor(12) as pool:
        codes = [r.status_code for r in pool.map(
            lambda i: client.post(f"/api/posts/{post}/like", json={"user_id": "bob"}) if i % 2
            else client.post("/api/posts", json={"user_id": "bob", "text": f"t{i}"}), range(60))]
    assert set(codes) == {200}
    client.app.state.feed.drain()
    assert sum(p["user_id"] == "bob" for p in
               client.get("/api/feed/alice?limit=50").json()["posts"]) == 31


def test_data_survives_restart(tmp_path):
    cfg = Settings(db_path=str(tmp_path / "r.db"), run_worker=False)
    with TestClient(create_app(cfg)) as c:
        c.post("/api/posts", json={"user_id": "bob", "text": "durable"})
    with TestClient(create_app(cfg)) as c:
        assert "durable" in [p["text"] for p in c.get("/api/feed/bob").json()["posts"]]
        assert c.get("/api/ready").json()["fanout_pending"] == 1
