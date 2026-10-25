"""Follow graph, posts, fan-out, ranking and pagination over SQLite.

A post's strategy is fixed when it is written:
  write  pushed to followers' feed_items by the fan-out worker
  read   (author was a celebrity) merged in when a follower loads their feed
Because the choice is stored on the post, an author crossing the threshold in
either direction never loses or duplicates posts.
"""
import base64
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id TEXT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS follows (
    follower TEXT NOT NULL REFERENCES users(user_id),
    followee TEXT NOT NULL REFERENCES users(user_id),
    PRIMARY KEY (follower, followee));
CREATE INDEX IF NOT EXISTS idx_follows_followee ON follows(followee, follower);
CREATE TABLE IF NOT EXISTS posts (
    post_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(user_id),
    text TEXT NOT NULL,
    created_at REAL NOT NULL,
    fanout TEXT NOT NULL CHECK (fanout IN ('write', 'read')));
CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(user_id, created_at DESC);
CREATE TABLE IF NOT EXISTS likes (
    post_id TEXT NOT NULL REFERENCES posts(post_id) ON DELETE CASCADE,
    user_id TEXT NOT NULL REFERENCES users(user_id),
    created_at REAL NOT NULL,
    PRIMARY KEY (post_id, user_id));
-- The precomputed feeds.
CREATE TABLE IF NOT EXISTS feed_items (
    user_id TEXT NOT NULL,
    post_id TEXT NOT NULL REFERENCES posts(post_id) ON DELETE CASCADE,
    created_at REAL NOT NULL,
    PRIMARY KEY (user_id, post_id));
CREATE INDEX IF NOT EXISTS idx_feed_recent ON feed_items(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_feed_post ON feed_items(post_id);
-- Fan-out still owed. Written in the same transaction as the post.
CREATE TABLE IF NOT EXISTS outbox (
    post_id TEXT PRIMARY KEY REFERENCES posts(post_id) ON DELETE CASCADE,
    last_follower TEXT NOT NULL DEFAULT '');
"""

STRATEGIES = ("hybrid", "write", "read")
CANDIDATE_LIMIT = 500   # only the newest N posts are ranked
BACKFILL_LIMIT = 50
RECENCY_HALF_LIFE = 3600


class NotFound(Exception):
    pass


class BadCursor(Exception):
    pass


def score(created_at: float, likes: int, as_of: float) -> float:
    recency = 1 / (1 + max(0.0, as_of - created_at) / RECENCY_HALF_LIFE)
    return round(0.7 * recency + 0.3 * min(likes * 0.1, 1.0), 9)


def encode_cursor(as_of: float, last_score: float, post_id: str) -> str:
    return base64.urlsafe_b64encode(json.dumps([as_of, last_score, post_id]).encode()).decode()


def decode_cursor(cursor: str) -> tuple[float, float, str]:
    try:
        as_of, last_score, post_id = json.loads(base64.urlsafe_b64decode(cursor))
        return float(as_of), float(last_score), str(post_id)
    except (ValueError, TypeError) as exc:
        raise BadCursor("invalid cursor") from exc


class FeedService:
    def __init__(self, path: str, celebrity_threshold: int = 5, batch_size: int = 1000,
                 clock=time.time):
        self.path, self.threshold, self.batch_size = path, celebrity_threshold, batch_size
        self.clock = clock
        self.fanout_processed = 0

    @contextmanager
    def db(self, write: bool = False):
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def init(self, seed: bool = True) -> None:
        conn = sqlite3.connect(self.path)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(SCHEMA)
        conn.close()
        if seed:
            self._seed()

    def _seed(self) -> None:
        with self.db() as conn:
            if conn.execute("SELECT 1 FROM users").fetchone():
                return
        for user_id, name in [("alice", "Alice Chen"), ("bob", "Bob Singh"),
                              ("carol", "Carol Sharma"), ("dave", "Dave Patel"),
                              ("eve", "Eve Gupta"), ("frank", "Frank Rao")]:
            self.create_user(user_id, name)
        for follower in ("alice", "bob", "carol", "dave", "frank"):
            self.follow(follower, "eve")   # five followers: eve is a celebrity
        self.follow("alice", "bob")
        self.follow("bob", "carol")
        for author, text in [
                ("eve", "I have five followers, so my posts are merged at read time"),
                ("alice", "Keyset pagination does not rescan earlier pages like OFFSET"),
                ("bob", "My post is pushed to followers by the fan-out worker"),
                ("carol", "An outbox row is written in the same transaction as the post")]:
            self.create_post(author, text)
        self.drain()

    # ---- users and follows ----------------------------------------------------
    def create_user(self, user_id: str, name: str) -> bool:
        with self.db(write=True) as conn:
            return conn.execute("INSERT OR IGNORE INTO users VALUES (?, ?)",
                                (user_id, name)).rowcount == 1

    @staticmethod
    def _require_user(conn, user_id: str) -> None:
        if not conn.execute("SELECT 1 FROM users WHERE user_id=?", (user_id,)).fetchone():
            raise NotFound(f"user {user_id} not found")

    def _followers(self, conn, user_id: str) -> int:
        return conn.execute("SELECT COUNT(*) FROM follows WHERE followee=?",
                            (user_id,)).fetchone()[0]

    def users(self) -> list[dict]:
        with self.db() as conn:
            rows = conn.execute(
                "SELECT u.user_id, u.name,"
                " (SELECT COUNT(*) FROM follows WHERE followee=u.user_id) AS followers,"
                " (SELECT COUNT(*) FROM follows WHERE follower=u.user_id) AS following "
                "FROM users u ORDER BY u.user_id").fetchall()
        return [{**dict(r), "is_celebrity": r["followers"] >= self.threshold} for r in rows]

    def follow(self, follower: str, target: str) -> dict:
        with self.db(write=True) as conn:
            self._require_user(conn, follower)
            self._require_user(conn, target)
            conn.execute("INSERT OR IGNORE INTO follows VALUES (?, ?)", (follower, target))
            # Backfill so the new follow shows up without waiting for a new post.
            conn.execute(
                "INSERT OR IGNORE INTO feed_items (user_id, post_id, created_at) "
                "SELECT ?, post_id, created_at FROM posts WHERE user_id=? AND fanout='write' "
                "ORDER BY created_at DESC LIMIT ?", (follower, target, BACKFILL_LIMIT))
            count = self._followers(conn, target)
        return {"target_followers": count, "target_is_celebrity": count >= self.threshold}

    def unfollow(self, follower: str, target: str) -> None:
        if follower == target:
            return
        with self.db(write=True) as conn:
            conn.execute("DELETE FROM follows WHERE follower=? AND followee=?", (follower, target))
            conn.execute("DELETE FROM feed_items WHERE user_id=? AND post_id IN "
                         "(SELECT post_id FROM posts WHERE user_id=?)", (follower, target))

    # ---- posts ------------------------------------------------------------------
    def create_post(self, user_id: str, text: str) -> dict:
        post_id, now = uuid.uuid4().hex[:16], self.clock()
        with self.db(write=True) as conn:
            self._require_user(conn, user_id)
            followers = self._followers(conn, user_id)
            fanout = "read" if followers >= self.threshold else "write"
            conn.execute("INSERT INTO posts VALUES (?, ?, ?, ?, ?)",
                         (post_id, user_id, text, now, fanout))
            conn.execute("INSERT INTO feed_items VALUES (?, ?, ?)", (user_id, post_id, now))
            if fanout == "write" and followers:
                conn.execute("INSERT INTO outbox (post_id) VALUES (?)", (post_id,))
        return {"post_id": post_id, "user_id": user_id, "text": text, "ts": now,
                "fanout_strategy": fanout, "followers": followers}

    def delete_post(self, post_id: str, user_id: str) -> bool:
        with self.db(write=True) as conn:
            return conn.execute("DELETE FROM posts WHERE post_id=? AND user_id=?",
                                (post_id, user_id)).rowcount == 1

    def like(self, post_id: str, user_id: str) -> int:
        with self.db(write=True) as conn:
            self._require_user(conn, user_id)
            if not conn.execute("SELECT 1 FROM posts WHERE post_id=?", (post_id,)).fetchone():
                raise NotFound("post not found")
            conn.execute("INSERT OR IGNORE INTO likes VALUES (?, ?, ?)",
                         (post_id, user_id, self.clock()))
            return conn.execute("SELECT COUNT(*) FROM likes WHERE post_id=?",
                                (post_id,)).fetchone()[0]

    # ---- fan-out ------------------------------------------------------------------
    def fanout_step(self) -> bool:
        """Deliver one batch. Delivery and progress commit together, so a crash
        repeats nothing visible and loses nothing. Returns False when idle."""
        with self.db(write=True) as conn:
            job = conn.execute(
                "SELECT o.post_id, o.last_follower, p.user_id, p.created_at FROM outbox o "
                "JOIN posts p USING (post_id) ORDER BY p.created_at LIMIT 1").fetchone()
            if not job:
                return False
            followers = [r[0] for r in conn.execute(
                "SELECT follower FROM follows WHERE followee=? AND follower>? "
                "ORDER BY follower LIMIT ?",
                (job["user_id"], job["last_follower"], self.batch_size))]
            conn.executemany("INSERT OR IGNORE INTO feed_items VALUES (?, ?, ?)",
                             [(f, job["post_id"], job["created_at"]) for f in followers])
            if len(followers) < self.batch_size:
                conn.execute("DELETE FROM outbox WHERE post_id=?", (job["post_id"],))
                self.fanout_processed += 1
            else:
                conn.execute("UPDATE outbox SET last_follower=? WHERE post_id=?",
                             (followers[-1], job["post_id"]))
        return True

    def drain(self) -> None:
        while self.fanout_step():
            pass

    def pending(self) -> int:
        with self.db() as conn:
            return conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]

    # ---- reading ----------------------------------------------------------------
    def _candidates(self, conn, user_id: str, strategy: str, as_of: float) -> dict:
        pushed = ("SELECT p.* FROM feed_items f JOIN posts p USING (post_id) "
                  "WHERE f.user_id=? AND f.created_at<=? ORDER BY f.created_at DESC LIMIT ?")
        followed = ("SELECT * FROM posts WHERE user_id IN "
                    "(SELECT followee FROM follows WHERE follower=?) AND created_at<=? {} "
                    "ORDER BY created_at DESC LIMIT ?")
        queries = []
        if strategy in ("write", "hybrid"):
            queries.append((pushed, (user_id, as_of, CANDIDATE_LIMIT)))
        if strategy == "hybrid":
            queries.append((followed.format("AND fanout='read'"), (user_id, as_of, CANDIDATE_LIMIT)))
        if strategy == "read":
            queries.append((followed.format(""), (user_id, as_of, CANDIDATE_LIMIT)))
            queries.append(("SELECT * FROM posts WHERE user_id=? AND created_at<=? "
                            "ORDER BY created_at DESC LIMIT ?", (user_id, as_of, CANDIDATE_LIMIT)))
        found = {}
        for sql, params in queries:
            for row in conn.execute(sql, params):
                found[row["post_id"]] = dict(row)
        newest = sorted(found.values(), key=lambda p: p["created_at"], reverse=True)
        return {p["post_id"]: p for p in newest[:CANDIDATE_LIMIT]}

    def feed(self, user_id: str, strategy: str = "hybrid", cursor: str | None = None,
             limit: int = 10) -> dict:
        """Everything is scored AS OF the first page's time: later posts and likes
        are ignored until a refresh, so the order cannot shift between pages."""
        if cursor:
            as_of, last_score, last_id = decode_cursor(cursor)
        else:
            as_of, last_score, last_id = self.clock(), None, None
        with self.db() as conn:
            self._require_user(conn, user_id)
            posts = self._candidates(conn, user_id, strategy, as_of)
            likes = {}
            ids = list(posts)
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                marks = ",".join("?" * len(chunk))
                likes.update(conn.execute(
                    f"SELECT post_id, COUNT(*) FROM likes WHERE post_id IN ({marks}) "
                    "AND created_at<=? GROUP BY post_id", (*chunk, as_of)).fetchall())
        ranked = sorted(
            ({"post_id": p["post_id"], "user_id": p["user_id"], "text": p["text"],
              "ts": p["created_at"], "fanout_strategy": p["fanout"],
              "likes": likes.get(p["post_id"], 0),
              "score": score(p["created_at"], likes.get(p["post_id"], 0), as_of)}
             for p in posts.values()),
            key=lambda p: (p["score"], p["post_id"]), reverse=True)
        total = len(ranked)
        if cursor:
            ranked = [p for p in ranked if (p["score"], p["post_id"]) < (last_score, last_id)]
        page = ranked[:limit]
        next_cursor = (encode_cursor(as_of, page[-1]["score"], page[-1]["post_id"])
                       if len(ranked) > limit else None)
        return {"user_id": user_id, "strategy": strategy, "posts": page,
                "next_cursor": next_cursor, "has_more": next_cursor is not None,
                "total_ranked": total, "fanout_processed": self.fanout_processed}
