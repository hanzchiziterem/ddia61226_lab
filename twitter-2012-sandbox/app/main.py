import os, json
from fastapi import FastAPI
from pydantic import BaseModel
import psycopg2
from psycopg2.pool import ThreadedConnectionPool
import redis
import pika
from prometheus_fastapi_instrumentator import Instrumentator

app = FastAPI(title="Twitter 2012 Architecture Sandbox")
Instrumentator().instrument(app).expose(app)

FANOUT_MODE = os.getenv("FANOUT_MODE", "hybrid").lower()
CELEBRITY_THRESHOLD = int(os.getenv("CELEBRITY_THRESHOLD", "500"))

db_pool = ThreadedConnectionPool(1, 20, os.getenv("DATABASE_URL"))
r = redis.from_url(os.getenv("REDIS_URL"), decode_responses=True)

def init_db():
    conn = db_pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    follower_count INT DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS follows (
                    follower_id INT NOT NULL,
                    followee_id INT NOT NULL,
                    PRIMARY KEY (follower_id, followee_id)
                );
                CREATE INDEX IF NOT EXISTS idx_follows_followee ON follows(followee_id);
                CREATE TABLE IF NOT EXISTS tweets (
                    id SERIAL PRIMARY KEY,
                    user_id INT NOT NULL,
                    content TEXT NOT NULL,
                    parent_tweet_id INT NULL,
                    is_retweet BOOLEAN DEFAULT FALSE,
                    like_count INT DEFAULT 0,
                    created_at TIMESTAMP DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_tweets_user_created ON tweets(user_id, created_at DESC);
                CREATE TABLE IF NOT EXISTS likes (
                    user_id INT NOT NULL,
                    tweet_id INT NOT NULL,
                    PRIMARY KEY (user_id, tweet_id)
                );
            """)
            conn.commit()
    finally:
        db_pool.putconn(conn)

@app.on_event("startup")
def startup():
    init_db()

class TweetIn(BaseModel):
    user_id: int
    content: str
    parent_tweet_id: int | None = None
    is_retweet: bool = False

class ActionIn(BaseModel):
    user_id: int
    target_id: int

def publish_fanout(tweet_id: int, author_id: int):
    params = pika.URLParameters(os.getenv("RABBITMQ_URL"))
    connection = pika.BlockingConnection(params)
    channel = connection.channel()
    channel.queue_declare(queue="fanout_queue", durable=True)
    msg = json.dumps({"tweet_id": tweet_id, "author_id": author_id})
    channel.basic_publish(exchange="", routing_key="fanout_queue", body=msg)
    connection.close()

@app.post("/tweets")
def create_tweet(payload: TweetIn):
    conn = db_pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO tweets (user_id, content, parent_tweet_id, is_retweet) VALUES (%s, %s, %s, %s) RETURNING id;",
                (payload.user_id, payload.content, payload.parent_tweet_id, payload.is_retweet),
            )
            tweet_id = cur.fetchone()[0]
            cur.execute("SELECT follower_count FROM users WHERE id = %s;", (payload.user_id,))
            row = cur.fetchone()
            follower_count = row[0] if row else 0
            conn.commit()
    finally:
        db_pool.putconn(conn)

    if FANOUT_MODE == "push":
        publish_fanout(tweet_id, payload.user_id)
    elif FANOUT_MODE == "hybrid" and follower_count < CELEBRITY_THRESHOLD:
        publish_fanout(tweet_id, payload.user_id)

    return {"tweet_id": tweet_id, "mode": FANOUT_MODE, "followers": follower_count}

@app.get("/timeline/{user_id}")
def get_timeline(user_id: int):
    conn = db_pool.getconn()
    try:
        with conn.cursor() as cur:
            if FANOUT_MODE == "pull":
                cur.execute("""
                    SELECT t.id, t.user_id, t.content, t.like_count, t.created_at
                    FROM tweets t
                    JOIN follows f ON t.user_id = f.followee_id
                    WHERE f.follower_id = %s
                    ORDER BY t.created_at DESC
                    LIMIT 50;
                """, (user_id,))
                rows = cur.fetchall()
                return {"mode": "pull", "timeline": [{"id": r[0], "user_id": r[1], "content": r[2], "likes": r[3]} for r in rows]}

            tweet_ids = [int(tid) for tid in r.lrange(f"timeline:{user_id}", 0, 49)]

            if FANOUT_MODE == "hybrid":
                cur.execute("""
                    SELECT t.id FROM tweets t
                    JOIN follows f ON t.user_id = f.followee_id
                    JOIN users u ON u.id = f.followee_id
                    WHERE f.follower_id = %s AND u.follower_count >= %s
                    ORDER BY t.created_at DESC
                    LIMIT 20;
                """, (user_id, CELEBRITY_THRESHOLD))
                celeb_ids = [row[0] for row in cur.fetchall()]
                tweet_ids = sorted(set(tweet_ids + celeb_ids), reverse=True)[:50]

            if not tweet_ids:
                return {"mode": FANOUT_MODE, "timeline": []}

            cur.execute(
                "SELECT id, user_id, content, like_count FROM tweets WHERE id = ANY(%s) ORDER BY id DESC;",
                (tweet_ids,),
            )
            rows = cur.fetchall()
            return {"mode": FANOUT_MODE, "timeline": [{"id": row[0], "user_id": row[1], "content": row[2], "likes": row[3]} for row in rows]}
    finally:
        db_pool.putconn(conn)

@app.post("/follow")
def follow_user(payload: ActionIn):
    conn = db_pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO follows (follower_id, followee_id) VALUES (%s, %s) ON CONFLICT DO NOTHING;",
                (payload.user_id, payload.target_id),
            )
            if cur.rowcount > 0:
                cur.execute("UPDATE users SET follower_count = follower_count + 1 WHERE id = %s;", (payload.target_id,))
            conn.commit()
    finally:
        db_pool.putconn(conn)
    return {"status": "followed"}

@app.post("/like")
def like_tweet(payload: ActionIn):
    conn = db_pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO likes (user_id, tweet_id) VALUES (%s, %s) ON CONFLICT DO NOTHING;",
                (payload.user_id, payload.target_id),
            )
            if cur.rowcount > 0:
                cur.execute("UPDATE tweets SET like_count = like_count + 1 WHERE id = %s;", (payload.target_id,))
            conn.commit()
    finally:
        db_pool.putconn(conn)
    return {"status": "liked"}
