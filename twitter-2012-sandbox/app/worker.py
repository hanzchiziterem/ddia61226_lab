import os, json, time
import psycopg2
import redis
import pika

r = redis.from_url(os.getenv("REDIS_URL"), decode_responses=True)

def get_db():
    return psycopg2.connect(os.getenv("DATABASE_URL"))

def process_fanout(ch, method, properties, body):
    data = json.loads(body)
    tweet_id = data["tweet_id"]
    author_id = data["author_id"]

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT follower_id FROM follows WHERE followee_id = %s;", (author_id,))
            followers = [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

    pipe = r.pipeline(transaction=False)
    for idx, fid in enumerate(followers):
        key = f"timeline:{fid}"
        pipe.lpush(key, tweet_id)
        pipe.ltrim(key, 0, 799)
        if idx % 1000 == 999:
            pipe.execute()
    pipe.execute()

    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    while True:
        try:
            params = pika.URLParameters(os.getenv("RABBITMQ_URL"))
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.queue_declare(queue="fanout_queue", durable=True)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue="fanout_queue", on_message_callback=process_fanout)
            print("Fan-out worker listening...")
            channel.start_consuming()
        except Exception as e:
            print(f"Worker reconnecting after error: {e}")
            time.sleep(2)

if __name__ == "__main__":
    main()
