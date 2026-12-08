import random
from locust import HttpUser, task, constant_throughput

class TwitterUser(HttpUser):
    wait_time = constant_throughput(2.0)

    @task(60)
    def read_timeline(self):
        uid = random.randint(6, 10000)
        self.client.get(f"/timeline/{uid}", name="/timeline/[id]")

    @task(5)
    def post_normal_tweet(self):
        uid = random.randint(6, 10000)
        self.client.post("/tweets", json={"user_id": uid, "content": "Regular status update"})

    @task(1)
    def post_celebrity_tweet(self):
        celeb_id = random.randint(1, 5)
        self.client.post("/tweets", json={"user_id": celeb_id, "content": "Breaking news from celebrity!"})

    @task(10)
    def engage(self):
        uid = random.randint(6, 10000)
        tid = random.randint(1, 500)
        if random.random() < 0.7:
            self.client.post("/like", json={"user_id": uid, "target_id": tid})
        else:
            self.client.post("/tweets", json={"user_id": uid, "content": "RT", "parent_tweet_id": tid, "is_retweet": True})
