import os
import redis


r = redis.StrictRedis(
    host='redis',
    port=6379
)

class RedisClient:
    def __init__(self):
        self.client = r

    def get(self, key):
        return self.client.get(key).decode('utf-8') if self.client.exists(key) else None

    def set(self, key, value):
        try:
            res = self.client.set(key, value)
            print(res)
            return res
        except Exception as e:
            print(f"Error setting key {key} in Redis: {e}")
            return None

    def delete(self, key):
        return self.client.delete(key)
