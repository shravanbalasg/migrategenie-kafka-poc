import os
import redis

r = redis.StrictRedis(
    host=os.getenv('REDIS_HOST'),
    port=os.getenv('REDIS_PORT'),
    password=os.getenv('REDIS_PASSWORD'),
    ssl=os.getenv('EXEC_ENVIRONMENT') != 'local'
)

class RedisClient:
    def __init__(self):
        self.client = r

    def get(self, key):
        return self.client.get(key).decode('utf-8') if self.client.exists(key) else None

    def set(self, key, value):
        return self.client.set(key, value)

    def delete(self, key):
        return self.client.delete(key)
