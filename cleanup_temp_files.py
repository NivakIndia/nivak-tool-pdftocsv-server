# cleanup_temp_files.py
import redis, os
r = redis.Redis.from_url("redis://localhost:6379/0", decode_responses=True)
keys = r.keys("job:*:result")
for k in keys:
    ttl = r.ttl(k)
    if ttl == -2:
        # key missing, try to parse job id and attempt to remove file if exists
        continue
    # when TTL is low or negative we might delete immediate - but better: check keys missing and cleanup older files via metadata in DB
