import os, time, io
from PIL import Image
import boto3
from botocore.client import Config
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "uploads")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")

r = redis.Redis.from_url(REDIS_URL, decode_responses=False)
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
    config=Config(signature_version="s3v4"), region_name="us-east-1")

def process(job_id: str):
    st_key = f"job:{job_id}"
    st = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    meta = st.hgetall(st_key)
    if not meta: return
    src_key, dst_key = meta["src"], meta["dst"]
    st.hset(st_key, "status", "processing")
    obj = s3.get_object(Bucket=S3_BUCKET, Key=src_key)
    img = Image.open(io.BytesIO(obj["Body"].read())).convert("RGB")
    img.thumbnail((512, 512))
    out = io.BytesIO()
    img.save(out, format="JPEG", quality=85)
    out.seek(0)
    s3.put_object(Bucket=S3_BUCKET, Key=dst_key, Body=out.getvalue(), ContentType="image/jpeg")
    st.hset(st_key, "status", "done")

def main():
    print("Worker started. Waiting for jobs...")
    while True:
        try:
            item = r.brpop("jobs", timeout=5)
            if item:
                _, job_id = item
                process(job_id.decode("utf-8"))
        except Exception as e:
            print("Worker error:", e)
            time.sleep(2)

if __name__ == "__main__":
    main()
