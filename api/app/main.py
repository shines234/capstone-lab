import os, uuid
from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from prometheus_fastapi_instrumentator import Instrumentator
import boto3
from botocore.client import Config
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "uploads")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
    config=Config(signature_version="s3v4"), region_name="us-east-1")

try:
    s3.head_bucket(Bucket=S3_BUCKET)
except Exception:
    s3.create_bucket(Bucket=S3_BUCKET)

app = FastAPI(title="Capstone Image Pipeline")
Instrumentator().instrument(app).expose(app)

@app.get("/")
def root():
    return RedirectResponse(url="/docs")

@app.post("/upload")
async def upload(file: UploadFile = File(...)):
    if not file.content_type.startswith("image/"):
        raise HTTPException(status_code=400, detail="Only image/* files supported")
    job_id = str(uuid.uuid4())
    src_key = f"raw/{job_id}-{file.filename}"
    dst_key = f"thumb/{job_id}.jpg"
    data = await file.read()
    s3.put_object(Bucket=S3_BUCKET, Key=src_key, Body=data, ContentType=file.content_type)
    r.hset(f"job:{job_id}", mapping={"status": "queued", "src": src_key, "dst": dst_key})
    r.lpush("jobs", job_id)
    return {"job_id": job_id}

@app.get("/status/{job_id}")
def status(job_id: str):
    st = r.hgetall(f"job:{job_id}")
    if not st:
        raise HTTPException(status_code=404, detail="unknown job id")
    return st

@app.get("/result/{job_id}")
def result(job_id: str):
    st = r.hgetall(f"job:{job_id}")
    if not st:
        raise HTTPException(status_code=404, detail="unknown job id")
    if st.get("status") != "done":
        return JSONResponse({"status": st.get("status")}, status_code=202)
    url = s3.generate_presigned_url("get_object", Params={"Bucket": S3_BUCKET, "Key": st["dst"]}, ExpiresIn=3600)
    return {"url": url}
