import asyncio
import os
import platform
import shutil
import socket
import sqlite3
import subprocess
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

APP_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(APP_DIR, "data.db")
INSTANCE = os.environ.get("INSTANCE") or ("sandbox" if "sandbox" in APP_DIR else "live")
HEARTBEAT_SECONDS = 60
STARTED_AT = time.time()


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS heartbeats (ts INTEGER NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_hb_ts ON heartbeats (ts)")
        conn.execute(
            """CREATE TABLE IF NOT EXISTS wishes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                text TEXT NOT NULL,
                created_at TEXT NOT NULL
            )"""
        )
        conn.execute(
            """CREATE TABLE IF NOT EXISTS deploys (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                commit_hash TEXT NOT NULL,
                message TEXT,
                author TEXT,
                committed_at TEXT,
                deployed_at TEXT NOT NULL
            )"""
        )


def git(*args):
    try:
        out = subprocess.run(
            ["git", "-c", "safe.directory=*", "-C", APP_DIR, *args], capture_output=True, text=True, timeout=5
        )
        return out.stdout.strip() if out.returncode == 0 else None
    except Exception:
        return None


def current_commit():
    line = git("log", "-1", "--format=%H%x1f%s%x1f%an%x1f%cI")
    if not line:
        return None
    h, msg, author, date = line.split("\x1f")
    return {"commit": h, "short": h[:7], "message": msg, "author": author, "committed_at": date}


def record_deploy():
    c = current_commit()
    if not c:
        return
    with db() as conn:
        last = conn.execute(
            "SELECT commit_hash FROM deploys ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if last is None or last["commit_hash"] != c["commit"]:
            conn.execute(
                "INSERT INTO deploys (commit_hash, message, author, committed_at, deployed_at) VALUES (?,?,?,?,?)",
                (c["commit"], c["message"], c["author"], c["committed_at"],
                 datetime.now(timezone.utc).isoformat()),
            )


def beat():
    with db() as conn:
        conn.execute("INSERT INTO heartbeats (ts) VALUES (?)", (int(time.time()),))
        conn.execute("DELETE FROM heartbeats WHERE ts < ?", (int(time.time()) - 8 * 86400,))


async def heartbeat_loop():
    while True:
        try:
            beat()
        except Exception:
            pass
        await asyncio.sleep(HEARTBEAT_SECONDS)


@asynccontextmanager
async def lifespan(app):
    init_db()
    record_deploy()
    task = asyncio.create_task(heartbeat_loop())
    yield
    task.cancel()


app = FastAPI(title="Amon's Droplet", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/")
def read_root():
    return {
        "status": "online",
        "message": f"Hello from Amon's FastAPI backend! ({INSTANCE})",
        "instance": INSTANCE,
    }


def read_meminfo():
    info = {}
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":", 1)
                info[k] = int(v.strip().split()[0]) * 1024
    except Exception:
        return None
    total = info.get("MemTotal", 0)
    avail = info.get("MemAvailable", 0)
    return {"total": total, "used": total - avail, "percent": round((total - avail) / total * 100, 1) if total else None}


def read_system_uptime():
    try:
        with open("/proc/uptime") as f:
            return int(float(f.read().split()[0]))
    except Exception:
        return None


def read_load():
    try:
        return [round(x, 2) for x in os.getloadavg()]
    except Exception:
        return None


@app.get("/api/stats")
def stats():
    disk = shutil.disk_usage("/")
    return {
        "instance": INSTANCE,
        "hostname": socket.gethostname(),
        "os": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "app_uptime_seconds": int(time.time() - STARTED_AT),
        "system_uptime_seconds": read_system_uptime(),
        "load": read_load(),
        "cpus": os.cpu_count(),
        "memory": read_meminfo(),
        "disk": {"total": disk.total, "used": disk.used,
                 "percent": round(disk.used / disk.total * 100, 1)},
        "version": current_commit(),
        "server_time": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/deploys")
def deploys(limit: int = 20):
    with db() as conn:
        rows = conn.execute(
            "SELECT commit_hash, message, author, committed_at, deployed_at FROM deploys ORDER BY id DESC LIMIT ?",
            (min(limit, 100),),
        ).fetchall()
    return {
        "instance": INSTANCE,
        "deploys": [
            {"commit": r["commit_hash"], "short": r["commit_hash"][:7], "message": r["message"],
             "author": r["author"], "committed_at": r["committed_at"], "deployed_at": r["deployed_at"]}
            for r in rows
        ],
    }


@app.get("/api/uptime")
def uptime(hours: int = 24):
    hours = max(1, min(hours, 168))
    now = int(time.time())
    bucket = 3600
    end = now - now % bucket + bucket
    start = end - hours * bucket
    expected = bucket // HEARTBEAT_SECONDS
    with db() as conn:
        rows = conn.execute(
            "SELECT (ts - ?) / ? AS b, COUNT(*) AS n FROM heartbeats WHERE ts >= ? GROUP BY b",
            (start, bucket, start),
        ).fetchall()
        first = conn.execute("SELECT MIN(ts) AS t FROM heartbeats").fetchone()["t"]
    counts = {r["b"]: r["n"] for r in rows}
    buckets = []
    for i in range(hours):
        b_start = start + i * bucket
        b_end = b_start + bucket
        if first is None or b_end <= first:
            pct = None
        else:
            window_start = max(b_start, first)
            window_end = min(b_end, now)
            exp = max(1, (window_end - window_start) // HEARTBEAT_SECONDS)
            pct = round(min(100.0, counts.get(i, 0) / exp * 100), 1)
        buckets.append({"start": datetime.fromtimestamp(b_start, timezone.utc).isoformat(), "percent": pct})
    known = [b["percent"] for b in buckets if b["percent"] is not None]
    return {
        "instance": INSTANCE,
        "hours": hours,
        "overall_percent": round(sum(known) / len(known), 2) if known else None,
        "buckets": buckets,
    }


HARARE = timezone(timedelta(hours=2))  # Africa/Harare is UTC+2 year-round, no DST


@app.get("/api/newyear")
def newyear():
    now = datetime.now(HARARE)
    next_ny = datetime(now.year + 1, 1, 1, tzinfo=HARARE)
    return {
        "instance": INSTANCE,
        "server_time": datetime.now(timezone.utc).isoformat(),
        "next_new_year": next_ny.isoformat(),
        "timezone": "Africa/Harare (+02:00)",
    }


class Wish(BaseModel):
    name: str = Field(default="Anonymous", max_length=30)
    text: str = Field(min_length=1, max_length=200)


@app.get("/api/wishes")
def list_wishes(limit: int = 50):
    with db() as conn:
        rows = conn.execute(
            "SELECT id, name, text, created_at FROM wishes ORDER BY id DESC LIMIT ?",
            (max(1, min(limit, 200)),),
        ).fetchall()
    return {"instance": INSTANCE, "wishes": [dict(r) for r in rows]}


@app.post("/api/wishes", status_code=201)
def add_wish(wish: Wish):
    text = wish.text.strip()
    name = wish.name.strip() or "Anonymous"
    if not text:
        raise HTTPException(status_code=422, detail="Wish text cannot be empty")
    created = datetime.now(timezone.utc).isoformat()
    with db() as conn:
        cur = conn.execute(
            "INSERT INTO wishes (name, text, created_at) VALUES (?,?,?)", (name, text, created)
        )
        new_id = cur.lastrowid
    return {"id": new_id, "name": name, "text": text, "created_at": created, "instance": INSTANCE}
