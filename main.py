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
        conn.execute(
            """CREATE TABLE IF NOT EXISTS experiments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                a TEXT NOT NULL,
                b TEXT NOT NULL,
                result TEXT NOT NULL,
                created_at TEXT NOT NULL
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


# Lab chemicals and their results. Pairs that are not listed give "No visible reaction".
# Dangerous household mixes are shown as warnings only: no amounts and no method.
CHEM_INGREDIENTS = {
    "vinegar": {"name": "Vinegar", "type": "acid"},
    "lemon": {"name": "Lemon juice", "type": "acid"},
    "hydrochloric": {"name": "Dilute hydrochloric acid", "type": "acid"},
    "soda_water": {"name": "Soda water", "type": "acid"},
    "baking_soda": {"name": "Baking soda solution", "type": "base"},
    "washing_soda": {"name": "Washing soda solution", "type": "base"},
    "limewater": {"name": "Limewater", "type": "base"},
    "sodium_hydroxide": {"name": "Dilute sodium hydroxide", "type": "base"},
    "ammonia": {"name": "Dilute ammonia", "type": "base"},
    "milk_of_magnesia": {"name": "Milk of magnesia", "type": "base"},
    "cabbage": {"name": "Red cabbage juice", "type": "indicator"},
    "litmus": {"name": "Litmus solution", "type": "indicator"},
    "phenolphthalein": {"name": "Phenolphthalein", "type": "indicator"},
    "universal": {"name": "Universal indicator", "type": "indicator"},
    "copper": {"name": "Copper(II) sulfate solution", "type": "salt"},
    "iron2": {"name": "Iron(II) sulfate solution", "type": "salt"},
    "iron3": {"name": "Iron(III) chloride solution", "type": "salt"},
    "calcium_chloride": {"name": "Calcium chloride solution", "type": "salt"},
    "epsom": {"name": "Epsom salts solution", "type": "salt"},
    "potassium_iodide": {"name": "Potassium iodide solution", "type": "salt"},
    "salt": {"name": "Salt solution", "type": "salt"},
    "magnesium": {"name": "Magnesium ribbon", "type": "metal"},
    "zinc": {"name": "Zinc granules", "type": "metal"},
    "milk": {"name": "Milk", "type": "food"},
    "starch": {"name": "Starch solution", "type": "food"},
    "sugar": {"name": "Sugar solution", "type": "food"},
    "iodine": {"name": "Iodine solution", "type": "reagent"},
    "bleach": {"name": "Household bleach (greyed out)", "type": "cleaner", "disabled": True},
    "hydrogen_peroxide": {"name": "Hydrogen peroxide (3%)", "type": "cleaner"},
    "distilled": {"name": "Distilled water", "type": "water"},
}

FIZZ = (
    "Fizzing, and a gas is given off",
    "An acid reacts with a carbonate to make a salt, water and carbon dioxide.",
)
NEUTRAL = (
    "No obvious change",
    "An acid and an alkali neutralise each other, forming a salt and water.",
)
CHEM_NONE = (
    "No visible reaction",
    "These two do not react to make a visible change under these conditions.",
)
CHEM_RULES = {}


def _pair(a, b, result, why):
    CHEM_RULES[frozenset({a, b})] = (result, why)


ACIDS = ["vinegar", "lemon", "hydrochloric", "soda_water"]
STRONG_ACIDS = ["vinegar", "lemon", "hydrochloric"]
BASES = ["baking_soda", "washing_soda", "limewater", "sodium_hydroxide", "ammonia", "milk_of_magnesia"]
ALKALIS = ["limewater", "sodium_hydroxide", "ammonia", "milk_of_magnesia"]

# Acids and carbonates, and acids with alkalis
for acid in STRONG_ACIDS:
    for carbonate in ["baking_soda", "washing_soda"]:
        _pair(acid, carbonate, *FIZZ)
for acid in ACIDS:
    for alkali in ALKALIS:
        _pair(acid, alkali, *NEUTRAL)
_pair("soda_water", "limewater", "Turns cloudy white",
      "Carbon dioxide reacts with limewater to form insoluble calcium carbonate.")

# Indicators change colour with acids and alkalis
INDICATOR_NOTES = {
    "cabbage": "Red cabbage juice is a natural indicator: it turns red in acid and green-yellow in alkali.",
    "litmus": "Litmus is red in acid and blue in alkali.",
    "phenolphthalein": "Phenolphthalein is colourless in acid and neutral solutions, and pink in alkali.",
    "universal": "Universal indicator shows a range of colours across the pH scale, from red in strong acids to purple in strong alkalis.",
}
INDICATOR_RESULTS = {
    "cabbage": ("Turns pink-red", "Turns green-yellow"),
    "litmus": ("Turns red", "Turns blue"),
    "phenolphthalein": ("Stays colourless", "Turns pink"),
    "universal": ("Turns orange-red", "Turns blue-purple"),
}
for ind, (acid_result, base_result) in INDICATOR_RESULTS.items():
    for acid in ACIDS:
        _pair(ind, acid, acid_result, INDICATOR_NOTES[ind])
    for base in BASES:
        _pair(ind, base, base_result, INDICATOR_NOTES[ind])

# Metal salts
_pair("copper", "baking_soda", "A green-blue solid settles out",
      "Copper ions react with carbonate ions to form an insoluble copper carbonate.")
_pair("copper", "washing_soda", "A green-blue solid settles out",
      "Copper ions react with carbonate ions to form an insoluble copper carbonate.")
for alkali in ["limewater", "sodium_hydroxide"]:
    _pair("copper", alkali, "A pale blue solid forms",
          "Copper ions react with hydroxide ions to form insoluble copper(II) hydroxide.")
_pair("copper", "ammonia", "Deep blue solution",
      "Ammonia forms a deep blue complex ion with copper(II) ions.")
_pair("copper", "potassium_iodide", "Brown mixture with a pale solid",
      "Copper(II) ions oxidise iodide ions, releasing brown iodine.")
for metal in ["magnesium", "zinc"]:
    _pair("copper", metal, "Reddish-brown copper coats the metal",
          "A more reactive metal displaces copper from its solution.")
for iron2 in ["iron2"]:
    for alkali in ["sodium_hydroxide", "limewater", "ammonia"]:
        _pair(iron2, alkali, "A green precipitate forms",
              "Iron(II) ions react with hydroxide ions to form insoluble green iron(II) hydroxide.")
for alkali in ["sodium_hydroxide", "limewater", "ammonia"]:
    _pair("iron3", alkali, "A rust-brown precipitate forms",
          "Iron(III) ions react with hydroxide ions to form insoluble rust-brown iron(III) hydroxide.")
for carbonate in ["washing_soda", "baking_soda"]:
    _pair("calcium_chloride", carbonate, "A white precipitate forms",
          "Calcium ions react with carbonate ions to form insoluble calcium carbonate.")

# Metals and acids
for metal in ["magnesium", "zinc"]:
    for acid in ["hydrochloric", "vinegar"]:
        _pair(metal, acid, "Fizzing, and hydrogen gas is given off",
              "A metal reacts with an acid to make a salt and hydrogen gas.")

# Food and tests
for acid in STRONG_ACIDS:
    _pair("milk", acid, "Milk curdles into lumps",
          "Acid makes milk proteins clump together, which is how cheese and yoghurt are made.")
_pair("starch", "iodine", "Turns blue-black",
      "Iodine forms a blue-black complex with starch. This is a test for starch.")

# Dangerous household mixes: warnings only
for acid in STRONG_ACIDS:
    _pair("bleach", acid, "DO NOT MIX: releases toxic chlorine gas",
          "Bleach reacts with acids to release chlorine gas, which is poisonous. Never mix cleaning products.")
_pair("bleach", "ammonia", "DO NOT MIX: releases toxic gas",
      "Bleach and ammonia react to form toxic gases. This causes poisoning at home.")


class Mix(BaseModel):
    a: str
    b: str


@app.get("/api/chem/ingredients")
def chem_ingredients():
    return {
        "instance": INSTANCE,
        "ingredients": [{"id": k, **v} for k, v in CHEM_INGREDIENTS.items()],
    }


@app.post("/api/chem/mix")
def chem_mix(mix: Mix):
    if mix.a == mix.b or any(x not in CHEM_INGREDIENTS or CHEM_INGREDIENTS[x].get("disabled") for x in (mix.a, mix.b)):
        raise HTTPException(status_code=422, detail="Pick two different ingredients from the list")
    result, why = CHEM_RULES.get(frozenset({mix.a, mix.b}), CHEM_NONE)
    created = datetime.now(timezone.utc).isoformat()
    with db() as conn:
        conn.execute(
            "INSERT INTO experiments (a, b, result, created_at) VALUES (?,?,?,?)",
            (mix.a, mix.b, result, created),
        )
    return {
        "a": CHEM_INGREDIENTS[mix.a]["name"],
        "b": CHEM_INGREDIENTS[mix.b]["name"],
        "result": result,
        "explanation": why,
        "warning": result.startswith("DO NOT MIX"),
        "instance": INSTANCE,
    }


@app.get("/api/chem/log")
def chem_log(limit: int = 10):
    with db() as conn:
        rows = conn.execute(
            "SELECT id, a, b, result, created_at FROM experiments ORDER BY id DESC LIMIT ?",
            (max(1, min(limit, 50)),),
        ).fetchall()
    return {
        "instance": INSTANCE,
        "log": [
            {
                "id": r["id"],
                "a": CHEM_INGREDIENTS.get(r["a"], {}).get("name", r["a"]),
                "b": CHEM_INGREDIENTS.get(r["b"], {}).get("name", r["b"]),
                "result": r["result"],
                "created_at": r["created_at"],
            }
            for r in rows
        ],
    }
