
import asyncio
import os
import re
import time
import uuid

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.sessions import StringSession


# ==============================
# CONFIGURATION
# ==============================

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]

BOT = os.environ.get("TG_BOT", "getkey")

SETTLE = float(os.environ.get("SETTLE_SECONDS", "6"))
TIMEOUT = float(os.environ.get("TIMEOUT_SECONDS", "90"))
COOLDOWN = float(os.environ.get("COOLDOWN_SECONDS", "5"))


# ==============================
# TELEGRAM CLIENT
# ==============================

client = TelegramClient(
    StringSession(SESSION),
    API_ID,
    API_HASH
)

jobs = {}
last_hit = {}

queue = asyncio.Queue()

state = {
    "active": False,
    "msgs": {},
    "t": 0.0
}


# ==============================
# TELEGRAM RESPONSE HANDLER
# ==============================

@client.on(events.NewMessage(from_users=BOT))
@client.on(events.MessageEdited(from_users=BOT))
async def on_bot(ev):

    if state["active"] and ev.message.message:

        state["msgs"][ev.message.id] = ev.message.message
        state["t"] = time.time()


# ==============================
# JOB WORKER
# ==============================

async def worker():

    while True:

        jid = await queue.get()

        job = jobs[jid]

        job["status"] = "working"

        state.update(
            active=True,
            msgs={},
            t=0.0
        )

        try:

            # Send the original input without URL modification.
            await client.send_message(
                BOT,
                job["url"]
            )

            start = time.time()

            while time.time() - start < TIMEOUT:

                await asyncio.sleep(0.5)

                if not state["msgs"]:
                    continue

                latest = state["msgs"][
                    max(state["msgs"])
                ]

                loading = re.search(
                    r"wait|processing|loading",
                    latest,
                    re.I
                )

                if (
                    not loading
                    and time.time() - state["t"] >= SETTLE
                ):
                    break

            if state["msgs"]:

                result = "\n\n".join(
                    state["msgs"][k]
                    for k in sorted(state["msgs"])
                )

                job.update(
                    status="done",
                    result=result
                )

            else:

                job.update(
                    status="error",
                    result="The bot did not reply in time. Try again."
                )

        except Exception as e:

            job.update(
                status="error",
                result=f"Something broke: {e}"
            )

        finally:

            state["active"] = False

            queue.task_done()


# ==============================
# FASTAPI LIFESPAN
# ==============================

@asynccontextmanager
async def lifespan(app):

    await client.connect()

    if not await client.is_user_authorized():

        raise RuntimeError(
            "TG_SESSION is invalid. Run gen_session.py again."
        )

    task = asyncio.create_task(worker())

    yield

    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass

    await client.disconnect()


app = FastAPI(lifespan=lifespan)


# ==============================
# REQUEST MODEL
# ==============================

class Req(BaseModel):
    url: str


# ==============================
# SUBMIT LINK
# ==============================

@app.post("/api/submit")
async def submit(r: Req, request: Request):

    # Only reject empty input.
    # NO URL FORMAT VALIDATION.
    # NO http:// or https:// requirement.
    # NO URL modification.

    url = r.url

    if not url.strip():

        raise HTTPException(
            status_code=400,
            detail="Please enter a link."
        )

    # Rate limit

    ip = request.headers.get(
        "x-forwarded-for",
        request.client.host if request.client else "unknown"
    ).split(",")[0].strip()

    now = time.time()

    if now - last_hit.get(ip, 0) < COOLDOWN:

        raise HTTPException(
            status_code=429,
            detail="Slow down. Try again in a few seconds."
        )

    last_hit[ip] = now

    # Create job

    jid = uuid.uuid4().hex[:10]

    jobs[jid] = {
        "status": "queued",
        "result": "",
        "url": url
    }

    await queue.put(jid)

    return {
        "id": jid,
        "status": "queued"
    }


# ==============================
# CHECK JOB STATUS
# ==============================

@app.get("/api/job/{jid}")
async def get_job(jid: str):

    j = jobs.get(jid)

    if not j:

        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return {
        "id": jid,
        "status": j["status"],
        "result": j["result"]
    }


# ==============================
# STATIC WEBSITE
# ==============================

app.mount(
    "/",
    StaticFiles(
        directory="static",
        html=True
    ),
    name="static"
)
