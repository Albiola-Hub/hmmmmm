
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
# CONFIG
# ==============================

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]

BOT = os.environ.get("TG_BOT", "getkey")

TIMEOUT = float(os.environ.get("TIMEOUT_SECONDS", "180"))
SETTLE = float(os.environ.get("SETTLE_SECONDS", "3"))
COOLDOWN = float(os.environ.get("COOLDOWN_SECONDS", "5"))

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
    "last_update": 0.0
}


# ==============================
# BOT EVENTS
# ==============================

async def capture_bot_message(ev):

    if not state["active"]:
        return

    message = ev.message.message or ""

    if not message:
        return

    state["msgs"][ev.message.id] = message
    state["last_update"] = time.time()


@client.on(events.NewMessage(from_users=BOT))
async def new_bot_message(ev):
    await capture_bot_message(ev)


@client.on(events.MessageEdited(from_users=BOT))
async def edited_bot_message(ev):
    await capture_bot_message(ev)


# ==============================
# FINAL RESPONSE DETECTION
# ==============================

def get_bot_text():

    return "\n\n".join(
        state["msgs"][k]
        for k in sorted(state["msgs"])
    )


def is_final_response(text):

    # Success response shown in your screenshot.
    success = re.search(
        r"BYPASS\s+SUCCESSFUL|SUCCESSFULLY\s+BYPASSED",
        text,
        re.I
    )

    # Common failure responses.
    failure = re.search(
        r"BYPASS\s+FAILED|FAILED\s+TO\s+BYPASS|"
        r"INVALID\s+LINK|LINK\s+EXPIRED|"
        r"ERROR\s*:",
        text,
        re.I
    )

    return bool(success or failure)


def extract_result_url(text):

    # Prefer URL specifically after Result:
    match = re.search(
        r"\bResult\s*:\s*(https?://[^\s<>]+)",
        text,
        re.I
    )

    if not match:
        return None

    url = match.group(1).rstrip(".,;)]}")

    return url


# ==============================
# WORKER
# ==============================

async def worker():

    while True:

        jid = await queue.get()
        job = jobs[jid]

        job["status"] = "working"

        state.update(
            active=True,
            msgs={},
            last_update=0.0
        )

        try:

            # Send exact original input.
            await client.send_message(
                BOT,
                job["url"]
            )

            start = time.time()
            final_seen = False

            while time.time() - start < TIMEOUT:

                await asyncio.sleep(0.5)

                if not state["msgs"]:
                    continue

                text = get_bot_text()

                # Do not finish on temporary messages
                # such as "Bypass started".
                if is_final_response(text):

                    if not final_seen:
                        final_seen = True

                    # Wait for final edits/additional messages.
                    if (
                        time.time() - state["last_update"]
                        >= SETTLE
                    ):
                        break

                else:
                    final_seen = False

            result = get_bot_text()

            if not final_seen:

                job.update(
                    status="error",
                    result=(
                        "The bot did not send a final response "
                        "within the timeout.\n\n"
                        + result
                    )
                )

            elif is_final_response(result):

                resume_url = extract_result_url(result)

                if re.search(
                    r"BYPASS\s+SUCCESSFUL|SUCCESSFULLY\s+BYPASSED",
                    result,
                    re.I
                ):

                    job.update(
                        status="done",
                        result=result,
                        resume_url=resume_url
                    )

                else:

                    job.update(
                        status="error",
                        result=result,
                        resume_url=None
                    )

            else:

                job.update(
                    status="error",
                    result=result or "No final response received."
                )

        except Exception as e:

            job.update(
                status="error",
                result=f"Telegram error: {str(e)}"
            )

        finally:

            state["active"] = False

            queue.task_done()


# ==============================
# LIFESPAN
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
# SUBMIT
# ==============================

@app.post("/api/submit")
async def submit(r: Req, request: Request):

    url = r.url

    if not url.strip():
        raise HTTPException(
            400,
            "Please enter your link."
        )

    ip = request.headers.get(
        "x-forwarded-for",
        request.client.host if request.client else "unknown"
    ).split(",")[0].strip()

    now = time.time()

    if now - last_hit.get(ip, 0) < COOLDOWN:
        raise HTTPException(
            429,
            "Slow down. Try again in a few seconds."
        )

    last_hit[ip] = now

    jid = uuid.uuid4().hex[:10]

    jobs[jid] = {
        "status": "queued",
        "result": "",
        "resume_url": None,
        "url": url
    }

    await queue.put(jid)

    return {
        "id": jid,
        "status": "queued"
    }


# ==============================
# JOB STATUS
# ==============================

@app.get("/api/job/{jid}")
async def get_job(jid: str):

    job = jobs.get(jid)

    if not job:
        raise HTTPException(
            404,
            "Job not found"
        )

    return {
        "id": jid,
        "status": job["status"],
        "result": job["result"],
        "resume_url": job.get("resume_url")
    }


# ==============================
# STATIC FILES
# ==============================

app.mount(
    "/",
    StaticFiles(
        directory="static",
        html=True
    ),
    name="static"
)
