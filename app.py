import asyncio, os, re, time, uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.sessions import StringSession

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]
BOT = os.environ.get("TG_BOT", "getkey")
SETTLE = float(os.environ.get("SETTLE_SECONDS", "6"))    # tahimik na seconds bago ituring na final
TIMEOUT = float(os.environ.get("TIMEOUT_SECONDS", "90"))  # max hintay sa bot
COOLDOWN = float(os.environ.get("COOLDOWN_SECONDS", "5"))  # per IP

client = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
jobs, last_hit = {}, {}
queue: asyncio.Queue = asyncio.Queue()
state = {"active": False, "msgs": {}, "t": 0.0}


@client.on(events.NewMessage(from_users=BOT))
@client.on(events.MessageEdited(from_users=BOT))
async def on_bot(ev):
    if state["active"] and ev.message.message:
        state["msgs"][ev.message.id] = ev.message.message
        state["t"] = time.time()


async def worker():
    while True:
        jid = await queue.get()
        job = jobs[jid]
        job["status"] = "working"
        state.update(active=True, msgs={}, t=0.0)
        try:
            await client.send_message(BOT, job["url"])
            start = time.time()
            while time.time() - start < TIMEOUT:
                await asyncio.sleep(0.5)
                if not state["msgs"]:
                    continue
                latest = state["msgs"][max(state["msgs"])]
                loading = re.search(r"wait|processing|loading", latest, re.I)
                if not loading and time.time() - state["t"] >= SETTLE:
                    break
            if state["msgs"]:
                text = "\n\n".join(state["msgs"][k] for k in sorted(state["msgs"]))
                job.update(status="done", result=text)
            else:
                job.update(status="error", result="The bot did not reply in time. Try again.")
        except Exception as e:
            job.update(status="error", result=f"Something broke: {e}")
        finally:
            state["active"] = False
            queue.task_done()


@asynccontextmanager
async def lifespan(app):
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError("TG_SESSION is invalid. Run gen_session.py again.")
    task = asyncio.create_task(worker())
    yield
    task.cancel()
    await client.disconnect()


app = FastAPI(lifespan=lifespan)


class Req(BaseModel):
    url: str


@app.post("/api/submit")
async def submit(r: Req, request: Request):
    url = r.url.strip()
    if not re.match(r"^https?://\S{3,500}$", url):
        raise HTTPException(400, "Enter a full link that starts with http:// or https://")
    ip = request.headers.get("x-forwarded-for", request.client.host).split(",")[0].strip()
    if time.time() - last_hit.get(ip, 0) < COOLDOWN:
        raise HTTPException(429, "Slow down. Try again in a few seconds.")
    last_hit[ip] = time.time()
    jid = uuid.uuid4().hex[:10]
    jobs[jid] = {"status": "queued", "result": "", "url": url}
    await queue.put(jid)
    return {"id": jid}


@app.get("/api/job/{jid}")
async def job(jid: str):
    j = jobs.get(jid)
    if not j:
        raise HTTPException(404, "Job not found")
    return {"status": j["status"], "result": j["result"]}


app.mount("/", StaticFiles(directory="static", html=True), name="static")
