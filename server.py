"""Nettserveren til I gode venners lag. Bruker bare Pythons standardbibliotek.

Den viser filene i web/ og sender meldinger mellom TV-en og telefonene.
Ingenting lagres: navn og bilder går bare gjennom minnet på vei til TV-en.
Start: python server.py   (porten kommer fra PORT, ellers 8080)
"""
import asyncio
import json
import os
import re
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

WEB = Path(__file__).resolve().parent / "web"
JS, HTML = "application/javascript", "text/html"
FILES = {
    "/": ("phone.html", HTML), "/tv": ("tv.html", HTML),
    "/common.js": ("common.js", JS), "/tv.js": ("tv.js", JS),
    "/art.js": ("art.js", JS), "/arena.js": ("arena.js", JS), "/arena2.js": ("arena2.js", JS), "/art2.js": ("art2.js", JS), "/phonegames3.js": ("phonegames3.js", JS), "/scenes.js": ("scenes.js", JS), "/phonegames2.js": ("phonegames2.js", JS),
    "/clown.js": ("clown.js", JS), "/sound.js": ("sound.js", JS), "/phone.js": ("phone.js", JS), "/phonegames.js": ("phonegames.js", JS),
}
FILES.update({f"/voice/{f.name}": (f"voice/{f.name}", "audio/wav") for f in (WEB / "voice").glob("*.wav")})
SONG = re.compile(r"/musikk/([a-z]{2,12}\.mp3)")
ROOM, ID = re.compile(r"[A-Z]{4}"), re.compile(r"[a-z0-9]{2,24}")
MAX_BODY, MAX_CLIENTS, MAX_QUEUE = 300 * 1024, 300, 4 * 1024 * 1024
clients = {}  # (rom, id) -> StreamWriter


def reply(w, status, kind="text/plain", body=b"", head=False):
    w.write((f"HTTP/1.1 {status}\r\nContent-Type: {kind}; charset=utf-8\r\nContent-Length: {len(body)}\r\n"
             "Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n").encode())
    if not head:
        w.write(body)


def push(w, text):
    if w.is_closing():
        return
    if w.transport.get_write_buffer_size() > MAX_QUEUE:
        w.transport.abort()  # telefonen henger; den kobler til på nytt selv
    else:
        w.write(text.encode())


def send(room, to, data):
    msg = f"data: {data}\n\n"
    if to == "all":
        for (r, i), w in list(clients.items()):
            if r == room and i != "tv":
                push(w, msg)
    elif (room, to) in clients:
        push(clients[room, to], msg)


async def subscribe(r, w, room, cid):
    key = (room, cid)
    old = clients.pop(key, None)
    if old:
        old.close()
    clients[key] = w
    w.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache, no-transform\r\n"
            b"X-Accel-Buffering: no\r\nConnection: keep-alive\r\n\r\nretry: 1000\n\n")
    try:
        closed = asyncio.ensure_future(r.read())  # blir ferdig når telefonen kobler fra
        while not w.is_closing():
            done, _ = await asyncio.wait({closed}, timeout=5)
            if done:
                break
            push(w, ":\n\n")
        closed.cancel()
    finally:
        # Meld fra bare hvis ikke samme telefon alt er koblet til igjen.
        if clients.get(key) is w:
            del clients[key]
            if cid != "tv":
                send(room, "tv", f'{{"from":"{cid}","m":{{"t":"gone"}}}}')


async def handle(r, w):
    try:
        head = (await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 15)).decode("latin-1").split("\r\n")
        method, target = head[0].split(" ")[:2]
        url = urlsplit(target)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        size = next((int(h.split(":", 1)[1]) for h in head[1:] if h.lower().startswith("content-length:")), 0)
        room = q.get("room", "")
        if method in ("GET", "HEAD") and url.path in FILES:
            name, kind = FILES[url.path]
            reply(w, "200 OK", kind, (WEB / name).read_bytes(), method == "HEAD")
        elif method == "GET" and url.path == "/musikk/":
            names = [f.stem for f in (WEB / "musikk").glob("*.mp3") if re.fullmatch(r"[a-z]{2,12}", f.stem)]
            reply(w, "200 OK", "application/json", json.dumps(names).encode())
        elif method == "GET" and (song := SONG.fullmatch(url.path)) and (WEB / "musikk" / song[1]).is_file():
            reply(w, "200 OK", "audio/mpeg", (WEB / "musikk" / song[1]).read_bytes())
        elif method == "GET" and url.path == "/api/events":
            cid = q.get("id", "")
            if not ROOM.fullmatch(room) or not ID.fullmatch(cid) or len(clients) >= MAX_CLIENTS:
                reply(w, "400 Bad Request")
            else:
                await subscribe(r, w, room, cid)
        elif method == "POST" and url.path == "/api/send":
            if not 0 < size <= MAX_BODY:
                reply(w, "413 Too Large")
            else:
                text = (await asyncio.wait_for(r.readexactly(size), 20)).decode("utf-8")
                sender, to = q.get("from", ""), q.get("to", "")
                if not (ROOM.fullmatch(room) and ID.fullmatch(sender) and ID.fullmatch(to)) or "\n" in text or "\r" in text:
                    reply(w, "400 Bad Request")
                else:
                    send(room, to, f'{{"from":"{sender}","m":{text}}}')
                    reply(w, "204 No Content")
        else:
            reply(w, "404 Not Found")
        await w.drain()
    except (OSError, ValueError, EOFError, asyncio.TimeoutError, asyncio.LimitOverrunError):
        pass  # forbindelsen ble brutt, eller forespørselen var ugyldig
    finally:
        w.close()


async def main():
    port = int(os.environ.get("PORT", "8080"))
    server = await asyncio.start_server(handle, os.environ.get("HOST", "0.0.0.0"), port)
    print(f"Spillet kjører på port {port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
