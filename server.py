"""
Real-time Chat Server
Architecture: WebSocket + Redis Pub/Sub + SQLite persistence + JWT Auth
Supports 100+ concurrent users via async I/O
"""

import asyncio
import websockets
import json
import sqlite3
import redis
import jwt
import hashlib
import os
import logging
from datetime import datetime, timedelta
from typing import Dict, Set

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ------- Config -------
SECRET_KEY = os.getenv("JWT_SECRET", "supersecretkey")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
DB_PATH = os.getenv("DB_PATH", "chat.db")
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", 8765))

# ------- In-memory state -------
# username -> websocket (online users)
connected_clients: Dict[str, websockets.WebSocketServerProtocol] = {}


# ========================
# DATABASE LAYER (SQLite)
# ========================

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            created_at TEXT DEFAULT (datetime('now'))
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT NOT NULL,
            recipient TEXT,
            room TEXT,
            content TEXT NOT NULL,
            timestamp TEXT DEFAULT (datetime('now')),
            delivered INTEGER DEFAULT 0
        )
    """)
    conn.commit()
    conn.close()
    logger.info("Database initialized")


def save_message(sender: str, content: str, recipient: str = None, room: str = None, delivered: bool = True):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT INTO messages (sender, recipient, room, content, delivered) VALUES (?,?,?,?,?)",
        (sender, recipient, room, content, 1 if delivered else 0)
    )
    conn.commit()
    conn.close()


def get_chat_history(room: str = None, user1: str = None, user2: str = None, limit: int = 50):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if room:
        c.execute(
            "SELECT sender, content, timestamp FROM messages WHERE room=? ORDER BY id DESC LIMIT ?",
            (room, limit)
        )
    else:
        c.execute(
            """SELECT sender, content, timestamp FROM messages
               WHERE (sender=? AND recipient=?) OR (sender=? AND recipient=?)
               ORDER BY id DESC LIMIT ?""",
            (user1, user2, user2, user1, limit)
        )
    rows = c.fetchall()
    conn.close()
    return [{"sender": r[0], "content": r[1], "timestamp": r[2]} for r in reversed(rows)]


def register_user(username: str, password: str) -> bool:
    password_hash = hashlib.sha256(password.encode()).hexdigest()
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("INSERT INTO users (username, password_hash) VALUES (?,?)", (username, password_hash))
        conn.commit()
        conn.close()
        return True
    except sqlite3.IntegrityError:
        return False


def authenticate_user(username: str, password: str) -> bool:
    password_hash = hashlib.sha256(password.encode()).hexdigest()
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id FROM users WHERE username=? AND password_hash=?", (username, password_hash))
    result = c.fetchone()
    conn.close()
    return result is not None


# ========================
# JWT LAYER
# ========================

def generate_token(username: str) -> str:
    payload = {
        "sub": username,
        "exp": datetime.utcnow() + timedelta(hours=24)
    }
    return jwt.encode(payload, SECRET_KEY, algorithm="HS256")


def verify_token(token: str) -> str | None:
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=["HS256"])
        return payload["sub"]
    except jwt.ExpiredSignatureError:
        logger.warning("Token expired")
        return None
    except jwt.InvalidTokenError:
        logger.warning("Invalid token")
        return None


# ========================
# REDIS PUB/SUB LAYER
# ========================

redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def queue_offline_message(recipient: str, message: dict):
    """Push message to Redis list for offline user delivery."""
    redis_client.rpush(f"offline:{recipient}", json.dumps(message))
    logger.info(f"Queued offline message for {recipient}")


async def deliver_offline_messages(username: str, websocket):
    """Flush Redis queue for a user who just came online."""
    key = f"offline:{username}"
    while True:
        raw = redis_client.lpop(key)
        if not raw:
            break
        msg = json.loads(raw)
        msg["offline_delivery"] = True
        await websocket.send(json.dumps(msg))
    logger.info(f"Delivered offline messages to {username}")


async def redis_pubsub_listener(room: str, websocket, username: str):
    """Subscribe to a Redis channel (room) and forward messages to the websocket."""
    pubsub = redis_client.pubsub()
    pubsub.subscribe(f"room:{room}")
    logger.info(f"{username} subscribed to room:{room}")
    try:
        while True:
            message = pubsub.get_message(ignore_subscribe_messages=True)
            if message and message["type"] == "message":
                await websocket.send(message["data"])
            await asyncio.sleep(0.01)
    except (websockets.exceptions.ConnectionClosed, asyncio.CancelledError):
        pubsub.unsubscribe(f"room:{room}")


# ========================
# MESSAGE HANDLERS
# ========================

async def handle_register(data: dict) -> dict:
    username = data.get("username", "").strip()
    password = data.get("password", "")
    if not username or not password:
        return {"type": "error", "message": "Username and password required"}
    if register_user(username, password):
        token = generate_token(username)
        return {"type": "registered", "token": token, "username": username}
    return {"type": "error", "message": "Username already taken"}


async def handle_login(data: dict) -> dict:
    username = data.get("username", "")
    password = data.get("password", "")
    if authenticate_user(username, password):
        token = generate_token(username)
        return {"type": "logged_in", "token": token, "username": username}
    return {"type": "error", "message": "Invalid credentials"}


async def handle_room_message(sender: str, data: dict):
    room = data.get("room", "general")
    content = data.get("content", "")
    msg = {
        "type": "room_message",
        "sender": sender,
        "room": room,
        "content": content,
        "timestamp": datetime.utcnow().isoformat()
    }
    # Publish to Redis channel — all subscribers in the room receive it
    redis_client.publish(f"room:{room}", json.dumps(msg))
    save_message(sender, content, room=room)


async def handle_direct_message(sender: str, data: dict):
    recipient = data.get("recipient", "")
    content = data.get("content", "")
    msg = {
        "type": "direct_message",
        "sender": sender,
        "recipient": recipient,
        "content": content,
        "timestamp": datetime.utcnow().isoformat()
    }
    if recipient in connected_clients:
        # Online — deliver immediately
        await connected_clients[recipient].send(json.dumps(msg))
        save_message(sender, content, recipient=recipient, delivered=True)
    else:
        # Offline — queue in Redis for later delivery
        queue_offline_message(recipient, msg)
        save_message(sender, content, recipient=recipient, delivered=False)


async def handle_history(sender: str, data: dict) -> dict:
    room = data.get("room")
    recipient = data.get("recipient")
    if room:
        history = get_chat_history(room=room)
    elif recipient:
        history = get_chat_history(user1=sender, user2=recipient)
    else:
        return {"type": "error", "message": "Specify room or recipient"}
    return {"type": "history", "messages": history}


# ========================
# MAIN CONNECTION HANDLER
# ========================

async def handler(websocket, path):
    username = None
    room_tasks: list[asyncio.Task] = []
    subscribed_rooms: Set[str] = set()

    try:
        async for raw_message in websocket:
            try:
                data = json.loads(raw_message)
            except json.JSONDecodeError:
                await websocket.send(json.dumps({"type": "error", "message": "Invalid JSON"}))
                continue

            msg_type = data.get("type")

            # ---- Auth actions (no token needed) ----
            if msg_type == "register":
                response = await handle_register(data)
                await websocket.send(json.dumps(response))
                continue

            if msg_type == "login":
                response = await handle_login(data)
                await websocket.send(json.dumps(response))
                if response["type"] == "logged_in":
                    username = response["username"]
                    connected_clients[username] = websocket
                    logger.info(f"{username} connected. Online: {len(connected_clients)}")
                    await deliver_offline_messages(username, websocket)
                continue

            # ---- All other actions require a valid token ----
            token = data.get("token")
            if not token:
                await websocket.send(json.dumps({"type": "error", "message": "Token required"}))
                continue

            verified_user = verify_token(token)
            if not verified_user:
                await websocket.send(json.dumps({"type": "error", "message": "Invalid or expired token"}))
                continue

            # Allow re-auth (e.g. reconnect with token directly)
            if username is None:
                username = verified_user
                connected_clients[username] = websocket
                await deliver_offline_messages(username, websocket)

            # ---- Authenticated actions ----
            if msg_type == "join_room":
                room = data.get("room", "general")
                if room not in subscribed_rooms:
                    task = asyncio.create_task(redis_pubsub_listener(room, websocket, username))
                    room_tasks.append(task)
                    subscribed_rooms.add(room)
                    await websocket.send(json.dumps({"type": "joined_room", "room": room}))

            elif msg_type == "room_message":
                await handle_room_message(username, data)

            elif msg_type == "direct_message":
                await handle_direct_message(username, data)

            elif msg_type == "get_history":
                response = await handle_history(username, data)
                await websocket.send(json.dumps(response))

            elif msg_type == "online_users":
                await websocket.send(json.dumps({
                    "type": "online_users",
                    "users": list(connected_clients.keys())
                }))

            else:
                await websocket.send(json.dumps({"type": "error", "message": f"Unknown type: {msg_type}"}))

    except websockets.exceptions.ConnectionClosed:
        logger.info(f"{username} disconnected")
    finally:
        for task in room_tasks:
            task.cancel()
        if username and username in connected_clients:
            del connected_clients[username]
            logger.info(f"{username} removed. Online: {len(connected_clients)}")


# ========================
# ENTRY POINT
# ========================

async def main():
    init_db()
    logger.info(f"Chat server starting on ws://{HOST}:{PORT}")
    async with websockets.serve(handler, HOST, PORT, max_size=2**20):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
