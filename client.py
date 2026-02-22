"""
Chat Client — connects via WebSocket, authenticates with JWT
Usage:
    python client.py --host localhost --port 8765
"""

import asyncio
import websockets
import json
import argparse
import sys


async def receive_messages(websocket):
    """Background task: print incoming messages."""
    try:
        async for raw in websocket:
            msg = json.loads(raw)
            msg_type = msg.get("type")

            if msg_type in ("room_message", "direct_message"):
                tag = f"[{msg.get('room', 'DM')}]" if msg_type == "room_message" else f"[DM from {msg['sender']}]"
                offline = " (offline delivery)" if msg.get("offline_delivery") else ""
                print(f"\n{tag} {msg['sender']}: {msg['content']}{offline}")
            elif msg_type == "history":
                print("\n--- Chat History ---")
                for m in msg["messages"]:
                    print(f"  [{m['timestamp']}] {m['sender']}: {m['content']}")
                print("--- End History ---")
            elif msg_type == "online_users":
                print(f"\n[Online] {', '.join(msg['users'])}")
            elif msg_type == "error":
                print(f"\n[ERROR] {msg['message']}")
            else:
                print(f"\n[Server] {msg}")
    except websockets.exceptions.ConnectionClosed:
        print("\nDisconnected from server.")
        sys.exit(0)


async def main(host: str, port: int):
    uri = f"ws://{host}:{port}"
    print(f"Connecting to {uri} ...")

    async with websockets.connect(uri) as ws:
        print("Connected.\n")

        # Step 1: register or login
        action = input("(r)egister or (l)ogin? ").strip().lower()
        username = input("Username: ").strip()
        password = input("Password: ").strip()

        if action == "r":
            await ws.send(json.dumps({"type": "register", "username": username, "password": password}))
        else:
            await ws.send(json.dumps({"type": "login", "username": username, "password": password}))

        auth_response = json.loads(await ws.recv())
        if auth_response["type"] not in ("logged_in", "registered"):
            print(f"Auth failed: {auth_response.get('message')}")
            return

        token = auth_response["token"]
        print(f"\nAuthenticated as '{username}'. Token received.\n")

        # Start background receiver
        recv_task = asyncio.create_task(receive_messages(ws))

        # Join default room
        await ws.send(json.dumps({"type": "join_room", "token": token, "room": "general"}))
        await asyncio.sleep(0.2)

        print("Commands:")
        print("  /join <room>          — join a room")
        print("  /dm <user> <msg>      — direct message")
        print("  /history room <room>  — room history")
        print("  /history dm <user>    — DM history")
        print("  /online               — list online users")
        print("  /quit                 — exit")
        print("  <anything else>       — send to current room\n")

        current_room = "general"

        while True:
            try:
                line = await asyncio.get_event_loop().run_in_executor(None, input, f"[{current_room}] > ")
            except EOFError:
                break

            line = line.strip()
            if not line:
                continue

            if line == "/quit":
                break
            elif line.startswith("/join "):
                current_room = line.split(" ", 1)[1].strip()
                await ws.send(json.dumps({"type": "join_room", "token": token, "room": current_room}))
            elif line.startswith("/dm "):
                parts = line.split(" ", 2)
                if len(parts) < 3:
                    print("Usage: /dm <user> <message>")
                    continue
                await ws.send(json.dumps({
                    "type": "direct_message", "token": token,
                    "recipient": parts[1], "content": parts[2]
                }))
            elif line.startswith("/history room "):
                room = line.split(" ", 2)[2].strip()
                await ws.send(json.dumps({"type": "get_history", "token": token, "room": room}))
            elif line.startswith("/history dm "):
                user = line.split(" ", 2)[2].strip()
                await ws.send(json.dumps({"type": "get_history", "token": token, "recipient": user}))
            elif line == "/online":
                await ws.send(json.dumps({"type": "online_users", "token": token}))
            else:
                await ws.send(json.dumps({
                    "type": "room_message", "token": token,
                    "room": current_room, "content": line
                }))

        recv_task.cancel()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", default=8765, type=int)
    args = parser.parse_args()
    asyncio.run(main(args.host, args.port))
