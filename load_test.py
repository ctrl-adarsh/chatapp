"""
Load test: simulates N concurrent WebSocket users
Usage: python load_test.py --users 100 --messages 5
"""

import asyncio
import websockets
import json
import argparse
import time

SERVER = "ws://localhost:8765"


async def simulate_user(user_id: int, n_messages: int, results: list):
    username = f"loaduser_{user_id}"
    password = "testpass"
    t_start = time.time()

    try:
        async with websockets.connect(SERVER) as ws:
            # Register
            await ws.send(json.dumps({"type": "register", "username": username, "password": password}))
            resp = json.loads(await ws.recv())
            if resp["type"] not in ("registered", "logged_in"):
                # Already registered, login
                await ws.send(json.dumps({"type": "login", "username": username, "password": password}))
                resp = json.loads(await ws.recv())

            token = resp.get("token")
            if not token:
                results.append({"user": username, "success": False, "error": "No token"})
                return

            # Join room
            await ws.send(json.dumps({"type": "join_room", "token": token, "room": "loadtest"}))
            await asyncio.sleep(0.05)

            # Send N messages
            for i in range(n_messages):
                await ws.send(json.dumps({
                    "type": "room_message",
                    "token": token,
                    "room": "loadtest",
                    "content": f"Hello from {username}, message {i+1}"
                }))
                await asyncio.sleep(0.05)

            elapsed = time.time() - t_start
            results.append({"user": username, "success": True, "elapsed": round(elapsed, 2)})

    except Exception as e:
        results.append({"user": username, "success": False, "error": str(e)})


async def run_load_test(n_users: int, n_messages: int):
    print(f"Starting load test: {n_users} concurrent users, {n_messages} messages each")
    results = []
    t0 = time.time()

    tasks = [simulate_user(i, n_messages, results) for i in range(n_users)]
    await asyncio.gather(*tasks)

    total = time.time() - t0
    success = sum(1 for r in results if r["success"])
    failed = n_users - success
    avg_time = sum(r["elapsed"] for r in results if r.get("elapsed")) / max(success, 1)

    print(f"\n=== Load Test Results ===")
    print(f"  Total users:    {n_users}")
    print(f"  Successful:     {success}")
    print(f"  Failed:         {failed}")
    print(f"  Total messages: {success * n_messages}")
    print(f"  Total time:     {total:.2f}s")
    print(f"  Avg user time:  {avg_time:.2f}s")
    print(f"  Throughput:     {success * n_messages / total:.1f} msgs/sec")

    if failed > 0:
        print("\nFailed users:")
        for r in results:
            if not r["success"]:
                print(f"  {r['user']}: {r.get('error')}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", default=100, type=int, help="Number of concurrent users")
    parser.add_argument("--messages", default=5, type=int, help="Messages per user")
    args = parser.parse_args()
    asyncio.run(run_load_test(args.users, args.messages))
