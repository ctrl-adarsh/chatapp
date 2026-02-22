# Real-Time Chat System

A production-ready multi-user chat system built with WebSockets, Redis Pub/Sub, JWT authentication, SQLite persistence, and Docker.

## Architecture

```
Client (WebSocket) ──► Server (asyncio + websockets)
                              │
                    ┌─────────┴─────────┐
                    │                   │
               Redis Pub/Sub        SQLite DB
            (rooms + offline queue)  (message history)
```

- **WebSocket** — persistent full-duplex connections (replaces raw TCP)
- **Redis Pub/Sub** — room-based message broadcasting across all subscribers
- **Redis List** — offline message queue; delivered on reconnect
- **SQLite** — persistent chat history and user storage
- **JWT** — stateless authentication (24hr tokens)
- **asyncio** — single-threaded async I/O supporting 100+ concurrent users
- **Docker + Compose** — containerized, one-command deployment

## Quick Start

### With Docker (recommended)

```bash
cd docker
docker-compose up --build
```

### Without Docker

```bash
# Start Redis
redis-server

# Install dependencies
cd server
pip install -r requirements.txt

# Start server
python server.py
```

### Run the client

```bash
cd client
pip install websockets PyJWT
python client.py --host localhost --port 8765
```

### Load test (100 concurrent users)

```bash
cd server
python load_test.py --users 100 --messages 5
```

## Client Commands

| Command | Description |
|---|---|
| `/join <room>` | Join a chat room |
| `/dm <user> <msg>` | Send a direct message |
| `/history room <room>` | Fetch room history |
| `/history dm <user>` | Fetch DM history |
| `/online` | List online users |
| `<message>` | Send to current room |

## Message Flow

### Room Message (Pub/Sub)
```
User A sends → Server → Redis PUBLISH room:general
                              │
                    Redis delivers to all subscribers
                              │
                    Each subscriber's listener task
                    forwards message to their WebSocket
```

### Direct Message (with offline queue)
```
User A → Server → Is User B online?
                   YES → deliver via WebSocket
                   NO  → RPUSH offline:UserB (Redis)
                              │
                   When B reconnects → LPOP and deliver all
```

## Project Structure

```
chat-app/
├── server/
│   ├── server.py        # Main WebSocket server
│   ├── load_test.py     # Concurrent user load test
│   └── requirements.txt
├── client/
│   └── client.py        # Interactive CLI client
└── docker/
    ├── Dockerfile
    └── docker-compose.yml
```

---

## Resume Bullet Points

Use these for your resume:

- Built a multi-user real-time messaging system using **WebSockets** and **asyncio**, supporting **100+ concurrent connections** with a pub/sub architecture via **Redis**
- Implemented **JWT-based authentication**, offline message queuing (Redis Lists), and persistent chat history (SQLite)  
- Containerized the full stack using **Docker Compose** (server + Redis), enabling one-command deployment
- Validated horizontal scalability via a custom load test simulating 100 concurrent users sending messages simultaneously
