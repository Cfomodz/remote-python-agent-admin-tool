# ByeByeIssue

A simple remote administration tool with a Flask/SocketIO hub and Python agents.

## Components

- **app.py** - Hub server (run on your control machine)
- **client_agent.py** - Agent (run on remote machines)
- **templates/index.html** - Web UI

## Setup

1. Install dependencies:
   ```bash
   pip install flask flask-socketio eventlet python-socketio
   ```

2. Edit the `SHARED_SECRET_KEY` in both `app.py` and `client_agent.py`

3. Edit `HUB_SERVER_URL` in `client_agent.py` to point to your hub

4. Start the hub:
   ```bash
   python app.py
   ```

5. On remote machines, run the agent:
   ```bash
   python client_agent.py
   ```

6. Open http://localhost:5000 in your browser

## Features

- Execute commands on remote machines
- Browse remote file systems
- Upload/download files
- Real-time connection status
