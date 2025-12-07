"""ByeByeIssue Agent - Run on remote machines to enable control from the hub"""

import socketio
import subprocess
import platform
import time
import sys
import base64
import signal
import threading
from pathlib import Path

# Configuration
HUB_SERVER_URL = "ws://49.13.192.137:5000"
SHARED_SECRET_KEY = "YOUR_VERY_SECRET_KEY_CHANGE_ME"
CHUNK_SIZE = 1024 * 1024  # 1MB

sio = socketio.Client(reconnection_attempts=5, reconnection_delay=3)
keep_running = True
active_uploads = {}
upload_lock = threading.Lock()


def get_system_info():
    return {
        'hostname': platform.node(),
        'os': f"{platform.system()} {platform.release()} ({platform.machine()})"
    }


def execute_command(command):
    try:
        result = subprocess.run(
            command, shell=True, capture_output=True, text=True,
            encoding='utf-8', errors='ignore', timeout=30
        )
        output = result.stdout
        error = result.stderr if result.returncode != 0 else None
        if result.returncode != 0:
            error = f"Exit code {result.returncode}.\n{error or ''}"
        return output, error
    except subprocess.TimeoutExpired:
        return "", "Command timed out after 30 seconds."
    except Exception as e:
        return "", f"Failed to execute: {e}"


def list_directory(dir_path_str):
    try:
        if not dir_path_str:
            dir_path_str = str(Path.home())
        dir_path = Path(dir_path_str).resolve()
        if not dir_path.is_dir():
            return [], f"Not a directory: {dir_path_str}"
        files = []
        for item in dir_path.iterdir():
            try:
                files.append({'name': item.name, 'isDirectory': item.is_dir()})
            except OSError:
                pass
        return files, None
    except Exception as e:
        return [], f"Failed to list: {e}"


def read_file_content(file_path_str):
    try:
        if not file_path_str:
            return "", "No file path provided."
        file_path = Path(file_path_str).resolve()
        if not file_path.is_file():
            return "", f"Not a file: {file_path_str}"
        if file_path.stat().st_size > 5 * 1024 * 1024:
            return "", "File too large (>5MB)."
        try:
            content = file_path.read_text(encoding='utf-8')
        except UnicodeDecodeError:
            content = file_path.read_bytes().decode('utf-8', errors='replace')
            content += "\n\n[Warning: File was not valid UTF-8]"
        return content, None
    except Exception as e:
        return "", f"Failed to read: {e}"


@sio.event
def connect():
    print(f"✅ Connected to Hub. SID: {sio.sid}")
    sio.emit('clientInfo', get_system_info())


@sio.event
def connect_error(data):
    print(f"❌ Connection failed: {data}")


@sio.event
def disconnect():
    print("🔌 Disconnected from Hub.")


@sio.on('executeCommand')
def on_execute_command(data):
    command = data.get('command')
    if not command:
        sio.emit('commandResult', {'output': '', 'error': 'Empty command.'})
        return
    output, error = execute_command(command)
    sio.emit('commandResult', {'output': output, 'error': error})


@sio.on('listFiles')
def on_list_files(data):
    path_to_list = data.get('path')
    files, error = list_directory(path_to_list)
    sio.emit('fileListResult', {'path': path_to_list, 'files': files, 'error': error})


@sio.on('getFileContent')
def on_get_file_content(data):
    file_path = data.get('filePath')
    content, error = read_file_content(file_path)
    file_name = Path(file_path).name if file_path else ""
    sio.emit('fileContentResult', {'filePath': file_path, 'fileName': file_name, 'content': content, 'error': error})


# File Upload (receiving from Hub)

@sio.on('prepareUpload')
def on_prepare_upload(data):
    file_name = data.get('fileName')
    dest_path_str = data.get('destinationPath')
    
    if not file_name or not dest_path_str:
        sio.emit('uploadError_agent', {'fileName': file_name, 'error': 'Missing filename or path.'})
        return

    try:
        dest_dir = Path(dest_path_str).resolve()
        if not dest_dir.is_dir():
            sio.emit('uploadError_agent', {'fileName': file_name, 'error': 'Invalid destination.'})
            return

        target_file_path = dest_dir / file_name
        upload_key = str(target_file_path)

        with upload_lock:
            if upload_key in active_uploads:
                try:
                    active_uploads[upload_key]['file'].close()
                except:
                    pass
            file_handle = target_file_path.open('wb')
            active_uploads[upload_key] = {'file': file_handle, 'path': target_file_path, 'received_chunks': set()}

    except PermissionError:
        sio.emit('uploadError_agent', {'fileName': file_name, 'error': 'Permission denied.'})
    except Exception as e:
        sio.emit('uploadError_agent', {'fileName': file_name, 'error': str(e)})


@sio.on('receiveChunk')
def on_receive_chunk(data):
    file_name = data.get('fileName')
    chunk_num = data.get('chunkNum')
    chunk_data_b64 = data.get('chunkData_b64')

    upload_info = None
    found_key = None

    with upload_lock:
        for key, info in active_uploads.items():
            if Path(key).name == file_name:
                upload_info = info
                found_key = key
                break

        if not upload_info:
            return

        if chunk_num in upload_info['received_chunks']:
            return

        try:
            chunk_data = base64.b64decode(chunk_data_b64)
            upload_info['file'].write(chunk_data)
            upload_info['received_chunks'].add(chunk_num)
        except Exception as e:
            sio.emit('uploadError_agent', {'fileName': file_name, 'error': str(e)})
            try:
                upload_info['file'].close()
            except:
                pass
            if found_key in active_uploads:
                del active_uploads[found_key]


@sio.on('finalizeUpload')
def on_finalize_upload(data):
    file_name = data.get('fileName')
    upload_info = None
    found_key = None

    with upload_lock:
        for key, info in active_uploads.items():
            if Path(key).name == file_name:
                upload_info = info
                found_key = key
                break

        if not upload_info:
            return

        try:
            upload_info['file'].close()
            sio.emit('uploadComplete_agent', {'fileName': file_name})
        except Exception as e:
            sio.emit('uploadError_agent', {'fileName': file_name, 'error': str(e)})
        finally:
            if found_key in active_uploads:
                del active_uploads[found_key]


# File Download (sending to Hub)

def send_file_in_chunks(file_path_str):
    try:
        if not file_path_str:
            raise ValueError("No file path provided.")

        file_path = Path(file_path_str).resolve()
        if not file_path.is_file():
            raise FileNotFoundError(f"File not found: {file_path}")

        file_size = file_path.stat().st_size
        total_chunks = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
        chunk_num = 0

        with file_path.open('rb') as f:
            while True:
                chunk_data = f.read(CHUNK_SIZE)
                if not chunk_data:
                    break
                chunk_num += 1
                chunk_data_b64 = base64.b64encode(chunk_data).decode('utf-8')
                sio.emit('downloadChunk_agent', {
                    'filePath': file_path_str,
                    'chunkData_b64': chunk_data_b64,
                    'chunkNum': chunk_num,
                    'totalChunks': total_chunks
                })

    except Exception as e:
        sio.emit('downloadError_agent', {'filePath': file_path_str, 'error': str(e)})


@sio.on('startSendingFile')
def on_start_sending_file(data):
    file_path = data.get('filePath')
    thread = threading.Thread(target=send_file_in_chunks, args=(file_path,))
    thread.daemon = True
    thread.start()


def signal_handler(signum, frame):
    global keep_running
    print(f"\nShutting down...")
    keep_running = False
    
    with upload_lock:
        for key, info in active_uploads.items():
            try:
                info['file'].close()
            except:
                pass
    active_uploads.clear()

    if sio.connected:
        sio.disconnect()
    time.sleep(0.5)
    sys.exit(0)


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


if __name__ == '__main__':
    print(f"🐍 Agent starting, connecting to {HUB_SERVER_URL}")
    while keep_running:
        try:
            sio.connect(HUB_SERVER_URL, auth={'token': SHARED_SECRET_KEY}, transports=['websocket'])
            sio.wait()
        except socketio.exceptions.ConnectionError as e:
            print(f"Connection error: {e}. Retrying...")
            if not keep_running:
                break
            time.sleep(5)
        except Exception as e:
            print(f"Error: {e}. Retrying...")
            if not keep_running:
                break
            if sio.connected:
                try:
                    sio.disconnect()
                except:
                    pass
            time.sleep(10)
    print("Agent stopped.")
