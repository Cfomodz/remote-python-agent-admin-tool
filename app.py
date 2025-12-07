"""ByeByeIssue Hub Server - Flask/SocketIO remote control hub"""

import os
import base64
from flask import Flask, render_template, request
from flask_socketio import SocketIO, emit
import eventlet

eventlet.monkey_patch()

app = Flask(__name__)
app.config['SECRET_KEY'] = 'YOUR_VERY_SECRET_FLASK_KEY_CHANGE_ME!'
SHARED_SECRET_KEY = "YOUR_VERY_SECRET_KEY_CHANGE_ME"

sio = SocketIO(app, async_mode='eventlet', cors_allowed_origins="*", max_http_buffer_size=2 * 1024 * 1024)

connected_clients = {}
active_downloads = {}


@app.route('/')
def index():
    return render_template('index.html')


@sio.on('connect')
def handle_connect():
    sid = request.sid
    auth = request.args.get('token')
    client_ip = request.remote_addr
    client_port = request.environ.get('REMOTE_PORT')
    address = f"{client_ip}:{client_port}" if client_port else client_ip
    
    is_agent = auth is not None
    if is_agent:
        if auth != SHARED_SECRET_KEY:
            print(f"Agent auth failed: SID={sid}")
            return False
        connected_clients[sid] = {
            'id': sid, 'name': f'Agent-{sid[:5]}',
            'os': 'Unknown', 'status': 'connected', 'address': address
        }
        print(f"Agent connected: SID={sid}")
        sio.emit('updateClientList', list(connected_clients.values()))


@sio.on('disconnect')
def handle_disconnect():
    sid = request.sid
    if sid in connected_clients:
        del connected_clients[sid]
        print(f"Agent disconnected: SID={sid}")
        sio.emit('updateClientList', list(connected_clients.values()))
    if sid in active_downloads:
        del active_downloads[sid]


@sio.on('clientInfo')
def handle_client_info(info):
    sid = request.sid
    if sid in connected_clients:
        connected_clients[sid]['name'] = info.get('hostname', connected_clients[sid]['name'])
        connected_clients[sid]['os'] = info.get('os', connected_clients[sid]['os'])
        sio.emit('updateClientList', list(connected_clients.values()))


@sio.on('commandResult')
def handle_command_result(data):
    agent_sid = request.sid
    sio.emit('commandOutput', {'clientId': agent_sid, 'output': data.get('output'), 'error': data.get('error')})


@sio.on('fileListResult')
def handle_file_list_result(data):
    agent_sid = request.sid
    sio.emit('fileListResponse', {
        'clientId': agent_sid, 'files': data.get('files'),
        'path': data.get('path'), 'error': data.get('error')
    })


@sio.on('fileContentResult')
def handle_file_content_result(data):
    agent_sid = request.sid
    sio.emit('fileContentResponse', {
        'clientId': agent_sid, 'fileName': data.get('fileName'),
        'content': data.get('content'), 'error': data.get('error')
    })


@sio.on('executeRemoteCommand')
def handle_execute_remote_command(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    command = data.get('command')
    if target_client_id in connected_clients:
        sio.emit('executeCommand', {'command': command}, room=target_client_id)
    else:
        emit('commandOutput', {'clientId': target_client_id, 'error': f'Client {target_client_id} not connected.'}, room=web_ui_sid)


@sio.on('requestFileList')
def handle_request_file_list(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    path_to_list = data.get('pathToList')
    if target_client_id in connected_clients:
        sio.emit('listFiles', {'path': path_to_list}, room=target_client_id)
    else:
        emit('fileListResponse', {'clientId': target_client_id, 'error': f'Client {target_client_id} not connected.'}, room=web_ui_sid)


@sio.on('requestFileContent')
def handle_request_file_content(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    file_path = data.get('filePath')
    if target_client_id in connected_clients:
        sio.emit('getFileContent', {'filePath': file_path}, room=target_client_id)
    else:
        emit('fileContentResponse', {'clientId': target_client_id, 'error': f'Client {target_client_id} not connected.'}, room=web_ui_sid)


# File Upload (Web UI -> Agent)

@sio.on('uploadStart')
def handle_upload_start(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    if target_client_id in connected_clients:
        sio.emit('prepareUpload', {
            'fileName': data.get('fileName'),
            'destinationPath': data.get('destinationPath'),
            'totalSize': data.get('totalSize')
        }, room=target_client_id)
    else:
        emit('uploadError', {'fileName': data.get('fileName'), 'error': 'Target client not connected.'}, room=web_ui_sid)


@sio.on('uploadChunk')
def handle_upload_chunk(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    if target_client_id in connected_clients:
        sio.emit('receiveChunk', {
            'fileName': data.get('fileName'),
            'chunkNum': data.get('chunkNum'),
            'totalChunks': data.get('totalChunks'),
            'chunkData_b64': data.get('chunkData')
        }, room=target_client_id)
        if data.get('chunkNum') % 10 == 0 or data.get('chunkNum') == data.get('totalChunks'):
            emit('uploadProgress', {
                'clientId': target_client_id, 'fileName': data.get('fileName'),
                'chunkNum': data.get('chunkNum'), 'totalChunks': data.get('totalChunks')
            }, room=web_ui_sid)
    else:
        emit('uploadError', {'fileName': data.get('fileName'), 'error': 'Target client disconnected.'}, room=web_ui_sid)


@sio.on('uploadEnd')
def handle_upload_end(data):
    target_client_id = data.get('targetClientId')
    if target_client_id in connected_clients:
        sio.emit('finalizeUpload', {
            'fileName': data.get('fileName'),
            'destinationPath': data.get('destinationPath')
        }, room=target_client_id)


@sio.on('uploadComplete_agent')
def handle_upload_complete_agent(data):
    agent_sid = request.sid
    sio.emit('uploadComplete', {'clientId': agent_sid, 'fileName': data.get('fileName')})


@sio.on('uploadError_agent')
def handle_upload_error_agent(data):
    agent_sid = request.sid
    sio.emit('uploadError', {'clientId': agent_sid, 'fileName': data.get('fileName'), 'error': data.get('error')})


# File Download (Agent -> Web UI)

@sio.on('requestDownload')
def handle_request_download(data):
    web_ui_sid = request.sid
    target_client_id = data.get('targetClientId')
    file_path = data.get('filePath')
    if target_client_id in connected_clients:
        active_downloads[web_ui_sid] = {'agent_sid': target_client_id, 'filePath': file_path}
        sio.emit('startSendingFile', {'filePath': file_path}, room=target_client_id)
    else:
        emit('downloadError', {'filePath': file_path, 'error': 'Target client not connected.'}, room=web_ui_sid)


@sio.on('downloadChunk_agent')
def handle_download_chunk_agent(data):
    agent_sid = request.sid
    file_path = data.get('filePath')
    chunk_num = data.get('chunkNum')
    total_chunks = data.get('totalChunks')

    requesting_web_ui_sid = None
    for web_sid, download_info in active_downloads.items():
        if download_info['agent_sid'] == agent_sid and download_info['filePath'] == file_path:
            requesting_web_ui_sid = web_sid
            break

    if requesting_web_ui_sid:
        emit('downloadChunk', {
            'clientId': agent_sid, 'filePath': file_path,
            'chunkData': data.get('chunkData_b64'),
            'chunkNum': chunk_num, 'totalChunks': total_chunks
        }, room=requesting_web_ui_sid)
        if chunk_num == total_chunks and requesting_web_ui_sid in active_downloads:
            del active_downloads[requesting_web_ui_sid]


@sio.on('downloadError_agent')
def handle_download_error_agent(data):
    agent_sid = request.sid
    file_path = data.get('filePath')
    
    for web_sid, download_info in list(active_downloads.items()):
        if download_info['agent_sid'] == agent_sid and download_info['filePath'] == file_path:
            emit('downloadError', {'clientId': agent_sid, 'filePath': file_path, 'error': data.get('error')}, room=web_sid)
            del active_downloads[web_sid]
            break


if __name__ == '__main__':
    port = 5000
    print(f"🚀 Hub server starting on http://0.0.0.0:{port}")
    print(f"   Secret Key: {SHARED_SECRET_KEY}")
    sio.run(app, host='0.0.0.0', port=port, debug=True, use_reloader=False)
