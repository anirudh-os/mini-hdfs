# datanode/datanode_server.py

import socket
import threading
import json
import os
import logging
import time
import sys

# We need to import config from the parent directory
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import NAMENODE_IP, NAMENODE_PORT, HEARTBEAT_INTERVAL, DATANODES, CHUNK_SIZE

class Datanode:
    def __init__(self, node_id):
        self.node_id = node_id
        self.config = DATANODES[node_id]
        self.ip = self.config['ip']
        self.port = self.config['port']
        self.storage_path = self.config['storage_path']

        # Ensure storage directory exists
        os.makedirs(self.storage_path, exist_ok=True)

        # Setup Datanode-specific logging
        self.logger = logging.getLogger(f"Datanode-{self.node_id}")
        self.logger.setLevel(logging.DEBUG)
        formatter = logging.Formatter(
            f'%(asctime)s - [{self.node_id}] - %(levelname)s - %(message)s'
        )
        # Log to its own file
        fh = logging.FileHandler(f"datanode/datanode_{self.node_id}.log")
        fh.setFormatter(formatter)
        sh = logging.StreamHandler()
        sh.setFormatter(formatter)
        self.logger.addHandler(fh)
        self.logger.addHandler(sh)
        
        self.logger.info(f"Datanode {self.node_id} initialized. Storage: {self.storage_path}")

    def start_heartbeat(self):
        """Starts the heartbeat sender thread."""
        while True:
            try:
                # We can use UDP for heartbeats - lightweight
                # Or stick to TCP for simplicity
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.connect((NAMENODE_IP, NAMENODE_PORT))
                    heartbeat_msg = json.dumps({
                        "type": "heartbeat",
                        "node_id": self.node_id,
                        "free_space": 10 * 1024 * 1024 * 1024 # Dummy value for now
                    })
                    s.sendall(heartbeat_msg.encode('utf-8'))
                self.logger.debug("Heartbeat sent.")
            except Exception as e:
                self.logger.warning(f"Failed to send heartbeat: {e}")
            
            time.sleep(HEARTBEAT_INTERVAL)

    def start_listener(self):
        """Starts the main TCP listener for chunk requests."""
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind((self.ip, self.port))
        server_socket.listen(5)
        self.logger.info(f"Datanode listening on {self.ip}:{self.port}")

        while True:
            conn, addr = server_socket.accept()
            self.logger.debug(f"Accepted connection from {addr}")
            # Handle each request in a new thread
            handler_thread = threading.Thread(
                target=self.handle_request, 
                args=(conn,)
            )
            handler_thread.start()

    def handle_request(self, conn):
        """Handles a single store_chunk or retrieve_chunk request."""
        try:
            # 1. Read the header
            header_data = conn.recv(1024).decode('utf-8')
            request = json.loads(header_data)
            self.logger.info(f"Received request: {request['type']}")

            if request['type'] == 'store_chunk':
                self.handle_store_chunk(conn, request)
            
            # TODO: Add handler for 'retrieve_chunk' (for downloads)
            
            else:
                self.logger.error(f"Unknown request type: {request['type']}")

        except Exception as e:
            self.logger.error(f"Error handling request: {e}")
        finally:
            conn.close()

    def handle_store_chunk(self, conn, request):
        """Reads chunk data from socket and saves it to disk."""
        chunk_id = request['chunk_id']
        chunk_size = request['size']
        chunk_path = os.path.join(self.storage_path, chunk_id)

        try:
            with open(chunk_path, 'wb') as f:
                bytes_received = 0
                while bytes_received < chunk_size:
                    # Read remaining bytes, or a buffer size, whichever is smaller
                    bytes_to_read = min(CHUNK_SIZE - bytes_received, 4096)
                    data = conn.recv(bytes_to_read)
                    if not data:
                        # Connection broke unexpectedly
                        raise Exception("Connection lost before chunk was fully received")
                    f.write(data)
                    bytes_received += len(data)

            self.logger.info(f"Successfully stored chunk: {chunk_id}")
            
            # Send ACK
            ack_msg = json.dumps({
                "type": "store_ack",
                "chunk_id": chunk_id,
                "status": "success"
            })
            conn.sendall(ack_msg.encode('utf-8'))

        except Exception as e:
            self.logger.error(f"Failed to store chunk {chunk_id}: {e}")
            # Send NACK (Negative Ack)
            nack_msg = json.dumps({
                "type": "store_ack",
                "chunk_id": chunk_id,
                "status": "error",
                "message": str(e)
            })
            conn.sendall(nack_msg.encode('utf-8'))


# --- Main Execution ---
if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in DATANODES:
        print("Usage: python datanode_server.py [datanode_0 | datanode_1]")
        sys.exit(1)
        
    node_id = sys.argv[1]
    datanode = Datanode(node_id)
    
    # Start heartbeat thread
    hb_thread = threading.Thread(target=datanode.start_heartbeat)
    hb_thread.daemon = True  # Die when main thread dies
    hb_thread.start()

    # Start listener thread (this will block the main thread)
    datanode.start_listener()