# namenode/namenode_server.py

import socket
import threading
import json
import logging
import sys
import os
import time
import uuid
import math

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from config import NAMENODE_IP, NAMENODE_PORT, NAMENODE_HEARTBEAT_PORT, DATANODES, CHUNK_SIZE

# --- Setup Logging ---
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - [Namenode] - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("namenode/namenode.log"),
        logging.StreamHandler()
    ]
)

class Namenode:
    def __init__(self):
        self.metadata = {
            "files": {},  # Stores committed file metadata
            "pending_files": {} # Stores info during upload
        }
        self.datanode_status = {
            dn_id: {"status": "UNKNOWN", "last_seen": 0} 
            for dn_id in DATANODES
        }
        self.datanode_status = {dn_id: {"status": "UNKNOWN"} for dn_id in DATANODES}
        self.metadata_lock = threading.Lock()
        logging.info("Namenode initialized.")
        # TODO: Add a thread to periodically check for dead nodes        

    def start_server(self):
        """Starts the main TCP listener for client API requests."""
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind((NAMENODE_IP, NAMENODE_PORT))
        server_socket.listen(5)
        logging.info(f"Namenode listening on {NAMENODE_IP}:{NAMENODE_PORT}")

        while True:
            conn, addr = server_socket.accept()
            logging.debug(f"Accepted connection from {addr}")
            # Create a new thread to handle this client connection
            handler_thread = threading.Thread(
                target=self.handle_client_request, 
                args=(conn,)
            )
            handler_thread.start()
    
    def start_heartbeat_listener(self):
        """Starts a separate TCP listener for Datanode heartbeats."""
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind((NAMENODE_IP, NAMENODE_HEARTBEAT_PORT))
        server_socket.listen(5)
        logging.info(f"Namenode heartbeat listener running on {NAMENODE_IP}:{NAMENODE_HEARTBEAT_PORT}")

        while True:
            conn, addr = server_socket.accept()
            logging.debug(f"Accepted heartbeat connection from {addr}")
            # Heartbeats are small, we can handle them in the same thread
            # or a new one. A new one is safer.
            hb_thread = threading.Thread(
                target=self.handle_heartbeat, 
                args=(conn,)
            )
            hb_thread.start()
    
    def handle_heartbeat(self, conn):
        """Handles a single heartbeat message."""
        try:
            data = conn.recv(1024).decode('utf-8')
            if not data:
                return

            request = json.loads(data)
            
            if request['type'] == 'heartbeat':
                node_id = request['node_id']
                if node_id in self.datanode_status:
                    with self.metadata_lock:
                        self.datanode_status[node_id]['status'] = "ALIVE"
                        self.datanode_status[node_id]['last_seen'] = time.time()
                    logging.debug(f"Heartbeat received from {node_id}")
                else:
                    logging.warning(f"Heartbeat from unknown node: {node_id}")
            else:
                logging.warning(f"Received non-heartbeat on heartbeat port: {request.get('type')}")

        except Exception as e:
            logging.error(f"Error handling heartbeat: {e}")
        finally:
            conn.close()

    def handle_client_request(self, conn):
        """Handles a single request from the Client API."""
        try:
            # For simplicity, we assume a small header
            # A robust implementation would use a recv loop
            header_data = conn.recv(1024).decode('utf-8')
            if not header_data:
                logging.warning("Received empty request.")
                return

            request = json.loads(header_data)
            logging.info(f"Received request: {request['type']}")

            if request['type'] == 'upload_request':
                response = self.handle_upload_request(request)
                conn.sendall(json.dumps(response).encode('utf-8'))
            
            # TODO: Add handlers for 'upload_complete'
            # TODO: Add handlers for 'download_request'
            # TODO: Add handlers for 'get_metadata' (for dashboard)

            else:
                logging.error(f"Unknown request type: {request['type']}")
                # Send error response
                conn.sendall(json.dumps({
                    "status": "error", 
                    "message": "Unknown request type"
                }).encode('utf-8'))

        except json.JSONDecodeError:
            logging.error("Failed to decode JSON from client.")
        except Exception as e:
            logging.error(f"Error handling client request: {e}")
        finally:
            conn.close()
            logging.debug("Connection closed.")

    def handle_upload_request(self, request):
        """Generates a block plan for a file upload."""
        filename = request['filename']
        filesize = request['filesize']
        
        with self.metadata_lock:
            if filename in self.metadata["files"]:
                logging.warning(f"Upload request for existing file: {filename}")
                return {"status": "error", "message": "File already exists"}

            block_id = f"blk-{uuid.uuid4()}"
            num_chunks = math.ceil(filesize / CHUNK_SIZE)
            chunk_plan = []
            
            # TODO: This is a simplistic Round-Robin. 
            dn_ids = list(DATANODES.keys())
            for i in range(num_chunks):
                chunk_id = f"{block_id}_{i}"
                
                # Simple replication strategy (2 replicas)
                dn1 = dn_ids[i % len(dn_ids)]
                dn2 = dn_ids[(i + 1) % len(dn_ids)]
                
                chunk_plan.append({
                    "chunk_id": chunk_id,
                    "datanodes": [dn1, dn2]
                })

            # Store in pending files
            self.metadata["pending_files"][filename] = {
                "block_id": block_id,
                "chunks": chunk_plan
            }

            logging.info(f"Generated upload plan for {filename} with {num_chunks} chunks.")
            
            return {
                "type": "upload_plan",
                "block_id": block_id,
                "chunks": chunk_plan
            }

# --- Main Execution ---
if __name__ == "__main__":
    namenode = Namenode()
    
    # Thread to handle the incoming heartbeat messages
    heartbeat_listener_thread = threading.Thread(target=namenode.start_heartbeat_listener)
    heartbeat_listener_thread.daemon = True
    heartbeat_listener_thread.start()
    
    # We run the server in a separate thread so we can add more logic
    # (like the heartbeat listener) in the main thread or other threads.
    listener_thread = threading.Thread(target=namenode.start_server)
    listener_thread.start()
    
    # TODO: Add heartbeat listener thread start
    logging.info("Namenode startup complete.")