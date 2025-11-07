# config.py

import os

CHUNK_SIZE = 2 * 1024 * 1024  # 2MB

# Node addresses
NAMENODE_IP = "127.0.0.1"
NAMENODE_PORT = 10000
NAMENODE_HEARTBEAT_PORT = 10009

# Datanode configuration
DATANODES = {
    "datanode_0": {
        "ip": "127.0.0.1",
        "port": 10001,
        # Use os.path.join for cross-platform compatibility
        "storage_path": os.path.join("datanode", "storage_dn_01")
    },
    "datanode_1": {
        "ip": "127.0.0.1",
        "port": 10002,
        "storage_path": os.path.join("datanode", "storage_dn_02")
    }
}

CLIENT_API_IP = "127.0.0.1"
CLIENT_API_PORT = 5000

HEARTBEAT_INTERVAL = 5  # seconds