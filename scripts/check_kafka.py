#!/usr/bin/env python
"""
Quick Kafka connectivity check. Run before replay/flink.
"""
import socket
import sys

def check(host="127.0.0.1", port=9092):
    print(f"Checking {host}:{port}...")
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        result = sock.connect_ex((host, port))
        sock.close()
        if result == 0:
            print("  OK - Port is open")
            return True
        else:
            print("  FAIL - Port is closed or unreachable")
            return False
    except Exception as e:
        print(f"  FAIL - {e}")
        return False

if __name__ == "__main__":
    ok = check()
    if not ok:
        print("\nTroubleshooting:")
        print("  1. docker-compose up -d")
        print("  2. Wait 30-60 seconds for Kafka to become healthy")
        print("  3. docker ps  (fraud-kafka should show 'healthy')")
        print("  4. On Windows: Check Docker Desktop is running, try restarting it")
        sys.exit(1)
