# bully.py
import os
import socket
import threading
import time

ID = int(os.getenv("ID", "0"))    # node id from environment
N = 5                              # total nodes
PORT = 6000

higher = list(range(ID + 1, N))
lower = list(range(0, ID))
leader = None
leader_lock = threading.Lock()
running = True

def log(*args):
    print(f"[Node {ID}] ", *args, flush=True)

def send_message(target_id, msg, timeout=1):
    host = f"node{target_id}"
    try:
        with socket.create_connection((host, PORT), timeout=timeout) as s:
            s.sendall(msg.encode())
            # try to read reply (non-blocking)
            s.settimeout(timeout)
            try:
                reply = s.recv(1024).decode()
                return reply
            except socket.timeout:
                return None
    except Exception as e:
        return None

def broadcast_coordinator(leader_id):
    msg = f"COORDINATOR:{leader_id}"
    for p in range(N):
        if p == ID: 
            continue
        try:
            send_message(p, msg)
        except:
            pass
    with leader_lock:
        global leader
        leader = leader_id
    log("Declared self leader ->", leader_id)

def declare_leader(myid):
    # broadcast coordinator message and set leader
    broadcast_coordinator(myid)

def start_election():
    """
    Bully algorithm:
      - send ELECTION to all higher nodes
      - if any OK replies, wait for coordinator announcement
      - if no OK replies, declare self coordinator
    """
    log("Starting election")
    got_ok = False

    # send ELECTION to all higher nodes
    for p in higher:
        reply = send_message(p, "ELECTION")
        if reply == "OK":
            got_ok = True
            log("Received OK from", p)

    if not higher:
        # no higher nodes -> I'm the highest, become leader
        declare_leader(ID)
        return

    if not got_ok:
        # nobody responded -> become leader
        declare_leader(ID)
        return

    # otherwise, someone higher is alive and will take over.
    # wait for COORDINATOR message for a while
    wait_time = 5
    start = time.time()
    while time.time() - start < wait_time:
        with leader_lock:
            if leader is not None:
                log("Leader already set to", leader)
                return
        time.sleep(0.5)

    # if after waiting no coordinator -> re-run election
    log("No coordinator arrived, re-running election")
    start_election()

def handle_conn(conn, addr):
    global leader
    try:
        msg = conn.recv(1024).decode()
        if not msg:
            return
        if msg == "ELECTION":
            # someone lower or equal is asking -> respond OK if I have higher nodes (or always respond OK)
            # In bully algorithm, receiver sends OK to caller and starts its own election if it has higher nodes.
            try:
                conn.sendall(b"OK")
            except:
                pass
            # start own election in background (if there are higher nodes)
            if higher:
                # start election in a thread so reply is immediate
                threading.Thread(target=start_election, daemon=True).start()
        elif msg.startswith("COORDINATOR:"):
            try:
                leader_id = int(msg.split(":", 1)[1])
            except:
                return
            with leader_lock:
                leader = leader_id
            log("Received COORDINATOR -> leader is", leader)
        else:
            # ignore unknown messages
            pass
    finally:
        try:
            conn.close()
        except:
            pass

def server_loop():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("0.0.0.0", PORT))
    s.listen()
    log("Listening on port", PORT)
    while running:
        try:
            conn, addr = s.accept()
            threading.Thread(target=handle_conn, args=(conn, addr), daemon=True).start()
        except Exception as e:
            time.sleep(0.1)
    s.close()

def periodic_check():
    """ Periodically verify leader; if no leader, trigger election """
    global leader
    while running:
        time.sleep(3)
        with leader_lock:
            current = leader
        if current is None:
            # no leader known -> start an election
            # stagger start so all nodes don't start simultaneously
            time.sleep(ID * 0.2)
            start_election()
        else:
            # check if the leader is reachable; if not, clear and trigger election
            if current != ID:
                reply = send_message(current, "PING", timeout=0.8)
                if reply is None:
                    log("Leader", current, "not reachable -> clearing leader and starting election")
                    with leader_lock:
                        leader = None
        # continue loop

if __name__ == "__main__":
    # small startup delay so containers come up roughly together
    time.sleep(1 + ID * 0.2)

    # start server thread
    threading.Thread(target=server_loop, daemon=True).start()

    # initial election attempt after startup
    time.sleep(0.5 + ID * 0.2)
    start_election()

    # start periodic monitor
    threading.Thread(target=periodic_check, daemon=True).start()

    # keep main thread alive, print status
    try:
        while True:
            with leader_lock:
                current = leader
            log("Current leader:", current)
            time.sleep(5)
    except KeyboardInterrupt:
        running = False
        log("Shutting down")
