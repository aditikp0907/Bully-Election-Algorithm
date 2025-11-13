# 🖥️ Bully Election Algorithm — Distributed Leader Election (Practical 4)

This project implements the **Bully Election Algorithm** in a distributed environment using **Python sockets** and **Docker**.
A 5-node cluster is created, and each node participates in leader election.
The highest-ID node becomes the leader. If the leader fails, the next highest node takes over.

---

## 🚀 Features

* 5-node distributed ring implemented using Docker
* Automatic leader election
* Failure detection
* Re-election when leader fails
* Coordinator broadcast & OK responses
* Realistic behavior of Bully Algorithm

---

## 📂 Project Structure

```
bully_demo/
│-- bully.py
│-- Dockerfile
│-- docker-compose.yml
│-- README.md
```

---

## 🧠 How the Bully Algorithm Works

1. Each node has a unique ID (0 to 4)
2. Highest ID = highest priority
3. When a node starts:

   * It sends **ELECTION** messages to all higher nodes
4. Higher nodes reply with **OK** and start their own election
5. If no higher node responds, this node becomes **LEADER**
6. Leader sends **COORDINATOR:<id>** to all nodes
7. If a leader fails, next highest node detects failure and starts election

---

## 🔧 Running the Cluster

Start the cluster:

```
docker compose up --build
```

Expected output:

```
[Node 4] Declared self leader -> 4
[Node 3] Received COORDINATOR -> leader is 4
[Node 2] Received COORDINATOR -> leader is 4
[Node 1] Received COORDINATOR -> leader is 4
[Node 0] Received COORDINATOR -> leader is 4

Current leader: 4
```

---

## 💥 Testing Leader Failure

Kill node 4:

```
docker kill node4
```

Expected output:

```
Leader 4 not reachable -> starting election
[Node 3] Declared self leader -> 3
[Node X] Received COORDINATOR -> leader is 3
```

---

## ✔ Final State

All nodes converge to:

```
Current leader: 3
```

---

## 👩‍💻 Author

**Aditi (aditikp0907)**
GitHub: [https://github.com/aditikp0907](https://github.com/aditikp0907)

-