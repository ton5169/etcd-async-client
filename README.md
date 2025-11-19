# etcd3-async-client

A lightweight gRPC-based **etcd v3 Python client** supporting both **async** and **sync** usage.

Built directly from official `.proto` files—no external wrapper libraries—supports TLS, username/password auth, and prefix watching with auto-reconnect. Designed for Kubernetes workloads.

---

## 🚀 Features

- Async + Sync clients
- Username/password auth via `Auth.Authenticate`
- Works with TLS **or** plain `http://` (`insecure=True`)
- Prefix watcher with auto-reconnect & re-auth

---

## 📦 Installation

From PyPI:

```bash
pip install etcd3-async-client
```

## From local build:

uv build
uv pip install dist/\*.whl

## 🔧 Async Example

```
import asyncio
from etcd_client.async_client import EtcdAsyncClient, EtcdConfig

async def main():
    cfg = EtcdConfig(
        endpoint="etcd-server:2379",
        username="root",
        password="secret",
        insecure=True,
    )

    async with EtcdAsyncClient(cfg) as client:
        await client.put("/demo/key", "hello")
        print(await client.get("/demo/key"))

asyncio.run(main())
```

## 🔍 Watching Prefixes

```
async for ev in client.watch_prefix("/demo/"):
    print(ev.kv.key.decode(), ev.kv.value.decode())

```

## 🧵 Sync Example

```
from etcd_client.sync_client import EtcdClient, EtcdConfig

cfg = EtcdConfig(
    endpoint="etcd-client:2379",
    username="root",
    password="secret",
    insecure=True,
)

client = EtcdClient(cfg)
client.put("/demo/key", "hello")
print(client.get("/demo/key"))

```
