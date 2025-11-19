import asyncio
from pathlib import Path

from etcd_client.async_client import EtcdAsyncClient, EtcdConfig


async def main():
    config = EtcdConfig(
        endpoint="etcd-stest.net:443",
        username="***",
        password="***",
        ca_cert_path=Path(r"C:\app\core\cag-S-CADDC-01-CA.cer"),
        insecure=False,
    )

    async with EtcdAsyncClient(config) as client:
        # quick put/get sanity check
        # await client.put("/demo/key", "hello-from-async")
        # value = await client.get("/demo/key")
        # print("Got value:", value)

        print("Watching /dev/APPS/ControlUnit/ prefix (Ctrl+C to stop):")
        async for ev in client.watch_prefix("/dev/APPS/ControlUnit/"):
            kv = ev.kv
            print(
                "EVENT:",
                ev.type,
                kv.key.decode("utf-8"),
                kv.value.decode("utf-8"),
            )


if __name__ == "__main__":
    asyncio.run(main())
