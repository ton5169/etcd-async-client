from pathlib import Path

from etcd_client.client import EtcdClient, EtcdConfig


def main():
    config = EtcdConfig(
        endpoint="etcd-stest.net:443",
        username="***",
        password="***",
        ca_cert_path=Path(r"C:\app\core\cag-S-CADDC-01-CA.cer"),
        insecure=False,  # because we're using TLS on :443
    )

    with EtcdClient(config) as client:
        # Simple put/get
        client.put("/demo/key", "hello-from-secure-etcd")
        value = client.get("/demo/key")
        print("Got value:", value)

        # Watch all keys under /demo/
        print("Watching prefix /demo/ (Ctrl+C to stop)")
        try:
            for event in client.watch_prefix("/demo/"):
                kv = event.kv
                print(
                    "event:",
                    event.type,
                    kv.key.decode("utf-8"),
                    kv.value.decode("utf-8"),
                )
        except KeyboardInterrupt:
            print("Stopped watching.")


if __name__ == "__main__":
    main()
