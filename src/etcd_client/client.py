from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional, Callable

import time
import grpc
from grpc import StatusCode, RpcError

from etcd.api.etcdserverpb import rpc_pb2, rpc_pb2_grpc


@dataclass
class EtcdConfig:
    endpoint: str  # e.g. "etcd-stest.net:443" or "etcd-server:2379"
    username: str  # etcd user
    password: str  # etcd password
    ca_cert_path: Optional[Path] = None  # for TLS; None = use system CAs
    insecure: bool = False  # True -> grpc.insecure_channel (no TLS)


class EtcdClient:
    """
    Small reusable etcd v3 client (gRPC-based) with:
      - TLS / non-TLS support
      - username/password auth (via Auth.Authenticate)
      - get / put / get_prefix helpers
      - a prefix watcher with self-healing on transient stream errors
    """

    def __init__(self, config: EtcdConfig, auth_timeout: float = 5.0):
        self._config = config
        self._auth_timeout = auth_timeout

        self._channel = self._create_channel()
        self._token = self._authenticate(timeout=self._auth_timeout)

        # Stubs reuse the same channel
        self._kv = rpc_pb2_grpc.KVStub(self._channel)
        self._watch = rpc_pb2_grpc.WatchStub(self._channel)

    # ---------- internal helpers ----------

    def _create_channel(self) -> grpc.Channel:
        if self._config.insecure:
            # Plaintext (for http://etcd-server:2379 style)
            return grpc.insecure_channel(self._config.endpoint)

        # TLS
        if self._config.ca_cert_path is not None:
            root_certs = self._config.ca_cert_path.read_bytes()
            creds = grpc.ssl_channel_credentials(root_certificates=root_certs)
        else:
            # System trust store
            creds = grpc.ssl_channel_credentials()

        return grpc.secure_channel(self._config.endpoint, creds)

    def _authenticate(self, timeout: float) -> str:
        auth_stub = rpc_pb2_grpc.AuthStub(self._channel)
        req = rpc_pb2.AuthenticateRequest(
            name=self._config.username,
            password=self._config.password,
        )
        resp = auth_stub.Authenticate(req, timeout=timeout)
        return resp.token

    def _metadata(self):
        return (("token", self._token),)

    def _call_unary_with_auth_retry(
        self,
        func: Callable[[tuple], object],
    ):
        try:
            return func(self._metadata())
        except RpcError as e:
            if e.code() in (StatusCode.UNAUTHENTICATED, StatusCode.PERMISSION_DENIED):
                # Refresh token and retry once
                self._token = self._authenticate(timeout=self._auth_timeout)
                return func(self._metadata())
            raise

    # ---------- public KV API ----------

    def put(self, key: str, value: str, timeout: float = 5.0) -> rpc_pb2.PutResponse:
        req = rpc_pb2.PutRequest(
            key=key.encode("utf-8"),
            value=value.encode("utf-8"),
        )

        def do_call(md):
            return self._kv.Put(req, timeout=timeout, metadata=md)

        return self._call_unary_with_auth_retry(do_call)

    def get(self, key: str, timeout: float = 5.0) -> Optional[str]:
        req = rpc_pb2.RangeRequest(
            key=key.encode("utf-8"),
            limit=1,
        )

        def do_call(md):
            return self._kv.Range(req, timeout=timeout, metadata=md)

        resp: rpc_pb2.RangeResponse = self._call_unary_with_auth_retry(do_call)
        if not resp.kvs:
            return None
        return resp.kvs[0].value.decode("utf-8")

    def get_prefix(
        self,
        prefix: str,
        timeout: float = 5.0,
    ) -> rpc_pb2.RangeResponse:
        key = prefix.encode("utf-8")
        range_end = _prefix_range_end(key)

        req = rpc_pb2.RangeRequest(
            key=key,
            range_end=range_end,
        )

        def do_call(md):
            return self._kv.Range(req, timeout=timeout, metadata=md)

        return self._call_unary_with_auth_retry(do_call)

    # ---------- watch API (resilient) ----------

    def watch_prefix(
        self,
        prefix: str,
        start_revision: int = 0,
        backoff_seconds: float = 5.0,
    ) -> Iterator[rpc_pb2.Event]:
        key = prefix.encode("utf-8")
        range_end = _prefix_range_end(key)

        last_revision = start_revision or 0

        while True:
            # For each loop create a new watch starting from last_revision+1
            effective_start = last_revision + 1 if last_revision > 0 else 0

            create_req = rpc_pb2.WatchCreateRequest(
                key=key,
                range_end=range_end,
                start_revision=effective_start,
            )

            def req_iter():
                # First request: create the watch
                yield rpc_pb2.WatchRequest(create_request=create_req)
                # No further requests; server will stream responses

            try:
                responses = self._watch.Watch(req_iter(), metadata=self._metadata())

                # Iterate until the server closes the stream or an error occurs
                for resp in responses:
                    for ev in resp.events:
                        kv = ev.kv
                        if (
                            hasattr(kv, "mod_revision")
                            and kv.mod_revision > last_revision
                        ):
                            last_revision = kv.mod_revision
                        yield ev

                # If exit the for-loop without exception, the stream ended cleanly.
                # Treat it as transient (e.g., idle timeout): wait, then reopen.
                time.sleep(backoff_seconds)
                continue

            except RpcError as e:
                code = e.code()

                if code in (StatusCode.UNAUTHENTICATED, StatusCode.PERMISSION_DENIED):
                    try:
                        self._token = self._authenticate(timeout=self._auth_timeout)
                    except Exception:
                        raise

                    # After re-auth, backoff and reopen watch from last_revision+1
                    time.sleep(backoff_seconds)
                    continue

                # Transient stream errors – backoff and reopen
                if code in (
                    StatusCode.INTERNAL,
                    StatusCode.UNAVAILABLE,
                    StatusCode.CANCELLED,
                    StatusCode.UNKNOWN,
                ):
                    time.sleep(backoff_seconds)
                    continue

                # Non-transient/fatal: let caller handle it
                raise

            except Exception:
                # Unknown error caller can still stop by breaking iteration.
                time.sleep(backoff_seconds)
                continue

    # ---------- lifecycle ----------

    def close(self) -> None:
        self._channel.close()

    def __enter__(self) -> "EtcdClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def _prefix_range_end(prefix: bytes) -> bytes:
    if not prefix:
        # empty prefix -> watch whole keyspace
        return b"\0"
    ba = bytearray(prefix)
    ba[-1] = (ba[-1] + 1) % 256
    return bytes(ba)
