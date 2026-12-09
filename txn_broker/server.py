"""Threaded loopback TCP server for the transaction marker broker."""

import errno
import logging
import socket
import socketserver
import threading
import uuid
from typing import Optional

from .engine import BrokerConfig, TransactionEngine
from .errors import BrokerError
from .protocol import ProtocolError, read_message, send_message
from .storage import BrokerStorage

LOGGER = logging.getLogger("txn_broker.server")


class BrokerRequestHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        engine: TransactionEngine = self.server.engine  # type: ignore[attr-defined]
        client_id = uuid.uuid4().hex
        peer = "%s:%s" % self.client_address
        reset_seen = False
        engine.record_connection_opened(client_id, peer)
        try:
            self.request.settimeout(None)
            while True:
                try:
                    message = read_message(self.request)
                except ConnectionResetError:
                    reset_seen = True
                    break
                except ConnectionError:
                    break
                except ProtocolError:
                    break
                request_id = str(message.get("request_id") or uuid.uuid4().hex)
                operation = str(message.get("op") or "")
                params = message.get("params") or {}
                try:
                    result = engine.dispatch(
                        operation,
                        params if isinstance(params, dict) else {},
                        {"connection_id": client_id, "peer": peer},
                    )
                    response = {"request_id": request_id, "ok": True, "result": result}
                except BrokerError as exc:
                    response = {
                        "request_id": request_id,
                        "ok": False,
                        "error": exc.to_dict(),
                    }
                except Exception as exc:  # noqa: BLE001 - keep connection alive
                    LOGGER.exception("request %s failed", operation)
                    response = {
                        "request_id": request_id,
                        "ok": False,
                        "error": {
                            "code": "internal_error",
                            "message": str(exc),
                            "details": {},
                        },
                    }
                try:
                    send_message(self.request, response)
                except OSError:
                    break
        except ConnectionResetError:
            reset_seen = True
        except OSError as exc:
            if exc.errno in (errno.ECONNRESET, errno.EPIPE, errno.ESHUTDOWN):
                reset_seen = True
            else:
                LOGGER.debug("connection %s ended: %r", client_id, exc)
        finally:
            engine.record_connection_closed(
                client_id,
                reset=reset_seen,
                detail="connection reset by peer" if reset_seen else "connection closed",
            )


class BrokerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, config: BrokerConfig):
        self.config = config
        self.storage = BrokerStorage(config.data_dir)
        self.engine = TransactionEngine(self.storage, config)
        self._serve_thread: Optional[threading.Thread] = None
        super().__init__((config.host, int(config.port)), BrokerRequestHandler)

    def start(self) -> "BrokerServer":
        self.engine.start_reaper()
        self._serve_thread = threading.Thread(
            target=self.serve_forever,
            name="txn-broker-tcp",
            daemon=True,
        )
        self._serve_thread.start()
        return self

    def stop(self) -> None:
        try:
            self.shutdown()
        except Exception:  # noqa: BLE001 - shutdown is best effort
            LOGGER.exception("broker shutdown failed")
        self.server_close()
        self.engine.close()
        if self._serve_thread is not None:
            self._serve_thread.join(timeout=2.0)

    @property
    def host(self) -> str:
        return self.server_address[0]

    @property
    def port(self) -> int:
        return int(self.server_address[1])

    @property
    def address(self):
        return (self.host, self.port)
