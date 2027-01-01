"""
Synchronous TupleSpace client with blocking I/O.
"""

import json
import socket
import struct
from typing import List, Optional, Union

from .core import Template, encode_template, result_to_tuple


class TupleSpaceClient:
    """Synchronous TupleSpace client.

    Uses blocking sockets for simplicity. Each operation is a request-response
    over TCP with JSON serialization.

    A finite wait raises ``TimeoutError`` if the server doesn't answer within
    a few seconds of ``sec``: it, or this process, was stalled. The client can
    still be used afterwards. The request may or may not have taken effect.

    Use one client per thread; only ``hang_up`` may be called from another.

    Usage:
        with TupleSpaceClient('localhost', 9999) as ts:
            ts.write(("hello", "world"))
            result = ts.read(("hello", WILDCARD))
    """

    def __init__(self, host: str = "localhost", port: int = 9999, auth_token: Optional[str] = None):
        self.host = host
        self.port = port
        self.auth_token = auth_token
        self._socket: Optional[socket.socket] = None
        self._timed_out = False  # dropped its connection; the next request reconnects
        self._hung_up = False

    def connect(self) -> None:
        """Connect to the TupleSpace server."""
        self._hung_up = False
        self._open(None)

    def _open(self, timeout: Optional[float]) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.settimeout(timeout)
            sock.connect((self.host, self.port))
            if self.auth_token is not None:
                self._exchange(sock, {"op": "auth", "token": self.auth_token})
        except BaseException:
            sock.close()
            raise
        self._socket = sock
        self._timed_out = False

    def disconnect(self) -> None:
        """Disconnect from the TupleSpace server."""
        self._timed_out = False
        if self._socket:
            self._socket.close()
            self._socket = None

    def hang_up(self) -> None:
        """End a request that another thread is blocked in, and refuse new ones.

        The one method that is safe to call from another thread. It is how to
        stop a worker parked in ``take`` with no timeout: the blocked call
        raises ``ConnectionError``, and so does every later request until
        ``connect()``. Call ``disconnect()`` (or leave the ``with`` block) from
        the worker's own thread as usual.

        Only the sending side is closed, so a tuple already on its way is still
        returned. The server puts back one it had claimed but not sent.
        """
        self._hung_up = True
        sock = self._socket
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass  # already closed by either side

    def __enter__(self) -> "TupleSpaceClient":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.disconnect()

    def _send_request(self, request: dict, timeout: Optional[float] = None) -> dict:
        """Send a request and receive its response.

        A request that times out drops the connection. Its response may still
        arrive, and would be read as the answer to the next request. The next
        request opens a new connection, rather than this one, so that a stalled
        server cannot hold the caller past its timeout.
        """
        try:
            if self._socket is None and self._timed_out and not self._hung_up:
                self._open(timeout)
            # Checked after opening, so a hang_up() during it is not missed.
            if self._hung_up:
                raise ConnectionError("Connection hung up")
            if self._socket is None:
                raise RuntimeError("Not connected to server")
            self._socket.settimeout(timeout)
            return self._exchange(self._socket, request)
        except TimeoutError:
            self.disconnect()
            self._timed_out = True
            raise

    def _exchange(self, sock: socket.socket, request: dict) -> dict:
        data = json.dumps(request).encode("utf-8")
        sock.sendall(struct.pack(">I", len(data)))
        sock.sendall(data)

        length = struct.unpack(">I", self._recv_exact(sock, 4))[0]
        response = json.loads(self._recv_exact(sock, length))

        if response.get("status") == "error":
            raise RuntimeError(response.get("error", "Unknown error"))

        return response

    @staticmethod
    def _recv_exact(sock: socket.socket, n: int) -> bytes:
        """Receive exactly n bytes."""
        data = b""
        while len(data) < n:
            chunk = sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError("Connection closed by server")
            data += chunk
        return data

    @staticmethod
    def _timeout_for(sec: Optional[float]) -> Optional[float]:
        """The socket timeout for a wait of ``sec``, so that a stalled
        connection doesn't outlive the caller's intent."""
        if sec is None:
            return None  # Block forever
        if sec > 0:
            return sec + 5  # Extra buffer for network
        return 30  # sec=0: response is immediate

    def write(self, tuple_data: tuple, sec: Optional[float] = None) -> None:
        """Write a tuple to the tuplespace.

        Args:
            tuple_data: The tuple to write
            sec: Optional expiration time in seconds
        """
        self._send_request({"op": "write", "tuple": list(tuple_data), "sec": sec})

    def read(
        self, template: Union[tuple, Template], sec: Optional[float] = None
    ) -> Optional[tuple]:
        """Read a matching tuple without removing it.

        A returned tuple is a snapshot, not a reservation: another client may
        take it before this call even returns. Do not use ``read`` to test
        whether something is still available -- use ``take``, which is the
        only operation that claims a tuple exclusively.

        In particular, a blocked ``read`` woken by a new write may receive a
        tuple that a ``take`` claimed at the same instant. That tuple is never
        added to the space, so ``size()`` never counts it, ``read_all`` never
        returns it, and a later ``read`` will not find it. This is deliberate:
        the alternative is leaving a reader blocked even though a matching
        tuple was written, which would hide the write entirely from anyone
        observing the space.

        Args:
            template: Template to match against (use WILDCARD for any value)
            sec: Timeout in seconds. None (default) blocks forever until a match,
                 0 returns immediately, >0 blocks up to sec seconds.

        Returns:
            Matching tuple, or None if sec was finite and timed out
        """
        if isinstance(template, Template):
            template = template.pattern

        response = self._send_request({
            "op": "read",
            "template": encode_template(template),
            "sec": sec,
        }, timeout=self._timeout_for(sec))
        return result_to_tuple(response.get("result"))

    def take(
        self, template: Union[tuple, Template], sec: Optional[float] = None
    ) -> Optional[tuple]:
        """Take (remove and return) a matching tuple.

        Args:
            template: Template to match against (use WILDCARD for any value)
            sec: Timeout in seconds. None (default) blocks forever until a match,
                 0 returns immediately, >0 blocks up to sec seconds.

        Returns:
            Matching tuple, or None if sec was finite and timed out
        """
        if isinstance(template, Template):
            template = template.pattern

        response = self._send_request({
            "op": "take",
            "template": encode_template(template),
            "sec": sec,
        }, timeout=self._timeout_for(sec))
        return result_to_tuple(response.get("result"))

    def update(
        self,
        template: Union[tuple, Template],
        tuple_data: tuple,
        sec: Optional[float] = None,
        expire: Optional[float] = None,
    ) -> Optional[tuple]:
        """Replace the first matching tuple with ``tuple_data``.

        Same match as ``take``: the earliest inserted match, not every match.
        This is the claim — do not ``read`` then ``update``. ``sec`` waits for
        a match (None forever, 0 immediate, >0 up to that many seconds).
        ``expire`` is the replacement's TTL, like ``write(..., sec=)``.

        Returns the old tuple, or None if ``sec`` was finite and nothing
        matched. A parked ``take`` on the new shape may consume the
        replacement in the same admit, so it may never sit in the space.
        """
        if isinstance(template, Template):
            template = template.pattern

        response = self._send_request({
            "op": "update",
            "template": encode_template(template),
            "tuple": list(tuple_data),
            "sec": sec,
            "expire": expire,
        }, timeout=self._timeout_for(sec))
        return result_to_tuple(response.get("result"))

    def read_all(self, template: Union[tuple, Template]) -> List[tuple]:
        """Read all tuples matching the template.

        Args:
            template: Template to match against

        Returns:
            List of matching tuples
        """
        if isinstance(template, Template):
            template = template.pattern

        response = self._send_request({
            "op": "read_all",
            "template": encode_template(template),
        })
        return [tuple(r) for r in response.get("result", [])]

    def size(self) -> int:
        """Return the number of tuples in the space."""
        response = self._send_request({"op": "size"})
        return response.get("result", 0)

    def ping(self) -> bool:
        """Check if the server is responsive."""
        try:
            response = self._send_request({"op": "ping"})
            return response.get("result") == "pong"
        except Exception:
            return False
