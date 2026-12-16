"""SOCKS5 proxy (RFC 1928, RFC 1929 for user/password) for TCP: peer connections and HTTP trackers.

UDP trackers and the DHT can't go through it, so proxy mode turns them off rather than leak your IP.
"""
import http.client
import socket
import ssl
import struct
import urllib.parse


def check(proxy: str) -> urllib.parse.SplitResult:
    p = urllib.parse.urlsplit(proxy)
    if p.scheme not in ("socks5", "socks5h") or not p.hostname or not p.port:
        raise ValueError(f"proxy must look like socks5://host:port, got {proxy}")
    return p


def connect(proxy: str, host: str, port: int, timeout: float = 15) -> socket.socket:
    """Open a TCP connection to host:port through the proxy. The proxy resolves host names too."""
    p = check(proxy)
    sock = socket.create_connection((p.hostname, p.port), timeout)
    try:
        methods = b"\x00\x02" if p.username else b"\x00"  # no auth, or user/password
        sock.sendall(bytes([5, len(methods)]) + methods)
        _, method = _recv(sock, 2)
        if method == 2:
            user = urllib.parse.unquote(p.username).encode()
            password = urllib.parse.unquote(p.password or "").encode()
            sock.sendall(bytes([1, len(user)]) + user + bytes([len(password)]) + password)
            if _recv(sock, 2)[1] != 0:
                raise OSError("proxy rejected the user name or password")
        elif method != 0:
            raise OSError("proxy wants a login method btc doesn't support")
        if ":" in host:  # an IPv6 address goes as one; names and IPv4 addresses go as names
            target = b"\x04" + socket.inet_pton(socket.AF_INET6, host)
        else:
            target = b"\x03" + bytes([len(host.encode())]) + host.encode()
        sock.sendall(b"\x05\x01\x00" + target + struct.pack(">H", port))
        reply = _recv(sock, 4)
        if reply[1] != 0:
            raise OSError(f"proxy could not reach {host}:{port} (SOCKS error {reply[1]})")
        address_length = {1: 4, 4: 16}.get(reply[3]) or _recv(sock, 1)[0]  # IPv4, IPv6 or a name
        _recv(sock, address_length + 2)
        return sock
    except BaseException:
        sock.close()
        raise


def http_get(proxy: str, url: str, timeout: float = 15) -> bytes:
    u = urllib.parse.urlsplit(url)
    port = u.port or (443 if u.scheme == "https" else 80)
    sock = connect(proxy, u.hostname, port, timeout)
    if u.scheme == "https":
        sock = ssl.create_default_context().wrap_socket(sock, server_hostname=u.hostname)
    conn = http.client.HTTPConnection(u.hostname, port, timeout=timeout)
    conn.sock = sock  # already connected through the proxy
    try:
        conn.request("GET", (u.path or "/") + ("?" + u.query if u.query else ""))
        return conn.getresponse().read(1 << 20)
    finally:
        conn.close()


def _recv(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise OSError("proxy closed the connection")
        data += chunk
    return data
