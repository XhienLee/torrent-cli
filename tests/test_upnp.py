import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from btc import upnp

DESCRIPTION = """<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0"><device><deviceList><device><deviceList><device><serviceList>
<service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
<controlURL>{control}</controlURL></service>
</serviceList></device></deviceList></device></deviceList></device></root>"""

EXTERNAL_IP = """<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>
<u:GetExternalIPAddressResponse xmlns:u="urn:schemas-upnp-org:service:WANIPConnection:1">
<NewExternalIPAddress>203.0.113.9</NewExternalIPAddress></u:GetExternalIPAddressResponse></s:Body></s:Envelope>"""


class FakeRouter:
    """Answers SSDP searches on a localhost UDP port and serves a router description and SOAP control URL."""

    def __init__(self, control="/ctl", only_permanent=False):
        self.calls: list[tuple[str, str]] = []  # (action, body)
        router = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self._reply(200, DESCRIPTION.format(control=control))

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"])).decode()
                action = self.headers["SOAPAction"].strip('"').split("#")[1]
                router.calls.append((action, body))
                if action == "AddPortMapping" and only_permanent and "<NewLeaseDuration>0<" not in body:
                    return self._reply(500, "<error>725 OnlyPermanentLeasesSupported</error>")
                self._reply(200, EXTERNAL_IP if action == "GetExternalIPAddress" else "<ok/>")

            def _reply(self, code, text):
                data = text.encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("127.0.0.1", 0))
        self.addr = self.udp.getsockname()
        self.searches = []
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        threading.Thread(target=self._ssdp, daemon=True).start()

    def _ssdp(self):
        while True:
            try:
                data, addr = self.udp.recvfrom(4096)
            except OSError:
                return
            self.searches.append(data)
            location = f"http://127.0.0.1:{self.http.server_address[1]}/desc.xml"
            self.udp.sendto(f"HTTP/1.1 200 OK\r\nST: {upnp.SEARCH_TARGET}\r\nLOCATION: {location}\r\n\r\n".encode(),
                            addr)

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.udp.close()


def test_maps_tcp_and_udp_and_removes_them(monkeypatch):
    router = FakeRouter()
    monkeypatch.setattr(upnp, "SSDP_ADDR", router.addr)
    try:
        m = upnp.Mapping(51413)
        assert m.open()
        assert m.mapped == ["TCP", "UDP"] and m.external_ip == "203.0.113.9"
        assert m.open() and m.mapped == ["TCP", "UDP"]  # renewing doesn't double up
        m.close()
    finally:
        router.close()
    assert b"M-SEARCH" in router.searches[0] and upnp.SEARCH_TARGET.encode() in router.searches[0]
    adds = [body for action, body in router.calls if action == "AddPortMapping"]
    assert len(adds) == 4 and "<NewExternalPort>51413<" in adds[0] and "<NewInternalClient>127.0.0.1<" in adds[0]
    assert "<NewProtocol>UDP<" in adds[1] and f"<NewLeaseDuration>{upnp.LEASE}<" in adds[1]
    deletes = [body for action, body in router.calls if action == "DeletePortMapping"]
    assert len(deletes) == 2 and "<NewProtocol>TCP<" in deletes[0]


def test_falls_back_to_a_permanent_mapping(monkeypatch):
    router = FakeRouter(only_permanent=True)
    monkeypatch.setattr(upnp, "SSDP_ADDR", router.addr)
    try:
        m = upnp.Mapping(6881)
        assert m.open() and m.mapped == ["TCP", "UDP"]
    finally:
        router.close()


def test_ignores_a_router_that_points_somewhere_else(monkeypatch):
    router = FakeRouter(control="http://192.0.2.1/ctl")
    monkeypatch.setattr(upnp, "SSDP_ADDR", router.addr)
    monkeypatch.setattr(upnp, "TIMEOUT", 0.5)
    try:
        assert not upnp.Mapping(6881).open()
    finally:
        router.close()
    assert router.calls == []


def test_no_router_means_no_mapping(monkeypatch):
    quiet = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    quiet.bind(("127.0.0.1", 0))
    monkeypatch.setattr(upnp, "SSDP_ADDR", quiet.getsockname())
    monkeypatch.setattr(upnp, "TIMEOUT", 0.3)
    try:
        m = upnp.Mapping(6881)
        assert not m.open() and m.mapped == []
        m.close()  # nothing to undo
    finally:
        quiet.close()
