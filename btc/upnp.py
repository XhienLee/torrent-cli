"""UPnP port forwarding: ask the home router to send our port to this computer, so peers can connect to us.

Finds the router with SSDP, reads its description, and calls AddPortMapping on its WANIPConnection (or
WANPPPConnection) service over SOAP. Only the router that answered the search is trusted to describe itself.
"""
import socket
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

SSDP_ADDR = ("239.255.255.250", 1900)
SEARCH_TARGET = "urn:schemas-upnp-org:device:InternetGatewayDevice:1"
SERVICES = ("WANIPConnection:2", "WANIPConnection:1", "WANPPPConnection:1")
LEASE = 3600  # seconds; renewed while btc runs, so a crash doesn't leave the port open forever
TIMEOUT = 3
MAX_XML = 1 << 16


def _http(url: str, data: bytes | None = None, headers: dict | None = None) -> bytes:
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
        return resp.read(MAX_XML)


def discover(timeout: float | None = None) -> tuple[str, str, str] | None:
    """Return (control URL, service type, router IP) of the first router that answers, or None."""
    timeout = timeout or TIMEOUT
    search = (f"M-SEARCH * HTTP/1.1\r\nHOST: {SSDP_ADDR[0]}:{SSDP_ADDR[1]}\r\nMAN: \"ssdp:discover\"\r\n"
              f"MX: 2\r\nST: {SEARCH_TARGET}\r\n\r\n").encode()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        sock.sendto(search, SSDP_ADDR)
        try:
            while True:
                reply, (ip, _) = sock.recvfrom(4096)
                location = next((line.split(":", 1)[1].strip() for line in reply.decode(errors="replace").splitlines()
                                 if line.lower().startswith("location:")), None)
                if location and urllib.parse.urlsplit(location).hostname == ip:  # a router describes only itself
                    try:
                        return (*_find_service(location), ip)
                    except (OSError, ValueError, ET.ParseError):
                        continue
        except TimeoutError:
            return None


def _find_service(location: str) -> tuple[str, str]:
    root = ET.fromstring(_http(location))
    ns = {"d": "urn:schemas-upnp-org:device-1-0"}
    base = root.findtext("d:URLBase", default=location, namespaces=ns) or location
    for kind in SERVICES:
        for service in root.iter("{urn:schemas-upnp-org:device-1-0}service"):
            stype = service.findtext("d:serviceType", default="", namespaces=ns)
            if stype.endswith(kind):
                control = urllib.parse.urljoin(base, service.findtext("d:controlURL", default="", namespaces=ns))
                if urllib.parse.urlsplit(control).hostname != urllib.parse.urlsplit(location).hostname:
                    raise ValueError("router's control URL points somewhere else")
                return control, stype
    raise ValueError("router has no WAN connection service")


def soap(control: str, service: str, action: str, args: dict) -> bytes:
    body = "".join(f"<{k}>{v}</{k}>" for k, v in args.items())
    envelope = ('<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" '
                's:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body>'
                f'<u:{action} xmlns:u="{service}">{body}</u:{action}></s:Body></s:Envelope>')
    headers = {"Content-Type": 'text/xml; charset="utf-8"', "SOAPAction": f'"{service}#{action}"'}
    return _http(control, envelope.encode(), headers)


def local_ip(router_ip: str) -> str:
    """The address of this computer on the router's network."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((router_ip, 1900))  # UDP connect sends nothing; it only picks a route
        return sock.getsockname()[0]


class Mapping:
    """Forwards one port (TCP and UDP) for as long as btc runs."""

    def __init__(self, port: int):
        self.port = port
        self.router = None
        self.external_ip = ""
        self.mapped: list[str] = []

    def open(self) -> bool:
        """Map the port, or renew the mapping. True if the router took at least one protocol."""
        self.mapped = []
        found = discover()
        if not found:
            return False
        control, service, router_ip = self.router = found
        me = local_ip(router_ip)
        for protocol in ("TCP", "UDP"):
            args = {"NewRemoteHost": "", "NewExternalPort": self.port, "NewProtocol": protocol,
                    "NewInternalPort": self.port, "NewInternalClient": me, "NewEnabled": 1,
                    "NewPortMappingDescription": f"btc {protocol}", "NewLeaseDuration": LEASE}
            try:
                soap(control, service, "AddPortMapping", args)
            except urllib.error.HTTPError:  # some routers only take permanent leases (error 725)
                try:
                    soap(control, service, "AddPortMapping", {**args, "NewLeaseDuration": 0})
                except OSError:
                    continue
            except OSError:
                continue
            self.mapped.append(protocol)
        try:
            reply = ET.fromstring(soap(control, service, "GetExternalIPAddress", {}))
            self.external_ip = next((e.text or "" for e in reply.iter() if e.tag.endswith("NewExternalIPAddress")), "")
        except (OSError, ET.ParseError):
            pass
        return bool(self.mapped)

    def close(self):
        if not self.router:
            return
        control, service, _ = self.router
        for protocol in self.mapped:
            try:
                soap(control, service, "DeletePortMapping",
                     {"NewRemoteHost": "", "NewExternalPort": self.port, "NewProtocol": protocol})
            except OSError:
                pass
        self.mapped = []
