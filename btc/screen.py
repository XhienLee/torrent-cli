"""A live view of every torrent (progress, speeds, peers, state), redrawn in place once a second.

In a terminal, p pauses or resumes everything and q quits. When output isn't a terminal, nothing is drawn.
"""
import asyncio
import os
import sys
import threading
import time

from btc.download import size_text


def clean(text, newlines: bool = False) -> str:
    """Text from strangers (torrent and file names, tracker messages) with control codes shown as \\x1b and the like.

    A name could otherwise carry escape codes that retitle the window, clear the screen or fake other output.
    """
    return "".join(ch if ch.isprintable() or (newlines and ch == "\n") else ch.encode("unicode_escape").decode()
                   for ch in str(text))


def speed_text(bps: float) -> str:
    return f"{bps / 1024:7.1f} KiB/s" if bps < 1048576 else f"{bps / 1048576:7.2f} MiB/s"


def eta_text(seconds: float) -> str:
    if seconds <= 0 or seconds > 99 * 3600:
        return "--"
    h, rest = divmod(int(seconds), 3600)
    return f"{h}h{rest // 60:02d}m" if h else f"{rest // 60}m{rest % 60:02d}s"


class Screen:
    def __init__(self, client, stream=sys.stderr):
        self.client, self.stream = client, stream
        self.tty = stream.isatty()
        self.lines = 0
        self.samples: dict[bytes, tuple[float, int, int]] = {}  # info hash -> (time, downloaded, uploaded)
        self.speeds: dict[bytes, tuple[float, float]] = {}

    def _speed(self, info_hash: bytes, dl) -> tuple[float, float]:
        now = time.monotonic()
        then, down, up = self.samples.get(info_hash, (now, dl.downloaded, dl.uploaded))
        if now - then >= 1:
            self.speeds[info_hash] = ((dl.downloaded - down) / (now - then), (dl.uploaded - up) / (now - then))
            self.samples[info_hash] = (now, dl.downloaded, dl.uploaded)
        elif info_hash not in self.samples:
            self.samples[info_hash] = (now, dl.downloaded, dl.uploaded)
        return self.speeds.get(info_hash, (0.0, 0.0))

    def render(self, width: int = 100) -> list[str]:
        c = self.client
        head = [f"port {c.port}" if c.port else "not listening (proxy)"]
        if c.nodes:
            head.append(f"DHT {sum(n.size() for n in c.nodes.values())} nodes")
        if c.use_upnp:
            head.append(f"UPnP: {c.upnp_status}")
        lines = ["btc  " + "  |  ".join(head)]
        total_down = total_up = 0.0
        name_width = max(12, width - 82)
        for s in c.torrents.values():
            dl = s.dl
            down, up = self._speed(s.t.info_hash, dl)
            total_down, total_up = total_down + down, total_up + up
            done = dl.done_bytes / dl.wanted_bytes if dl.wanted_bytes else 1.0
            seeds = sum(p.is_seed for p in dl.conns)
            name = clean(s.t.name)
            name = name if len(name) <= name_width else name[:name_width - 1] + "~"
            eta = eta_text((dl.wanted_bytes - dl.done_bytes) / down) if s.state == "downloading" and down else ""
            ratio = dl.total_uploaded / dl.wanted_bytes if dl.wanted_bytes else 0.0
            lines.append(f"{name:<{name_width}} {s.state:<11} {100 * done:5.1f}%  down {speed_text(down)}  "
                         f"up {speed_text(up)}  {dl.peers:3d} peers ({seeds} seeds)  ratio {ratio:4.2f}  {eta}")
            if s.error:
                lines.append(f"    {clean(s.error)}")
        lines.append(f"total: down {speed_text(total_down)}  up {speed_text(total_up)}  "
                     f"downloaded {size_text(sum(s.dl.downloaded for s in c.torrents.values()))}  "
                     f"uploaded {size_text(sum(s.dl.uploaded for s in c.torrents.values()))}")
        if self.tty:
            lines.append("p pause/resume   q quit (progress is saved; run the same command to continue)")
        return lines

    def draw(self):
        if not self.tty:
            return
        width = os.get_terminal_size(self.stream.fileno()).columns if self.tty else 100
        lines = [line[:width - 1] for line in self.render(width)]
        out = f"\x1b[{self.lines}F" if self.lines else ""  # back to the top of what we drew last time
        out += "".join(line + "\x1b[K\n" for line in lines)
        if len(lines) < self.lines:
            out += "\x1b[J"  # clear leftover lines below
        self.stream.write(out)
        self.stream.flush()
        self.lines = len(lines)

    async def run(self):
        enable_ansi()
        while True:
            self.draw()
            await asyncio.sleep(1)


def enable_ansi():
    """Windows consoles need to be told to understand cursor movement codes."""
    if os.name == "nt":
        try:
            import ctypes
            kernel = ctypes.windll.kernel32
            handle = kernel.GetStdHandle(-12)  # stderr
            mode = ctypes.c_uint32()
            if kernel.GetConsoleMode(handle, ctypes.byref(mode)):
                kernel.SetConsoleMode(handle, mode.value | 0x0004)  # ENABLE_VIRTUAL_TERMINAL_PROCESSING
        except (AttributeError, OSError):
            pass


class Keys:
    """Single key presses from the terminal, without Enter, handed to on_key on the event loop."""

    def __init__(self, on_key):
        self.on_key = on_key
        self.loop = asyncio.get_running_loop()
        self.restore = None
        if not sys.stdin.isatty():
            return
        if os.name == "nt":
            import msvcrt
            read = msvcrt.getwch
        else:
            import termios
            import tty
            fd = sys.stdin.fileno()
            saved = termios.tcgetattr(fd)
            tty.setcbreak(fd)
            self.restore = lambda: termios.tcsetattr(fd, termios.TCSADRAIN, saved)

            def read():
                return sys.stdin.read(1)
        threading.Thread(target=self._loop, args=(read,), daemon=True).start()

    def _loop(self, read):
        while True:
            try:
                key = read()
            except (OSError, ValueError):
                return
            if not key:
                return
            try:
                self.loop.call_soon_threadsafe(self.on_key, key.lower())
            except RuntimeError:  # btc already finished
                return

    def close(self):
        if self.restore:
            self.restore()
