"""Minimal RFB client for the SDK-owned virtual desktop tests."""
import socket
import struct


class Screen:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(5)
        self.sock.connect(str(path))
        self.stream = self.sock.makefile("rb")
        assert self.take(12) == b"RFB 003.008\n"
        self.sock.sendall(b"RFB 003.008\n")
        assert 1 in self.take(self.take(1)[0])
        self.sock.sendall(b"\x01")
        assert self.take(4) == b"\0" * 4
        self.sock.sendall(b"\x01")
        self.width, self.height = struct.unpack(">HH", self.take(4))
        self.bits = self.take(16)[0]
        self.take(int.from_bytes(self.take(4), "big"))
        self.sock.sendall(struct.pack(">BBHi", 2, 0, 1, 0))  # raw rectangles

    def take(self, n):
        data = self.stream.read(n)
        if len(data) != n:
            raise EOFError("SDK display closed")
        return data

    def click(self, x, y):
        for mask in (1, 0):
            self.sock.sendall(struct.pack(">BBHH", 5, mask, x, y))

    def region(self, x, y, w, h):
        self.sock.sendall(struct.pack(">BBHHHH", 3, 0, x, y, w, h))
        assert self.take(2) == b"\0\0"
        count = int.from_bytes(self.take(2), "big")
        result = bytearray(w * h * self.bits // 8)
        stride = self.bits // 8
        for _ in range(count):
            left, top, width, height, encoding = struct.unpack(">HHHHi", self.take(12))
            assert encoding == 0
            for row in range(height):
                pixels = self.take(width * stride)
                if y <= top + row < y + h:
                    a, b = max(x, left), min(x + w, left + width)
                    if b > a:
                        off = ((top + row - y) * w + a - x) * stride
                        result[off : off + (b - a) * stride] = pixels[
                            (a - left) * stride : (b - left) * stride
                        ]
        return result

    def close(self):
        self.stream.close()
        self.sock.close()
