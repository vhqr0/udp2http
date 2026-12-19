#!/usr/bin/env python3
"""Bridge a TUN device and a UDP peer: one IP packet per UDP datagram.

Plain mode is for a local peer such as udp2http. With --key packets are
encrypted and authenticated, so two tun2udp can also talk directly over the
internet; with --accept the peer address follows the last valid packet, for
the side without a fixed peer (and for roaming).

Linux only; needs CAP_NET_ADMIN to attach the TUN device.
"""

import argparse
import collections
import fcntl
import hashlib
import logging
import os
import selectors
import socket
import struct
import time

TUNSETIFF = 0x400454CA
IFF_TUN = 0x0001
IFF_NO_PI = 0x1000
MAX_PACKET = 65535

logger = logging.getLogger('tun2udp')


def parse_addr(addr):
    """Parse 'host:port' or '[v6host]:port'."""
    host, _, port = addr.rpartition(':')
    return host.strip('[]') or '127.0.0.1', int(port)


def resolve(addr, family=0):
    """Resolve 'host:port' to (family, sockaddr) for UDP."""
    host, port = parse_addr(addr)
    family, _, _, _, sockaddr = socket.getaddrinfo(
        host, port, family=family, type=socket.SOCK_DGRAM)[0]
    return family, sockaddr


def open_tun(name):
    """Attach to (or create) TUN device name, without packet info header."""
    fd = os.open('/dev/net/tun', os.O_RDWR)
    fcntl.ioctl(fd, TUNSETIFF, struct.pack('16sH', name.encode(), IFF_TUN | IFF_NO_PI))
    return fd


class Cipher:
    """ChaCha20-Poly1305 with a key derived from a shared password.

    Packet: nonce(12) || seal(time(8) || sender(8) || ip packet).
    A packet is accepted only if it authenticates, its time is within window
    seconds of ours, its nonce was not seen within the window (replay), and
    it was not sent by ourselves (reflection).
    """

    NONCE = 12
    HEADER = struct.Struct('!d8s')

    def __init__(self, password, window):
        from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
        key = hashlib.scrypt(password.encode(), salt=b'tun2udp', n=2 ** 14, r=8, p=1, dklen=32)
        self.aead = ChaCha20Poly1305(key)
        self.sender = os.urandom(8)
        self.window = window
        self.seen = collections.OrderedDict()  # nonce -> time, oldest first

    def seal(self, data):
        nonce = os.urandom(self.NONCE)
        return nonce + self.aead.encrypt(nonce, self.HEADER.pack(time.time(), self.sender) + data, None)

    def open(self, packet):
        """Plain IP packet, or None if packet is not acceptable."""
        from cryptography.exceptions import InvalidTag
        nonce = packet[:self.NONCE]
        try:
            plain = self.aead.decrypt(nonce, packet[self.NONCE:], None)
        except (InvalidTag, ValueError):
            return None
        sent, sender = self.HEADER.unpack_from(plain)
        now = time.time()
        if sender == self.sender or abs(now - sent) > self.window or nonce in self.seen:
            return None
        while self.seen and next(iter(self.seen.values())) < now - self.window:
            self.seen.popitem(last=False)
        self.seen[nonce] = now
        return plain[self.HEADER.size:]


def run(tun, sock, peer, cipher=None, accept=False):
    sel = selectors.DefaultSelector()
    sel.register(tun, selectors.EVENT_READ)
    sel.register(sock, selectors.EVENT_READ)
    while True:
        for key, _ in sel.select():
            try:
                if key.fileobj == tun:
                    data = os.read(tun, MAX_PACKET)
                    if peer is None:
                        continue  # passive and no valid packet seen yet
                    sock.sendto(cipher.seal(data) if cipher else data, peer)
                else:
                    data, addr = sock.recvfrom(MAX_PACKET)
                    if not accept and addr != peer:
                        continue
                    if cipher is not None and (data := cipher.open(data)) is None:
                        logger.debug('drop invalid packet from %s', addr)
                        continue
                    if accept and addr != peer:
                        logger.info('peer %s', addr)
                        peer = addr
                    os.write(tun, data)
            except OSError as e:
                logger.debug('drop packet: %s', e)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__.split('\n\n')[0],
        epilog=__doc__.split('\n\n', 1)[1],
        formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('-i', '--tun', default='tun0',
                        help='tun device name (default: %(default)s)')
    parser.add_argument('-l', '--listen', default='127.0.0.1:5000',
                        help='local udp address (default: %(default)s)')
    parser.add_argument('-p', '--peer',
                        help='udp peer, e.g. udp2http or the remote tun2udp; '
                        'default 127.0.0.1:5001 unless --accept')
    parser.add_argument('-a', '--accept', action='store_true',
                        help='follow the address of the last valid packet as peer; '
                        'use with --key unless listening on loopback')
    parser.add_argument('-k', '--key',
                        help='shared password; encrypt and authenticate packets '
                        '(needs the cryptography package)')
    parser.add_argument('-w', '--window', type=float, default=30.0,
                        help='with --key, max clock difference in seconds (default: %(default)s)')
    parser.add_argument('-d', '--debug', action='store_true')
    args = parser.parse_args()
    if args.peer is None and not args.accept:
        args.peer = '127.0.0.1:5001'

    logging.basicConfig(level='DEBUG' if args.debug else 'INFO',
                        format='%(asctime)s %(name)s %(levelname)s %(message)s')
    family, listen = resolve(args.listen)
    peer = resolve(args.peer, family)[1] if args.peer else None
    cipher = Cipher(args.key, args.window) if args.key else None
    tun = open_tun(args.tun)
    sock = socket.socket(family, socket.SOCK_DGRAM)
    sock.bind(listen)
    logger.info('%s <-> udp %s <-> %s%s%s', args.tun, args.listen, args.peer or 'any',
                ' (accept)' if args.accept else '', ' encrypted' if cipher else '')
    try:
        run(tun, sock, peer, cipher, args.accept)
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
