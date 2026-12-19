#!/usr/bin/env python3
"""Bridge a TUN device and a UDP peer: one IP packet per UDP datagram.

Linux only; needs CAP_NET_ADMIN to attach the TUN device.
"""

import argparse
import fcntl
import logging
import os
import selectors
import socket
import struct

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


def run(tun, sock, peer):
    sel = selectors.DefaultSelector()
    sel.register(tun, selectors.EVENT_READ)
    sel.register(sock, selectors.EVENT_READ)
    while True:
        for key, _ in sel.select():
            try:
                if key.fileobj == tun:
                    data = os.read(tun, MAX_PACKET)
                    sock.sendto(data, peer)
                else:
                    data, addr = sock.recvfrom(MAX_PACKET)
                    if addr != peer:
                        continue
                    os.write(tun, data)
            except OSError as e:
                logger.debug('drop packet: %s', e)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('-i', '--tun', default='tun0',
                        help='tun device name (default: %(default)s)')
    parser.add_argument('-l', '--listen', default='127.0.0.1:5000',
                        help='local udp address (default: %(default)s)')
    parser.add_argument('-p', '--peer', default='127.0.0.1:5001',
                        help='udp peer, i.e. udp2http (default: %(default)s)')
    parser.add_argument('-d', '--debug', action='store_true')
    args = parser.parse_args()

    logging.basicConfig(level='DEBUG' if args.debug else 'INFO',
                        format='%(asctime)s %(name)s %(levelname)s %(message)s')
    family, listen = resolve(args.listen)
    _, peer = resolve(args.peer, family)
    tun = open_tun(args.tun)
    sock = socket.socket(family, socket.SOCK_DGRAM)
    sock.bind(listen)
    logger.info('%s <-> udp %s <-> %s', args.tun, args.listen, args.peer)
    try:
        run(tun, sock, peer)
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
