#!/usr/bin/env python3
"""Carry UDP datagrams over HTTP (WebSocket) channels.

All channels share one send queue: a channel takes the next datagram only
after the previous one is sent, so faster channels carry more traffic and a
stalled channel holds back little. Received datagrams go to the local UDP
peer. Delivery is unreliable: a full queue or a broken channel drops
datagrams, and reliability is left to the protocol on top.
"""

import argparse
import asyncio
import logging
import socket
import ssl

import aiohttp
from aiohttp import web

logger = logging.getLogger('udp2http')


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


class Local(asyncio.DatagramProtocol):
    """Local UDP endpoint: received datagrams go to the send queue."""

    def __init__(self, queue, peer=None):
        self.queue = queue
        self.peer = peer
        self.fixed_peer = peer is not None
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        if self.fixed_peer:
            if addr != self.peer:
                return
        else:
            self.peer = addr
        try:
            self.queue.put_nowait(data)
        except asyncio.QueueFull:
            logger.debug('send queue full, drop %d bytes', len(data))

    def deliver(self, data):
        if self.peer is not None:
            self.transport.sendto(data, self.peer)


async def pump(ws, local):
    """Send queued datagrams to ws and deliver received ones until ws closes."""

    async def send():
        try:
            while True:
                data = await local.queue.get()
                await ws.send_bytes(data)
        except Exception as e:
            logger.debug('send failed: %s', e)
            await ws.close()

    task = asyncio.create_task(send())
    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.BINARY:
                local.deliver(msg.data)
    finally:
        task.cancel()


def auth_header(token):
    return f'Bearer {token}'


async def dial(url, local, token, retry):
    """Keep one client channel to url open, reconnecting after failures."""
    headers = {'Authorization': auth_header(token)} if token else None
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.ws_connect(url, headers=headers, heartbeat=30) as ws:
                    logger.info('connected %s', url)
                    await pump(ws, local)
                logger.info('disconnected %s', url)
            except Exception as e:
                logger.info('connect %s failed: %s', url, e)
            await asyncio.sleep(retry)


def make_app(local, token, path):
    """HTTP server accepting channels on path; anything else gets 404."""

    async def handle(request):
        if token and request.headers.get('Authorization') != auth_header(token):
            raise web.HTTPNotFound()
        ws = web.WebSocketResponse(heartbeat=30)
        if not ws.can_prepare(request).ok:
            raise web.HTTPNotFound()
        await ws.prepare(request)
        logger.info('accepted %s', request.remote)
        await pump(ws, local)
        logger.info('closed %s', request.remote)
        return ws

    app = web.Application()
    app.router.add_get(path, handle)
    return app


async def run(args):
    loop = asyncio.get_running_loop()
    queue = asyncio.Queue(args.queue)
    family, udp_addr = resolve(args.udp)
    peer = resolve(args.peer, family)[1] if args.peer else None
    _, local = await loop.create_datagram_endpoint(
        lambda: Local(queue, peer), local_addr=udp_addr, family=family)
    logger.info('udp on %s', args.udp)

    tasks = [asyncio.create_task(dial(url, local, args.token, args.retry))
             for url in args.connect for _ in range(args.channels)]

    if args.listen:
        ssl_context = None
        if args.cert:
            ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            ssl_context.load_cert_chain(args.cert, args.key)
        runner = web.AppRunner(make_app(local, args.token, args.path))
        await runner.setup()
        host, port = parse_addr(args.listen)
        await web.TCPSite(runner, host, port, ssl_context=ssl_context).start()
        logger.info('http on %s%s', args.listen, args.path)

    await asyncio.gather(*tasks, asyncio.Event().wait())


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('-u', '--udp', default='127.0.0.1:5001',
                        help='local udp address (default: %(default)s)')
    parser.add_argument('-p', '--peer',
                        help='fixed local udp peer; default: last sender')
    parser.add_argument('-c', '--connect', action='append', default=[],
                        metavar='URL', help='ws/wss url to dial, repeatable')
    parser.add_argument('-n', '--channels', type=int, default=1,
                        help='channels per --connect url (default: %(default)s)')
    parser.add_argument('-l', '--listen', metavar='HOST:PORT',
                        help='accept channels on this http address')
    parser.add_argument('--path', default='/',
                        help='http path for channels (default: %(default)s)')
    parser.add_argument('--cert', help='tls certificate for --listen')
    parser.add_argument('--key', help='tls private key for --listen')
    parser.add_argument('-t', '--token',
                        help='optional auth token; must match on both sides')
    parser.add_argument('-q', '--queue', type=int, default=256,
                        help='send queue size in datagrams (default: %(default)s)')
    parser.add_argument('--retry', type=float, default=1.0,
                        help='seconds before reconnecting (default: %(default)s)')
    parser.add_argument('-d', '--debug', action='store_true')
    args = parser.parse_args()
    if not args.connect and not args.listen:
        parser.error('need --connect or --listen')
    if args.cert and not args.key:
        parser.error('--cert needs --key')

    logging.basicConfig(level='DEBUG' if args.debug else 'INFO',
                        format='%(asctime)s %(name)s %(levelname)s %(message)s')
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
