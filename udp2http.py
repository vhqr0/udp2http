#!/usr/bin/env python3
"""Carry UDP datagrams over HTTP channels.

All channels share one send queue: a channel takes the next datagram only
after the previous one is sent, so faster channels carry more traffic and a
stalled channel holds back little. Received datagrams go to the local UDP
peer. Delivery is unreliable: a full queue or a broken channel drops
datagrams, and reliability is left to the protocol on top.

Channel types (client side, -c TYPE=URL):
  ws           duplex, websocket, one message per datagram
  ws-up        upload only, websocket
  ws-down      download only, websocket
  stream-up    upload, one long chunked POST
  packet-up    upload, one POST per batch of datagrams
  stream-down  download, one long chunked GET response
  stream       duplex, one long chunked POST and its chunked response
  sse          download, text/event-stream with base64 datagrams
The server accepts all types on the same path.
"""

import argparse
import asyncio
import base64
import logging
import os
import random
import socket
import ssl
import struct
import time

import aiohttp
from aiohttp import web

logger = logging.getLogger('udp2http')

KEEPALIVE = 30
# a channel whose send makes no progress for STALL seconds is dropped
STALL = 20
CHANNEL_ID = 'X-Channel-Id'
# ws direction as seen by the dialer (up or down), or duplex for a stream POST
CHANNEL_MODE = 'X-Channel-Mode'
FRAME = struct.Struct('!H')
BATCH = 65536
SSE_TYPE = 'text/event-stream'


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
    """Local UDP endpoint: received datagrams go to the send queue.

    Queued datagrams carry their enqueue time; a datagram that waited longer
    than max_age seconds (0: no limit) is dropped instead of sent, since the
    protocol on top has most likely given up on it already.
    """

    def __init__(self, queue, peer=None, max_age=0):
        self.queue = queue
        self.max_age = max_age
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
        if self.queue.full():
            # drop the oldest: it is the most likely to be stale already
            _, dropped = self.queue.get_nowait()
            logger.debug('send queue full, drop %d bytes', len(dropped))
        self.queue.put_nowait((time.monotonic(), data))

    def fresh(self, item):
        queued_at, data = item
        if self.max_age and time.monotonic() - queued_at > self.max_age:
            logger.debug('datagram too old, drop %d bytes', len(data))
            return None
        return data

    async def get(self):
        """Next datagram that is not too old."""
        while (data := self.fresh(await self.queue.get())) is None:
            pass
        return data

    def get_nowait(self):
        """Like get, but raise asyncio.QueueEmpty instead of waiting."""
        while (data := self.fresh(self.queue.get_nowait())) is None:
            pass
        return data

    def deliver(self, data):
        if data and self.peer is not None:
            self.transport.sendto(data, self.peer)


def set_stall_timeout(sock):
    """Abort the connection once sent data stays unacknowledged for STALL
    seconds, so a vanished peer fails fast instead of after minutes of TCP
    retransmission."""
    if sock is not None and hasattr(socket, 'TCP_USER_TIMEOUT'):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, STALL * 1000)


def client_socket(addr_info):
    family, type_, proto, _, _ = addr_info
    sock = socket.socket(family, type_, proto)
    sock.setblocking(False)
    set_stall_timeout(sock)
    return sock


# encoding

def frame(data):
    """Binary stream framing: 2-byte length + datagram, empty = keepalive."""
    return FRAME.pack(len(data)) + data


async def read_frames(content, local):
    while True:
        try:
            (size,) = FRAME.unpack(await content.readexactly(FRAME.size))
            local.deliver(await content.readexactly(size))
        except asyncio.IncompleteReadError:
            return


def sse_event(data):
    return b'data: ' + base64.b64encode(data) + b'\n\n'


SSE_KEEPALIVE = b': keepalive\n\n'


async def read_events(content, local):
    while line := await content.readline():
        if line.startswith(b'data:'):
            local.deliver(base64.b64decode(line[5:].strip()))


async def next_datagram(local):
    """Next datagram to send, or None after KEEPALIVE seconds idle."""
    try:
        return await asyncio.wait_for(local.get(), KEEPALIVE)
    except asyncio.TimeoutError:
        return None


async def batch(local):
    """Wait for one datagram, then take what is already queued, as frames."""
    body = frame(await local.get())
    while len(body) < BATCH:
        try:
            body += frame(local.get_nowait())
        except asyncio.QueueEmpty:
            break
    return body


async def send_stream(write, local, encode, keepalive):
    """Write queued datagrams until write fails."""
    while True:
        data = await next_datagram(local)
        await asyncio.wait_for(write(keepalive if data is None else encode(data)), STALL)


async def pump_ws(ws, local, send=True, recv=True):
    """Send queued datagrams to ws and deliver received ones until ws closes.

    The ws is read even when recv is off, to keep the heartbeat working.
    """

    async def sender():
        try:
            while True:
                data = await local.get()
                await asyncio.wait_for(ws.send_bytes(data), STALL)
        except Exception as e:
            logger.debug('ws send failed: %s', e)
            await ws.close()

    task = asyncio.create_task(sender()) if send else None
    try:
        async for msg in ws:
            if recv and msg.type == aiohttp.WSMsgType.BINARY:
                local.deliver(msg.data)
    finally:
        if task is not None:
            task.cancel()


# client channels

# Each channel calls up() once it is established, and returns or raises when
# it ends.

def ws_channel(mode=None):
    async def channel(session, url, headers, local, up):
        if mode is not None:
            headers = {**headers, CHANNEL_MODE: mode}
        async with session.ws_connect(url, headers=headers, heartbeat=KEEPALIVE) as ws:
            up()
            await pump_ws(ws, local, send=mode != 'down', recv=mode != 'up')
    return channel


async def upload_body(local, up=None):
    """Chunked request body of queued datagrams, with keepalive frames."""
    if up is not None:
        up()  # body is pulled only after the connection is open
    while True:
        data = await next_datagram(local)
        yield frame(b'' if data is None else data)


async def stream_up_channel(session, url, headers, local, up):
    async with session.post(url, data=upload_body(local, up), headers=headers) as resp:
        resp.raise_for_status()


async def stream_channel(session, url, headers, local, up):
    # the response is read while the request body is still being sent
    async with session.post(url, data=upload_body(local), headers={**headers, CHANNEL_MODE: 'duplex'},
                            timeout=aiohttp.ClientTimeout(sock_read=KEEPALIVE * 3)) as resp:
        resp.raise_for_status()
        up()
        await read_frames(resp.content, local)


async def packet_up_channel(session, url, headers, local, up):
    while True:
        body = await batch(local)
        for attempt in (1, 2):
            try:
                async with session.post(url, data=body, headers=headers,
                                        timeout=aiohttp.ClientTimeout(total=STALL)) as resp:
                    resp.raise_for_status()
                up()
                break
            except aiohttp.ServerDisconnectedError:
                # stale keep-alive connection: retry once on a fresh one;
                # a duplicate delivery is harmless for datagrams
                if attempt == 2:
                    raise


async def stream_down_channel(session, url, headers, local, up):
    async with session.get(url, headers=headers,
                           timeout=aiohttp.ClientTimeout(sock_read=KEEPALIVE * 3)) as resp:
        resp.raise_for_status()
        up()
        await read_frames(resp.content, local)


async def sse_channel(session, url, headers, local, up):
    headers = {**headers, 'Accept': SSE_TYPE}
    async with session.get(url, headers=headers,
                           timeout=aiohttp.ClientTimeout(sock_read=KEEPALIVE * 3)) as resp:
        resp.raise_for_status()
        up()
        await read_events(resp.content, local)


CHANNELS = {
    'ws': ws_channel(),
    'ws-up': ws_channel('up'),
    'ws-down': ws_channel('down'),
    'stream-up': stream_up_channel,
    'packet-up': packet_up_channel,
    'stream-down': stream_down_channel,
    'stream': stream_channel,
    'sse': sse_channel,
}


def auth_header(token):
    return f'Bearer {token}'


async def dial(kind, url, local, token, retry, retry_max):
    """Keep one client channel open, reopening it whenever it fails or ends.

    The delay before reopening starts at retry and doubles after each failed
    attempt up to retry_max; it is reset once a channel gets established.
    """
    headers = {}
    if token:
        headers['Authorization'] = auth_header(token)
    if kind != 'packet-up':
        # a long-lived channel keeps its id across reopens, so the server can
        # drop the previous, possibly half-dead, connection of this channel;
        # packet-up requests are independent short requests and carry none
        headers[CHANNEL_ID] = os.urandom(8).hex()
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10)
    connector = aiohttp.TCPConnector(keepalive_timeout=10, socket_factory=client_socket)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector,
                                     read_bufsize=2 ** 18) as session:
        delay = retry
        while True:
            established = False

            def up():
                nonlocal established
                if not established:
                    established = True
                    logger.info('connected %s %s', kind, url)

            try:
                await CHANNELS[kind](session, url, headers, local, up)
                error = 'closed'
            except Exception as e:
                error = repr(e)
            if established:
                delay = retry
            logger.info('%s %s %s: %s, retry in %.0fs', kind, url,
                        'disconnected' if established else 'failed', error, delay)
            # jitter keeps many channels from reconnecting in lockstep
            await asyncio.sleep(delay * random.uniform(0.8, 1.2))
            delay = min(delay * 2, retry_max)


# server

async def accept_stream_down(request, local, content_type, encode, keepalive, duplex=False):
    """Stream datagrams in the response; with duplex also read the request body."""
    resp = web.StreamResponse(headers={'Content-Type': content_type,
                                       'Cache-Control': 'no-cache',
                                       'X-Accel-Buffering': 'no'})
    await resp.prepare(request)
    name = 'stream' if duplex else content_type
    logger.info('accepted %s from %s', name, request.remote)
    reader = asyncio.create_task(read_frames(request.content, local)) if duplex else None
    sender = asyncio.create_task(send_stream(resp.write, local, encode, keepalive))
    try:
        # either direction ending ends the channel
        done, _ = await asyncio.wait([t for t in (reader, sender) if t is not None],
                                     return_when=asyncio.FIRST_COMPLETED)
        for t in done:
            if t.exception() is not None:
                logger.info('closed %s from %s: %r', name, request.remote, t.exception())
    finally:
        for t in (reader, sender):
            if t is not None:
                t.cancel()
    return resp


def make_app(local, token, path):
    """HTTP server accepting all channel types on path; anything else gets 404.

    Long-lived channels carry a channel id, and a request carrying the id of
    a live connection replaces it: the client only reopens a channel after
    giving up on it, so the old one is dead or dying and would otherwise keep
    taking datagrams from the queue. Short packet-up requests carry no id.
    """
    channels = {}  # channel id -> (handler task, transport)

    async def handle(request):
        if token and request.headers.get('Authorization') != auth_header(token):
            raise web.HTTPNotFound()
        set_stall_timeout(request.transport.get_extra_info('socket') if request.transport else None)
        cid = request.headers.get(CHANNEL_ID)
        if cid is None:
            return await serve(request)
        old = channels.get(cid)
        if old is not None:
            logger.info('replace channel %s from %s', cid, request.remote)
            old_task, old_transport = old
            old_task.cancel()
            if old_transport is not None:
                old_transport.close()
        me = (asyncio.current_task(), request.transport)
        channels[cid] = me
        try:
            return await serve(request)
        finally:
            if channels.get(cid) is me:
                del channels[cid]

    async def serve(request):
        if request.method == 'POST' and request.headers.get(CHANNEL_MODE) == 'duplex':
            return await accept_stream_down(request, local, 'application/octet-stream',
                                            frame, frame(b''), duplex=True)
        if request.method == 'POST':
            await read_frames(request.content, local)
            return web.Response(status=204)
        ws = web.WebSocketResponse(heartbeat=KEEPALIVE)
        if ws.can_prepare(request).ok:
            await ws.prepare(request)
            logger.info('accepted ws from %s', request.remote)
            mode = request.headers.get(CHANNEL_MODE)
            # the dialer's upload is our download and vice versa
            await pump_ws(ws, local, send=mode != 'up', recv=mode != 'down')
            logger.info('closed ws from %s', request.remote)
            return ws
        if SSE_TYPE in request.headers.get('Accept', ''):
            return await accept_stream_down(request, local, SSE_TYPE, sse_event, SSE_KEEPALIVE)
        return await accept_stream_down(request, local, 'application/octet-stream', frame, frame(b''))

    app = web.Application()
    app.router.add_get(path, handle)
    app.router.add_post(path, handle)
    return app


async def run(args):
    loop = asyncio.get_running_loop()
    queue = asyncio.Queue(args.queue)
    family, udp_addr = resolve(args.udp)
    peer = resolve(args.peer, family)[1] if args.peer else None
    _, local = await loop.create_datagram_endpoint(
        lambda: Local(queue, peer, args.max_age), local_addr=udp_addr, family=family)
    logger.info('udp on %s', args.udp)

    tasks = [asyncio.create_task(dial(kind, url, local, args.token, args.retry, args.retry_max))
             for kind, url in args.connect for _ in range(args.channels)]

    if args.listen:
        ssl_context = None
        if args.cert:
            ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            ssl_context.load_cert_chain(args.cert, args.key)
        runner = web.AppRunner(make_app(local, args.token, args.path), access_log=None)
        await runner.setup()
        for addr in args.listen:
            host, port = parse_addr(addr)
            await web.TCPSite(runner, host, port, ssl_context=ssl_context).start()
            logger.info('http on %s%s', addr, args.path)

    await asyncio.gather(*tasks, asyncio.Event().wait())


def channel_arg(arg):
    """Parse 'TYPE=URL' or plain 'URL' (= ws)."""
    kind, sep, url = arg.partition('=')
    if sep and kind in CHANNELS:
        return kind, url
    return 'ws', arg


def main():
    parser = argparse.ArgumentParser(
        description=__doc__.split('\n\n')[0],
        epilog=__doc__.split('\n\n', 2)[2],
        formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('-u', '--udp', default='127.0.0.1:5001',
                        help='local udp address (default: %(default)s)')
    parser.add_argument('-p', '--peer',
                        help='fixed local udp peer; default: last sender')
    parser.add_argument('-c', '--connect', action='append', default=[], type=channel_arg,
                        metavar='[TYPE=]URL', help='channel to open, repeatable; TYPE defaults to ws')
    parser.add_argument('-n', '--channels', type=int, default=1,
                        help='channels per --connect (default: %(default)s)')
    parser.add_argument('-l', '--listen', action='append', default=[], metavar='HOST:PORT',
                        help='accept channels on this http address, repeatable')
    parser.add_argument('--path', default='/',
                        help='http path for channels (default: %(default)s)')
    parser.add_argument('--cert', help='tls certificate for all --listen addresses')
    parser.add_argument('--key', help='tls private key for --listen')
    parser.add_argument('-t', '--token',
                        help='optional auth token; must match on both sides')
    parser.add_argument('-q', '--queue', type=int, default=256,
                        help='send queue size in datagrams; when full the oldest is dropped '
                        '(default: %(default)s)')
    parser.add_argument('-a', '--max-age', type=float, default=1.0,
                        help='drop datagrams queued longer than this many seconds, '
                        '0 for no limit (default: %(default)s)')
    parser.add_argument('--retry', type=float, default=1.0,
                        help='initial seconds before reopening a channel, doubled after '
                        'each failed attempt (default: %(default)s)')
    parser.add_argument('--retry-max', type=float, default=3600.0,
                        help='maximum seconds between attempts (default: %(default)s)')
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
