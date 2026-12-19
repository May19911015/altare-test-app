const http = require('http');
const net = require('net');
const dgram = require('dgram');
const dns = require('dns');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const UUID = process.env.UUID || '';
const WS_PATH = process.env.WS_PATH || '';
const SUB_PATH = process.env.SUB_PATH || '';
const HOST = process.env.APP_HOST || 'altare-test-app.go.altare.global';

// DNS cache: repeated lookups for the same host skip a resolver round-trip
const dnsCache = new Map();
function cachedLookup(hostname, options, callback) {
  if (typeof options === 'function') { callback = options; options = {}; }
  const key = hostname + '|' + (options.family || 0);
  const hit = dnsCache.get(key);
  if (hit && hit.exp > Date.now()) {
    if (options.all) return callback(null, hit.all);
    return callback(null, hit.address, hit.family);
  }
  dns.lookup(hostname, { ...options, all: true }, (err, addresses) => {
    if (err || !addresses.length) return callback(err || new Error('no address'));
    dnsCache.set(key, { all: addresses, address: addresses[0].address, family: addresses[0].family, exp: Date.now() + 60000 });
    if (dnsCache.size > 2000) dnsCache.clear();
    if (options.all) return callback(null, addresses);
    callback(null, addresses[0].address, addresses[0].family);
  });
}
process.on('uncaughtException', (e) => console.error('uncaught', e.message));
process.on('unhandledRejection', (e) => console.error('unhandled', e && e.message));

const expectedUuid = UUID ? Buffer.from(UUID.replace(/-/g, ''), 'hex') : Buffer.alloc(16);

const server = http.createServer((req, res) => {
  if (SUB_PATH && req.url === SUB_PATH) {
    const link = `vless://${UUID}@${HOST}:443?encryption=none&security=tls&sni=${HOST}&type=ws&host=${HOST}&path=${encodeURIComponent(WS_PATH)}#Altare-Portland`;
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(Buffer.from(link + '\n').toString('base64'));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<h1>Hello from co!</h1><p>Altare node is running.</p>');
});

const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 4 * 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  if (!WS_PATH || req.url !== WS_PATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let alive = true;
  ws.on('pong', () => { alive = true; });
  const pingTimer = setInterval(() => {
    if (!alive) { ws.terminate(); return; }
    alive = false;
    if (ws.readyState === ws.OPEN) ws.ping();
  }, 15000);
  ws.on('close', () => clearInterval(pingTimer));
  let remote = null;
  let headerParsed = false;
  let buffered = Buffer.alloc(0);

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerParsed) {
      if (remote && !remote.destroyed) remote.write(chunk);
      return;
    }
    buffered = Buffer.concat([buffered, chunk]);
    if (buffered.length < 22) return;
    const version = buffered[0];
    if (!buffered.subarray(1, 17).equals(expectedUuid)) { ws.close(); return; }
    const addonLen = buffered[17];
    let offset = 18 + addonLen;
    if (buffered.length < offset + 4) return;
    const command = buffered[offset]; offset += 1;
    if (command !== 1 && command !== 2) { ws.close(); return; }
    const port = buffered.readUInt16BE(offset); offset += 2;
    const addrType = buffered[offset]; offset += 1;
    let host;
    if (addrType === 1) {
      if (buffered.length < offset + 4) return;
      host = [...buffered.subarray(offset, offset + 4)].join('.'); offset += 4;
    } else if (addrType === 2) {
      const len = buffered[offset]; offset += 1;
      if (buffered.length < offset + len) return;
      host = buffered.subarray(offset, offset + len).toString(); offset += len;
    } else if (addrType === 3) {
      if (buffered.length < offset + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buffered.readUInt16BE(offset + i).toString(16));
      host = parts.join(':'); offset += 16;
    } else { ws.close(); return; }

    headerParsed = true;
    const rest = buffered.subarray(offset);
    if (command === 2) {
      // UDP relay (mainly DNS): packets are 2-byte length prefixed
      const udp = dgram.createSocket(host.includes(':') ? 'udp6' : 'udp4');
      remote = { write: (buf) => {
        let off = 0;
        while (off + 2 <= buf.length) {
          const len = buf.readUInt16BE(off); off += 2;
          if (off + len > buf.length) break;
          udp.send(buf.subarray(off, off + len), port, host);
          off += len;
        }
      }, destroy: () => { try { udp.close(); } catch {} } };
      let sentHeader = false;
      udp.on('message', (msg) => {
        if (ws.readyState !== ws.OPEN) return;
        const head = Buffer.alloc(2); head.writeUInt16BE(msg.length);
        if (!sentHeader) { sentHeader = true; ws.send(Buffer.concat([Buffer.from([version, 0]), head, msg])); }
        else ws.send(Buffer.concat([head, msg]));
      });
      udp.on('error', () => ws.close());
      if (rest.length) remote.write(rest);
      return;
    }
    remote = net.connect({ port, host, lookup: cachedLookup, autoSelectFamily: true, autoSelectFamilyAttemptTimeout: 250 }, () => {
      remote.setNoDelay(true);
      remote.setKeepAlive(true, 30000);
      ws.send(Buffer.from([version, 0]));
      if (rest.length) remote.write(rest);
    });
    remote.on('data', (d) => {
      if (ws.readyState !== ws.OPEN) return;
      ws.send(d);
      if (ws.bufferedAmount > 1024 * 1024) {
        remote.pause();
        const t = setInterval(() => {
          if (ws.bufferedAmount < 256 * 1024 || ws.readyState !== ws.OPEN) { clearInterval(t); if (!remote.destroyed) remote.resume(); }
        }, 50);
      }
    });
    remote.setTimeout(15000, () => { if (!remote.bytesRead && !remote.bytesWritten) remote.destroy(); });
    remote.on('error', () => ws.close());
    remote.on('close', () => ws.close());
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', () => { if (remote) remote.destroy(); });
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;
server.listen(PORT, '0.0.0.0', () => console.log('Listening on ' + PORT));
