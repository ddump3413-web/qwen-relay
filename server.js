// Qwen Relay — stable front door for Qwen4 in Colab.
// Phone -> this server (Render) -> WebSocket -> relay_agent.py in Colab -> llama-server :8090
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const RELAY_TOKEN = process.env.RELAY_TOKEN || '';
const CHAT_PASSWORD = process.env.CHAT_PASSWORD || '';
if (!RELAY_TOKEN || !CHAT_PASSWORD) {
  console.error('FATAL: set RELAY_TOKEN and CHAT_PASSWORD env vars');
  process.exit(1);
}
const CHAT_TOKEN = crypto.createHmac('sha256', RELAY_TOKEN).update('qwen-relay-chat').digest('hex');
const INDEX = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));

let agent = null;          // single Colab agent WebSocket
let agentSince = null;
const pending = new Map(); // id -> {res, timer}

function safeEq(a, b) {
  const ba = Buffer.from(String(a || '')), bb = Buffer.from(String(b || ''));
  return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
}
function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}
function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
}
function readBody(req, limit = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = []; let size = 0;
    req.on('data', c => { size += c.length; if (size > limit) { reject(new Error('body too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

// Forward a POST to a Colab upstream via the agent websocket.
// upstream: 'llama' (:8090 chat) or 'audio' (:8091 voice/SFX). Response chunks
// arrive base64-encoded, so binary wav bodies pass through unchanged.
function forwardToAgent(req, res, pathName, upstream, body) {
  const id = crypto.randomUUID();
  const timer = setTimeout(() => {
    if (pending.delete(id) && !res.writableEnded) {
      if (!res.headersSent) json(res, 504, { error: { message: 'model timed out', type: 'server_error' } }); else res.end();
    }
  }, 2 * 60 * 60 * 1000);
  pending.set(id, { res, timer, headed: false });
  res.on('close', () => {
    if (!res.writableEnded && pending.delete(id)) {
      clearTimeout(timer); try { agent.send(JSON.stringify({ id, type: 'abort' })); } catch {}
    }
  });
  agent.send(JSON.stringify({
    id, method: 'POST', path: pathName, upstream,
    headers: { 'Content-Type': 'application/json' },
    body_b64: body.toString('base64'),
  }));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  cors(res);
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  try {
    if (req.method === 'GET' && url.pathname === '/') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      return res.end(INDEX);
    }
    if (req.method === 'GET' && (url.pathname === '/api/status' || url.pathname === '/health')) {
      return json(res, 200, { agentOnline: !!agent, agentSince });
    }
    if (req.method === 'POST' && url.pathname === '/api/login') {
      const { password } = JSON.parse((await readBody(req)).toString() || '{}');
      if (!safeEq(password, CHAT_PASSWORD)) return json(res, 401, { error: 'wrong password' });
      return json(res, 200, { token: CHAT_TOKEN });
    }
    if (req.method === 'GET' && (url.pathname === '/v1/models' || url.pathname === '/v1e/models')) {
      const auth = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      if (!safeEq(auth, CHAT_TOKEN) && !safeEq(auth, CHAT_PASSWORD))
        return json(res, 401, { error: { message: 'unauthorized', type: 'invalid_request_error' } });
      return json(res, 200, { object: 'list', data: [{
        id: 'qwen4-35b-a3b', object: 'model', created: 0, owned_by: 'colab',
      }] });
    }
    if (req.method === 'POST' && (url.pathname === '/v1/audio/speech' || url.pathname === '/v1/audio/clone' || url.pathname === '/api/sfx')) {
      const auth = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      if (!safeEq(auth, CHAT_TOKEN) && !safeEq(auth, CHAT_PASSWORD))
        return json(res, 401, { error: { message: 'unauthorized', type: 'invalid_request_error' } });
      if (!agent || agent.readyState !== 1)
        return json(res, 503, { error: { message: 'Colab audio offline — start notebook + audio server + relay cell', type: 'server_error' } });
      // clone carries a base64 reference wav, so it needs a larger body cap
      const limit = url.pathname === '/v1/audio/clone' ? 24 * 1024 * 1024 : 1024 * 1024;
      const payload = JSON.parse((await readBody(req, limit)).toString() || '{}');
      if ((url.pathname === '/v1/audio/speech' || url.pathname === '/v1/audio/clone') && !payload.input)
        return json(res, 400, { error: { message: 'input required', type: 'invalid_request_error' } });
      if (url.pathname === '/v1/audio/clone' && (!payload.ref_audio_b64 || !payload.ref_text))
        return json(res, 400, { error: { message: 'ref_audio_b64 and ref_text required', type: 'invalid_request_error' } });
      if (url.pathname === '/api/sfx' && !payload.prompt)
        return json(res, 400, { error: { message: 'prompt required', type: 'invalid_request_error' } });
      forwardToAgent(req, res, url.pathname, 'audio', Buffer.from(JSON.stringify(payload)));
      return;
    }
    if (req.method === 'POST' && (url.pathname === '/api/chat' || url.pathname === '/v1/chat/completions' || url.pathname === '/v1e/chat/completions')) {
      const auth = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      // /api/chat: derived token (web UI). /v1: chat password OR derived token (apps).
      const ok = url.pathname === '/api/chat'
        ? safeEq(auth, CHAT_TOKEN)
        : (safeEq(auth, CHAT_TOKEN) || safeEq(auth, CHAT_PASSWORD));
      if (!ok) return json(res, 401, { error: { message: 'unauthorized', type: 'invalid_request_error' } });
      if (!agent || agent.readyState !== 1)
        return json(res, 503, { error: { message: 'Colab model offline — start the notebook + relay cell', type: 'server_error' } });
      const rawBody = (await readBody(req, 24 * 1024 * 1024)).toString();
      const payload = JSON.parse((url.pathname.startsWith('/v1e/') ? Buffer.from(rawBody.trim(), 'base64').toString() : rawBody) || '{}');
      if (!Array.isArray(payload.messages) || !payload.messages.length)
        return json(res, 400, { error: { message: 'messages[] required', type: 'invalid_request_error' } });
      const stream = url.pathname === '/api/chat' ? true : payload.stream !== false;
      const body = Buffer.from(JSON.stringify({
        ...payload, stream,
        stream_options: stream ? { include_usage: true, ...(payload.stream_options || {}) } : payload.stream_options,
      }));
      forwardToAgent(req, res, '/v1/chat/completions', 'llama', body);
      return;
    }
    json(res, 404, { error: 'not found' });
  } catch (e) {
    if (!res.headersSent) json(res, 400, { error: String(e.message || e) });
    else if (!res.writableEnded) res.end();
  }
});

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/agent' || !safeEq(url.searchParams.get('token'), RELAY_TOKEN)) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n'); socket.destroy(); return;
  }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});

wss.on('connection', ws => {
  if (agent && agent !== ws) { try { agent.close(4000, 'replaced'); } catch {} }
  agent = ws; agentSince = new Date().toISOString();
  console.log('agent connected', agentSince);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', data => {
    let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
    const p = pending.get(msg.id); if (!p) return;
    const { res } = p;
    if (msg.type === 'head' && !p.headed) {
      p.headed = true;
      const headers = {};
      for (const [k, v] of Object.entries(msg.headers || {})) {
        if (!['content-length', 'transfer-encoding', 'connection'].includes(k.toLowerCase())) headers[k] = v;
      }
      if (!headers['Content-Type'] && !headers['content-type']) headers['Content-Type'] = 'text/event-stream';
      headers['Cache-Control'] = 'no-cache';
      res.writeHead(msg.status || 200, headers);
    } else if (msg.type === 'chunk') {
      if (!p.headed) { p.headed = true; res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' }); }
      res.write(Buffer.from(msg.data_b64 || '', 'base64'));
    } else if (msg.type === 'end' || msg.type === 'error') {
      pending.delete(msg.id); clearTimeout(p.timer);
      if (!p.headed && msg.type === 'error') json(res, 502, { error: msg.message || 'agent error' });
      else if (!res.writableEnded) res.end();
    }
  });
  ws.on('close', () => {
    if (agent === ws) { agent = null; agentSince = null; console.log('agent disconnected'); }
    for (const [id, p] of pending) {
      pending.delete(id); clearTimeout(p.timer);
      if (!p.headed) json(p.res, 502, { error: 'agent disconnected' });
      else if (!p.res.writableEnded) p.res.end();
    }
  });
});

setInterval(() => { // heartbeat: drop dead agent sockets
  if (agent) {
    if (!agent.isAlive) { try { agent.terminate(); } catch {} }
    else { agent.isAlive = false; try { agent.ping(); } catch {} }
  }
}, 30000);

server.listen(PORT, () => console.log('qwen-relay listening on', PORT));
