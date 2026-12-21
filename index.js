import express from 'express';
import makeWASocket, {
    DisconnectReason,
    Browsers,
    fetchLatestBaileysVersion,
    jidNormalizedUser,
    useMultiFileAuthState
} from '@whiskeysockets/baileys';

import P from 'pino';
import QRCode from 'qrcode';
import fs from 'fs/promises';
import path from 'path';

const app = express();

const HOST = '68.168.30.100';
const PORT = 99504;
const HOST_URL = `http://${HOST}:${PORT}`;

const AUTH_DIR = path.join(process.cwd(), 'auth_info');
const MESSAGES_FILE = path.join(process.cwd(), 'sent_messages.json');
const MAX_SENT_MESSAGES = 500;

app.use(express.json({ limit: '5mb' }));
app.use(express.urlencoded({ extended: true }));

const logger = P({ level: 'error' });

const state = {
    ready: false,
    connecting: false,
    authenticated: false,
    qr: null,
    qrImage: null,
    lastError: null,
    lastConnected: null,
    lastDisconnected: null,
    sendQueue: 0
};

let client = null;
let authState = null;
let saveCreds = null;
let reconnectTimer = null;
let reconnectAttempts = 0;
let connectionGeneration = 0;
let shutdownFlag = false;
let sendQueue = Promise.resolve();
let sentMessages = [];

function safeMessageId(message) {
    return message?.key?.id || null;
}

function getErrorDetails(error) {
    return {
        message: error?.message || String(error),
        name: error?.name || 'Error',
        code: error?.code || null,
        status: error?.output?.statusCode ||
            error?.status ||
            error?.response?.status ||
            null,
        data: error?.data || null,
        output: error?.output || null,
        stack: error?.stack || null
    };
}

async function loadSentMessages() {
    try {
        const raw = await fs.readFile(MESSAGES_FILE, 'utf8');
        const parsed = JSON.parse(raw);
        if (Array.isArray(parsed)) {
            sentMessages = parsed.slice(0, MAX_SENT_MESSAGES);
        }
    } catch (_) {
        sentMessages = [];
    }
}

async function persistSentMessages() {
    try {
        await fs.writeFile(
            MESSAGES_FILE,
            JSON.stringify(sentMessages, null, 2),
            'utf8'
        );
    } catch (error) {
        console.error('Persist messages error:', error);
    }
}

async function recordSentMessage(entry) {
    try {
        sentMessages.unshift(entry);
        if (sentMessages.length > MAX_SENT_MESSAGES) {
            sentMessages.length = MAX_SENT_MESSAGES;
        }
        await persistSentMessages();
    } catch (error) {
        console.error('Record message error:', error);
    }
}

async function waitUntilReady(timeout = 60000) {
    if (state.ready && client) return true;
    const started = Date.now();
    while (Date.now() - started < timeout) {
        if (state.ready && client) return true;
        if (shutdownFlag) return false;
        await new Promise(resolve => setTimeout(resolve, 300));
    }
    return false;
}

function enqueueSend(callback) {
    state.sendQueue++;
    const task = sendQueue.then(async () => {
        try {
            if (!state.ready || !client) {
                throw new Error('WhatsApp client is not ready');
            }
            return await callback();
        } finally {
            state.sendQueue--;
        }
    });
    sendQueue = task.catch(() => {});
    return task;
}

async function initializeAuth() {
    await fs.mkdir(AUTH_DIR, { recursive: true });
    const result = await useMultiFileAuthState(AUTH_DIR);
    authState = result.state;
    saveCreds = result.saveCreds;
    console.log('WhatsApp authentication initialized');
    console.log('Auth directory:', AUTH_DIR);
    console.log('Registered:', !!authState.creds.registered);
}

async function sendText(phone, message) {
    if (!client || !state.ready) {
        throw new Error('WhatsApp client is not ready');
    }
    phone = String(phone).replace(/\D/g, '');
    if (!phone || phone.length < 8 || phone.length > 15) {
        throw new Error('Invalid phone number');
    }
    if (!message || !String(message).trim()) {
        throw new Error('Message cannot be empty');
    }
    const trimmedMessage = String(message).trim();
    try {
        const contacts = await client.onWhatsApp(phone);
        const contact = contacts?.find(item => item.exists && item.jid);
        if (!contact) {
            throw new Error(`Recipient is not registered on WhatsApp: ${phone}`);
        }
        const jid = jidNormalizedUser(contact.jid);
        const result = await client.sendMessage(
            jid,
            { text: trimmedMessage },
            { linkPreview: false }
        );
        await recordSentMessage({
            id: result?.key?.id || null,
            phone,
            message: trimmedMessage,
            status: 'sent',
            timestamp: new Date().toISOString(),
            chatId: jid
        });
        return result;
    } catch (error) {
        state.lastError = error.message;
        await recordSentMessage({
            id: null,
            phone,
            message: trimmedMessage,
            status: 'failed',
            error: error.message,
            timestamp: new Date().toISOString(),
            chatId: null
        });
        throw error;
    }
}

function scheduleReconnect() {
    if (reconnectTimer || shutdownFlag) return;
    const delay = Math.min(3000 * Math.pow(2, reconnectAttempts), 60000);
    reconnectAttempts++;
    console.log(`Reconnecting in ${delay / 1000} seconds`);
    reconnectTimer = setTimeout(async () => {
        reconnectTimer = null;
        if (shutdownFlag) return;
        try {
            await connectToWhatsApp();
        } catch (error) {
            state.lastError = error.message;
            console.error('Reconnect error:', error);
            scheduleReconnect();
        }
    }, delay);
}

async function connectToWhatsApp() {
    if (shutdownFlag) return;
    if (state.connecting || (state.ready && client)) return;
    state.connecting = true;
    state.lastError = null;
    const generation = ++connectionGeneration;
    try {
        if (!authState) {
            await initializeAuth();
        }
        let version;
        try {
            const result = await fetchLatestBaileysVersion();
            version = result.version;
            console.log(`Using WhatsApp version ${version.join('.')}, latest: ${result.isLatest}`);
        } catch (error) {
            console.warn('Could not fetch WhatsApp version:', error.message);
        }
        const socket = makeWASocket({
            version,
            auth: authState,
            logger,
            browser: Browsers.ubuntu('Chrome'),
            markOnlineOnConnect: false,
            syncFullHistory: false,
            shouldSyncHistoryMessage: () => false,
            generateHighQualityLinkPreview: false,
            defaultQueryTimeoutMs: 60000,
            connectTimeoutMs: 60000,
            keepAliveIntervalMs: 25000
        });
        client = socket;
        socket.ev.on('creds.update', async () => {
            if (generation !== connectionGeneration) return;
            try {
                await saveCreds();
            } catch (error) {
                state.lastError = error.message;
                console.error('Credentials save error:', error);
            }
        });
        socket.ev.on('connection.update', async update => {
            if (generation !== connectionGeneration) return;
            const { connection, qr, lastDisconnect } = update;
            if (qr) {
                state.qr = qr;
                try {
                    state.qrImage = await QRCode.toDataURL(qr);
                } catch (error) {
                    state.lastError = error.message;
                    console.error('QR error:', error);
                }
            }
            if (connection === 'connecting') {
                state.connecting = true;
                state.ready = false;
            }
            if (connection === 'open') {
                state.ready = true;
                state.connecting = false;
                state.authenticated = true;
                state.qr = null;
                state.qrImage = null;
                state.lastError = null;
                state.lastConnected = new Date().toISOString();
                reconnectAttempts = 0;
                console.log('WhatsApp connected successfully');
                console.log('Account:', socket.user?.id);
                try {
                    await saveCreds();
                } catch (error) {
                    console.error('Save credentials error:', error);
                }
            }
            if (connection === 'close') {
                const reason = lastDisconnect?.error?.output?.statusCode;
                const errorMsg = lastDisconnect?.error?.message || 'Connection closed';
                state.ready = false;
                state.connecting = false;
                state.lastDisconnected = new Date().toISOString();
                state.lastError = `${errorMsg} (code ${reason ?? 'unknown'})`;
                if (client === socket) {
                    client = null;
                }
                console.log(`WhatsApp disconnected: ${errorMsg} (code ${reason ?? 'unknown'})`);
                if (reason === DisconnectReason.loggedOut || reason === 401) {
                    state.authenticated = false;
                    console.error('WhatsApp logged out. Manual QR login required.');
                    return;
                }
                if (reason === DisconnectReason.badSession) {
                    state.authenticated = false;
                    console.error('Bad session. Check auth_info files.');
                    return;
                }
                if (reason === DisconnectReason.connectionReplaced) {
                    state.lastError = 'Connection replaced by another WhatsApp session';
                    console.error(state.lastError);
                    return;
                }
                if (reason === DisconnectReason.restartRequired) {
                    console.log('Restart required');
                    if (!shutdownFlag) {
                        setTimeout(() => {
                            if (shutdownFlag) return;
                            connectToWhatsApp().catch(error => {
                                console.error('Restart error:', error);
                                scheduleReconnect();
                            });
                        }, 100);
                    }
                    return;
                }
                state.authenticated = false;
                if (!shutdownFlag) {
                    scheduleReconnect();
                }
            }
        });
    } catch (error) {
        state.ready = false;
        state.connecting = false;
        state.lastError = error.message;
        console.error('WhatsApp connection error:', error);
        if (generation === connectionGeneration) {
            client = null;
        }
        scheduleReconnect();
    }
}

app.get('/', (_req, res) => {
    res.type('html').send(`<!DOCTYPE html>
<html lang="en" dir="ltr">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>EasyOrder WhatsApp</title>
<style>
*{box-sizing:border-box}
body{
  margin:0;
  background:#0b1120;
  color:#f8fafc;
  font-family:'Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'Helvetica Neue',Arial,sans-serif;
  font-size:14px;
  line-height:1.6;
  -webkit-font-smoothing:antialiased;
  -moz-osx-font-smoothing:grayscale;
}
.container{width:min(1040px,94%);margin:0 auto;padding:36px 0 60px}
.header{
  display:flex;
  justify-content:space-between;
  align-items:center;
  gap:20px;
  flex-wrap:wrap;
  margin-bottom:28px;
  padding-bottom:24px;
  border-bottom:1px solid #1e293b;
}
.brand-block{display:flex;flex-direction:column;gap:4px}
.brand{
  font-size:26px;
  font-weight:800;
  letter-spacing:-0.5px;
  color:#ff7138;
  line-height:1.2;
}
.subtitle{
  color:#94a3b8;
  font-size:13px;
  font-weight:400;
  line-height:1.4;
}
.header-actions{
  display:flex;
  align-items:center;
  gap:12px;
  flex-wrap:wrap;
}
.endpoint{
  color:#94a3b8;
  font-size:12px;
  font-family:'SF Mono',Monaco,Consolas,monospace;
  background:#0f172a;
  padding:7px 14px;
  border-radius:8px;
  border:1px solid #1e293b;
  direction:ltr;
}
.messages-btn{
  background:#ff7138;
  color:#fff;
  border:none;
  border-radius:10px;
  padding:10px 18px;
  font-size:13px;
  font-weight:600;
  font-family:inherit;
  cursor:pointer;
  display:inline-flex;
  align-items:center;
  gap:8px;
  transition:background .15s ease,transform .1s ease;
}
.messages-btn:hover{background:#ff8148}
.messages-btn:active{transform:scale(.97)}
.messages-btn .badge{
  background:rgba(255,255,255,.25);
  padding:2px 8px;
  border-radius:20px;
  font-size:11px;
  font-weight:700;
  min-width:22px;
  text-align:center;
  line-height:1.4;
}
.grid{
  display:grid;
  grid-template-columns:repeat(3,1fr);
  gap:18px;
}
.card{
  background:#151e30;
  border:1px solid #253249;
  border-radius:16px;
  padding:24px;
  transition:border-color .15s ease;
}
.card:hover{border-color:#334155}
.status-card{grid-column:span 3}
.qr-card{grid-column:span 2;text-align:center;min-height:380px}
.info-card{grid-column:span 1}
.messages-card{grid-column:span 3}
.dot{
  display:inline-block;
  width:12px;
  height:12px;
  border-radius:50%;
  background:#64748b;
  margin-right:10px;
  vertical-align:middle;
  transition:background .2s ease,box-shadow .2s ease;
}
.online{background:#22c55e;box-shadow:0 0 0 4px rgba(34,197,94,.15)}
.waiting{background:#f59e0b;box-shadow:0 0 0 4px rgba(245,158,11,.15)}
.error{background:#ef4444;box-shadow:0 0 0 4px rgba(239,68,68,.15)}
.status-title{
  color:#94a3b8;
  font-size:11px;
  font-weight:700;
  text-transform:uppercase;
  letter-spacing:.8px;
  margin-bottom:16px;
}
.status-value{
  font-size:24px;
  font-weight:700;
  line-height:1.3;
}
.qr-box{
  background:#fff;
  width:260px;
  height:260px;
  margin:24px auto;
  border-radius:14px;
  padding:12px;
  display:flex;
  align-items:center;
  justify-content:center;
  color:#0b1120;
  font-weight:600;
  font-size:13px;
}
.qr-box img{width:100%;height:100%;object-fit:contain;border-radius:8px}
.info-row{
  display:flex;
  justify-content:space-between;
  align-items:center;
  gap:12px;
  padding:11px 0;
  border-bottom:1px solid #1e293b;
  font-size:13px;
}
.info-row:last-child{border-bottom:none}
.info-row .label{color:#94a3b8}
.info-row .value{
  color:#f1f5f9;
  font-weight:600;
  overflow-wrap:anywhere;
  text-align:right;
  direction:ltr;
  font-size:12px;
}
.error-box{
  direction:ltr;
  text-align:left;
  color:#fecaca;
  background:#451a22;
  border:1px solid #7f1d1d;
  padding:14px 16px;
  border-radius:10px;
  overflow-wrap:anywhere;
  font-size:12px;
  font-family:'SF Mono',Monaco,Consolas,monospace;
  white-space:pre-wrap;
  line-height:1.6;
}
.error-box.empty{
  color:#64748b;
  background:#0f172a;
  border-color:#1e293b;
  font-family:inherit;
  text-align:center;
  font-size:13px;
}
.messages-head{
  display:flex;
  justify-content:space-between;
  align-items:center;
  gap:12px;
  margin-bottom:18px;
}
.messages-head .status-title{margin-bottom:0}
.clear-btn{
  background:#7f1d1d;
  color:#fecaca;
  border:1px solid #991b1b;
  border-radius:8px;
  padding:7px 14px;
  font-size:12px;
  font-weight:600;
  cursor:pointer;
  font-family:inherit;
  transition:background .15s ease;
}
.clear-btn:hover{background:#991b1b}
.messages-list{
  display:flex;
  flex-direction:column;
  gap:12px;
  max-height:600px;
  overflow-y:auto;
  padding-right:4px;
}
.messages-list::-webkit-scrollbar{width:8px}
.messages-list::-webkit-scrollbar-track{background:#0f172a;border-radius:4px}
.messages-list::-webkit-scrollbar-thumb{background:#334155;border-radius:4px}
.messages-list::-webkit-scrollbar-thumb:hover{background:#475569}
.message-item{
  background:#0f172a;
  border:1px solid #1e293b;
  border-radius:12px;
  padding:16px;
  display:flex;
  gap:14px;
  align-items:flex-start;
  transition:border-color .15s ease;
}
.message-item:hover{border-color:#334155}
.message-badge{
  padding:5px 10px;
  border-radius:8px;
  font-size:10px;
  font-weight:700;
  text-transform:uppercase;
  letter-spacing:.5px;
  white-space:nowrap;
  flex-shrink:0;
}
.badge-sent{background:#14532d;color:#86efac}
.badge-failed{background:#7f1d1d;color:#fecaca}
.message-body{flex:1;min-width:0}
.message-phone{
  font-weight:700;
  color:#ff7138;
  font-size:14px;
  direction:ltr;
  text-align:left;
  font-family:'SF Mono',Monaco,Consolas,monospace;
  line-height:1.4;
}
.message-text{
  color:#cbd5e1;
  font-size:13px;
  margin-top:8px;
  white-space:pre-wrap;
  overflow-wrap:anywhere;
  line-height:1.5;
}
.message-error{
  color:#fecaca;
  font-size:11px;
  margin-top:10px;
  background:#451a22;
  border:1px solid #7f1d1d;
  padding:8px 12px;
  border-radius:6px;
  direction:ltr;
  text-align:left;
  overflow-wrap:anywhere;
  white-space:pre-wrap;
  font-family:'SF Mono',Monaco,Consolas,monospace;
  line-height:1.5;
}
.message-time{
  color:#64748b;
  font-size:11px;
  direction:ltr;
  text-align:left;
  white-space:nowrap;
  flex-shrink:0;
  font-family:'SF Mono',Monaco,Consolas,monospace;
  line-height:1.4;
  padding-top:4px;
}
.messages-empty{
  text-align:center;
  color:#64748b;
  padding:40px 20px;
  font-size:13px;
}
@media(max-width:768px){
  .container{padding:24px 0 40px}
  .grid{grid-template-columns:1fr}
  .status-card,.qr-card,.info-card,.messages-card{grid-column:span 1}
  .qr-box{width:220px;height:220px}
  .message-item{flex-wrap:wrap}
  .header{flex-direction:column;align-items:flex-start}
  .brand{font-size:22px}
}
</style>
</head>
<body>
<div class="container">
<header class="header">
  <div class="brand-block">
    <div class="brand">EasyOrder WhatsApp</div>
    <div class="subtitle">Connection &amp; Session Dashboard</div>
  </div>
  <div class="header-actions">
    <span class="endpoint">http://${HOST}:${PORT}</span>
    <button class="messages-btn" id="toggleMessages">
      <span id="toggleBtnText">Show Messages</span>
      <span class="badge" id="msgBadge">0</span>
    </button>
  </div>
</header>
<main class="grid">
  <section class="card status-card">
    <div class="status-title">Connection Status</div>
    <div class="status-value">
      <span class="dot" id="dot"></span>
      <span id="status">Checking...</span>
    </div>
  </section>
  <section class="card qr-card">
    <div class="status-title">QR Code — Link WhatsApp</div>
    <div class="qr-box" id="qr">Waiting...</div>
    <div class="subtitle" id="qrText"></div>
  </section>
  <section class="card info-card">
    <div class="status-title">Session Info</div>
    <div class="info-row"><span class="label">Authenticated</span><span class="value" id="auth">-</span></div>
    <div class="info-row"><span class="label">Connecting</span><span class="value" id="connecting">-</span></div>
    <div class="info-row"><span class="label">Send Queue</span><span class="value" id="queue">0</span></div>
    <div class="info-row"><span class="label">Messages Sent</span><span class="value" id="messagesCount">0</span></div>
    <div class="info-row"><span class="label">Last Connected</span><span class="value" id="connected">-</span></div>
    <div class="info-row"><span class="label">Last Disconnected</span><span class="value" id="disconnected">-</span></div>
  </section>
  <section class="card" style="grid-column:span 3">
    <div class="status-title">Last Error</div>
    <div class="error-box empty" id="error">No errors</div>
  </section>
  <section class="card messages-card" id="messagesCard" style="display:none">
    <div class="messages-head">
      <div class="status-title">Sent Messages History</div>
      <button class="clear-btn" id="clearMessages">Clear History</button>
    </div>
    <div class="messages-list" id="messages"></div>
  </section>
</main>
</div>
<script>
var lastQr = null;
var lastMessageCount = -1;
var currentMessagesCount = 0;
var messagesVisible = false;

function escapeHtml(text){
  var div = document.createElement('div');
  div.textContent = String(text);
  return div.innerHTML;
}

function formatTime(iso){
  try {
    var d = new Date(iso);
    var pad = function(n){ return String(n).padStart(2, '0'); };
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) +
      ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  } catch (_) {
    return iso || '-';
  }
}

async function loadMessages(){
  try {
    var response = await fetch('/messages', { cache: 'no-store' });
    var data = await response.json();
    var container = document.getElementById('messages');
    if (!container) return;
    if (!data.messages || data.messages.length === 0) {
      container.innerHTML = '<div class="messages-empty">No messages sent yet</div>';
      return;
    }
    var html = data.messages.map(function(m){
      var badge = m.status === 'sent'
        ? '<span class="message-badge badge-sent">Sent</span>'
        : '<span class="message-badge badge-failed">Failed</span>';
      var errorHtml = m.error
        ? '<div class="message-error">' + escapeHtml(m.error) + '</div>'
        : '';
      var full = m.message || '';
      var preview = full.length > 200 ? full.slice(0, 200) + '...' : full;
      return '<div class="message-item">' +
        badge +
        '<div class="message-body">' +
          '<div class="message-phone">' + escapeHtml(m.phone) + '</div>' +
          '<div class="message-text">' + escapeHtml(preview) + '</div>' +
          errorHtml +
        '</div>' +
        '<div class="message-time">' + formatTime(m.timestamp) + '</div>' +
      '</div>';
    }).join('');
    container.innerHTML = html;
  } catch (error) {
    console.error('Messages load error:', error);
  }
}

async function refresh(){
  try {
    var response = await fetch('/qr', { cache: 'no-store' });
    var data = await response.json();
    var dot = document.getElementById('dot');
    var status = document.getElementById('status');
    dot.className = 'dot';
    if (data.ready) {
      dot.classList.add('online');
      status.textContent = 'Connected — Ready to send';
    } else if (data.connecting) {
      dot.classList.add('waiting');
      status.textContent = 'Connecting...';
    } else {
      dot.classList.add('error');
      status.textContent = 'Disconnected';
    }
    document.getElementById('auth').textContent = data.authenticated ? 'Yes' : 'No';
    document.getElementById('connecting').textContent = data.connecting ? 'Yes' : 'No';
    document.getElementById('queue').textContent = data.sendQueue;
    document.getElementById('connected').textContent = data.lastConnected || '-';
    document.getElementById('disconnected').textContent = data.lastDisconnected || '-';
    currentMessagesCount = data.messagesCount || 0;
    document.getElementById('messagesCount').textContent = currentMessagesCount;
    document.getElementById('msgBadge').textContent = currentMessagesCount;
    var errorEl = document.getElementById('error');
    if (data.lastError) {
      errorEl.textContent = data.lastError;
      errorEl.classList.remove('empty');
    } else {
      errorEl.textContent = 'No errors';
      errorEl.classList.add('empty');
    }
    var box = document.getElementById('qr');
    if (data.ready) {
      box.textContent = 'Connected successfully ✓';
      document.getElementById('qrText').textContent = 'WhatsApp is ready';
      lastQr = null;
    } else if (data.qr) {
      if (lastQr !== data.qr) {
        var img = document.createElement('img');
        img.src = data.qr;
        img.alt = 'WhatsApp QR';
        box.replaceChildren(img);
        lastQr = data.qr;
      }
      document.getElementById('qrText').textContent = 'Scan the code with WhatsApp';
    } else {
      box.textContent = 'Waiting for QR...';
      lastQr = null;
    }
    if (messagesVisible && currentMessagesCount !== lastMessageCount) {
      lastMessageCount = currentMessagesCount;
      await loadMessages();
    }
  } catch (error) {
    document.getElementById('status').textContent = 'Failed to fetch status';
    var errorEl = document.getElementById('error');
    errorEl.textContent = error.message;
    errorEl.classList.remove('empty');
  }
}

document.getElementById('toggleMessages').addEventListener('click', async function(){
  messagesVisible = !messagesVisible;
  var card = document.getElementById('messagesCard');
  var btnText = document.getElementById('toggleBtnText');
  if (messagesVisible) {
    card.style.display = 'block';
    btnText.textContent = 'Hide Messages';
    lastMessageCount = currentMessagesCount;
    await loadMessages();
    card.scrollIntoView({ behavior: 'smooth', block: 'start' });
  } else {
    card.style.display = 'none';
    btnText.textContent = 'Show Messages';
  }
});

document.getElementById('clearMessages').addEventListener('click', async function(){
  if (!confirm('Clear all message history?')) return;
  try {
    await fetch('/messages', { method: 'DELETE' });
    lastMessageCount = 0;
    currentMessagesCount = 0;
    document.getElementById('messages').innerHTML = '<div class="messages-empty">No messages sent yet</div>';
    document.getElementById('msgBadge').textContent = '0';
    document.getElementById('messagesCount').textContent = '0';
  } catch (_) {}
});

refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>`);
});

app.get('/status', (_req, res) => {
    res.json({
        ok: true,
        ready: state.ready,
        connecting: state.connecting,
        authenticated: state.authenticated,
        qrRequired: !!state.qr,
        lastError: state.lastError,
        lastConnected: state.lastConnected,
        lastDisconnected: state.lastDisconnected,
        sendQueue: state.sendQueue,
        messagesCount: sentMessages.length
    });
});

app.get('/qr', async (_req, res) => {
    let sessionSaved = false;
    try {
        const files = await fs.readdir(AUTH_DIR);
        sessionSaved = files.length > 0;
    } catch (_) {}
    res.set('Cache-Control', 'no-store');
    res.json({
        ok: true,
        ready: state.ready,
        connecting: state.connecting,
        authenticated: state.authenticated,
        qr: state.qrImage,
        sessionSaved,
        lastError: state.lastError,
        lastConnected: state.lastConnected,
        lastDisconnected: state.lastDisconnected,
        sendQueue: state.sendQueue,
        messagesCount: sentMessages.length
    });
});

app.get('/messages', (_req, res) => {
    res.set('Cache-Control', 'no-store');
    res.json({
        ok: true,
        count: sentMessages.length,
        messages: sentMessages
    });
});

app.delete('/messages', async (_req, res) => {
    try {
        sentMessages = [];
        await persistSentMessages();
        res.json({
            ok: true,
            message: 'Message history cleared'
        });
    } catch (error) {
        res.status(500).json({
            ok: false,
            ...getErrorDetails(error)
        });
    }
});

app.post('/send', async (req, res) => {
    const ready = await waitUntilReady(60000);
    if (!ready) {
        return res.status(503).json({
            ok: false,
            error: 'not_ready'
        });
    }
    try {
        const phone = String(req.body?.phone || '').replace(/\D/g, '');
        const message = String(req.body?.message || '').trim();
        if (!phone || !message) {
            return res.status(400).json({
                ok: false,
                error: 'phone_and_message_required'
            });
        }
        let result;
        await enqueueSend(async () => {
            result = await sendText(phone, message);
        });
        return res.json({
            ok: true,
            message: 'Message sent successfully',
            messageId: safeMessageId(result),
            recipient: phone
        });
    } catch (error) {
        state.lastError = error.message;
        return res.status(500).json({
            ok: false,
            ...getErrorDetails(error)
        });
    }
});

app.post('/send-message', async (req, res) => {
    const ready = await waitUntilReady(60000);
    if (!ready) {
        return res.status(503).json({
            ok: false,
            error: 'not_ready',
            details: 'WhatsApp client is not ready'
        });
    }
    try {
        const { groups } = req.body;
        if (!Array.isArray(groups) || groups.length === 0) {
            return res.status(400).json({
                ok: false,
                error: 'invalid_request',
                details: 'groups must be a non-empty array'
            });
        }
        for (const group of groups) {
            if (
                !Array.isArray(group.phones) ||
                group.phones.length === 0 ||
                typeof group.message !== 'string' ||
                !group.message.trim()
            ) {
                return res.status(400).json({
                    ok: false,
                    error: 'invalid_group',
                    details: 'Each group must contain phones and a valid message'
                });
            }
            if (
                group.phones.some(phone =>
                    typeof phone !== 'string' ||
                    !/^\d{10,15}$/.test(phone)
                )
            ) {
                return res.status(400).json({
                    ok: false,
                    error: 'invalid_phone',
                    details: 'Phone numbers must contain 10 to 15 digits'
                });
            }
        }
        const results = [];
        for (const group of groups) {
            for (const phone of [...new Set(group.phones)]) {
                try {
                    let result;
                    await enqueueSend(async () => {
                        result = await sendText(
                            phone,
                            group.message.trim()
                        );
                    });
                    results.push({
                        phone,
                        ok: true,
                        messageId: safeMessageId(result),
                        chatId: result?.key?.remoteJid || null
                    });
                } catch (error) {
                    state.lastError = error.message;
                    results.push({
                        phone,
                        ok: false,
                        error: getErrorDetails(error)
                    });
                }
            }
        }
        const successful = results.filter(item => item.ok).length;
        const failed = results.length - successful;
        return res.status(failed === results.length ? 500 : 200).json({
            ok: failed === 0,
            message: 'Invoice sending process completed',
            summary: {
                total: results.length,
                successful,
                failed
            },
            results
        });
    } catch (error) {
        state.lastError = error.message;
        return res.status(500).json({
            ok: false,
            ...getErrorDetails(error)
        });
    }
});

app.get('/send-invoice', async (_req, res) => {
    const ready = await waitUntilReady(60000);
    if (!ready) {
        return res.status(503).json({
            ok: false,
            error: 'not_ready',
            details: 'WhatsApp client is not ready'
        });
    }
    try {
        const phone = '201063720595';
        const message = `
🧾 *EASYORDER*
*ORDER INVOICE*

━━━━━━━━━━━━━━━━━━━━

📋 *Invoice Information*

Invoice No: EO-20261101-001
Date: 01/11/2026

👤 Customer: Sample Customer
🍽️ Restaurant: Ibn Hamido Restaurant

━━━━━━━━━━━━━━━━━━━━

🛒 *ORDER DETAILS*

1. Grilled Fish Meal × 2
   300 EGP

2. Sayadiya Rice × 2
   80 EGP

3. Green Salad × 1
   30 EGP

━━━━━━━━━━━━━━━━━━━━

💰 *PAYMENT SUMMARY*

Subtotal: 410 EGP
Delivery Fee: 25 EGP

━━━━━━━━━━━━━━━━━━━━

💵 *TOTAL: 435 EGP*

━━━━━━━━━━━━━━━━━━━━

💳 Payment Method: Cash
📦 Order Status: Sample

━━━━━━━━━━━━━━━━━━━━

Thank you for choosing *EasyOrder* ❤️

EasyOrder.. Easier Ordering, Better Prices!

⚠️ This is a sample invoice and not an actual purchase.
        `.trim();
        let result;
        await enqueueSend(async () => {
            result = await sendText(phone, message);
        });
        return res.json({
            ok: true,
            message: 'Sample invoice sent successfully',
            messageId: safeMessageId(result),
            recipient: '01063720595',
            chatId: result?.key?.remoteJid || null
        });
    } catch (error) {
        state.lastError = error.message;
        return res.status(500).json({
            ok: false,
            ...getErrorDetails(error)
        });
    }
});

app.use((error, _req, res, _next) => {
    state.lastError = error.message;
    console.error('EXPRESS ERROR:', error);
    res.status(500).json({
        ok: false,
        ...getErrorDetails(error)
    });
});

let server = null;

async function start() {
    await loadSentMessages();
    server = app.listen(PORT, '0.0.0.0', () => {
        console.log(`EasyOrder WhatsApp running on port ${PORT}`);
        console.log(`Dashboard: ${HOST_URL}`);
        console.log(`Loaded ${sentMessages.length} stored messages`);
        connectToWhatsApp();
    });
}

async function shutdown() {
    console.log('Shutting down WhatsApp Bot');
    shutdownFlag = true;
    if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
    }
    state.ready = false;
    state.connecting = false;
    await sendQueue.catch(() => {});
    await persistSentMessages().catch(() => {});
    if (saveCreds) {
        try {
            await saveCreds();
        } catch (error) {
            console.error('Final save error:', error);
        }
    }
    if (client) {
        try {
            client.end(undefined);
        } catch (_) {}
        client = null;
    }
    if (server) {
        server.close(() => process.exit(0));
        setTimeout(() => process.exit(1), 10000).unref();
    } else {
        process.exit(0);
    }
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

process.on('unhandledRejection', error => {
    state.lastError = error?.message || String(error);
    console.error('Unhandled rejection:', error);
});

process.on('uncaughtException', error => {
    state.lastError = error.message;
    console.error('Uncaught exception:', error);
});

start();
