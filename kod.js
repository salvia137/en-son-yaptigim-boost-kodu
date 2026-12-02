import http2 from 'http2';
import fs from 'fs';
import WebSocket from 'ws';

// --- AYARLAR ---
const LISTENER_TOKEN = '';
const PATCHER_TOKEN = '';
const CLAIM_GUILD_ID = '1576938540267216896';        // Vanity URL'nin çekileceği sunucu ID'si
const session = '22';                 // İstek sayısı (ör: "200", boşsa 2)
// ---------------

const HOST = 'canary.discord.com';
const REQUEST_COUNT = Math.max(1, parseInt(session, 10) || 2);
const STEP_MS = 15;
const IDENTIFY_PAYLOAD = JSON.stringify({
    op: 2,
    d: {
        token: LISTENER_TOKEN,
        intents: 1,
        properties: { os: 'Windows', browser: 'Chrome' }
    }
});
const HEARTBEAT_PAYLOAD = '{"op":1,"d":null}';

let mfa = '';
function loadMfa() {
    try {
        mfa = fs.readFileSync('mfa.txt', 'utf8').trim();
    } catch {
        mfa = '';
    }
}
loadMfa();
console.log('mfa ok');

fs.watch('mfa.txt', (eventType) => {
    if (eventType === 'change') {
        loadMfa();
        console.log('mfa ok');
    }
});

const guildState = new Map(); // guildId -> { code, boosts, body, byteLength, busy }

function buildPayloadCache(code) {
    if (!code) return { body: '', byteLength: 0 };
    const body = JSON.stringify({ code });
    return { body, byteLength: Buffer.byteLength(body) };
}

const h2Client = http2.connect(`https://${HOST}`, {
    settings: { enablePush: false }
});

h2Client.on('error', (err) => {
    console.log({ h2Error: err.message });
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nowMs = () => Number(process.hrtime.bigint() / 1000000n);
const diffMs = (startNs) => Number((process.hrtime.bigint() - startNs) / 1000000n);

function logParsed(raw, fallbackStatus, meta = {}) {
    try {
        console.log({ ...meta, response: JSON.parse(raw) });
    } catch {
        console.log({ ...meta, status: fallbackStatus, raw });
    }
}

function sendViaHttp2(targetGuildId, cached, meta = {}) {
    return new Promise((resolve) => {
        const reqStartNs = process.hrtime.bigint();
        const headers = {
            ':method': 'PATCH',
            ':path': `/api/v10/guilds/${targetGuildId}/vanity-url`,
            ':authority': HOST,
            ':scheme': 'https',
            'authorization': PATCHER_TOKEN,
            'content-type': 'application/json',
            'content-length': cached.byteLength
        };
        if (mfa) headers['x-discord-mfa-authorization'] = mfa;

        const req = h2Client.request(headers);
        let raw = '';
        let status = 0;

        req.setEncoding('utf8');
        req.on('response', (resHeaders) => {
            status = resHeaders[':status'] || 0;
        });
        req.on('data', (chunk) => {
            raw += chunk;
        });
        req.on('end', () => {
            logParsed(raw, status, {
                ...meta,
                rttMs: diffMs(reqStartNs)
            });
            resolve();
        });
        req.on('error', (err) => {
            console.log({
                ...meta,
                rttMs: diffMs(reqStartNs),
                h2ReqError: err.message
            });
            resolve();
        });

        req.end(cached.body);
    });
}

async function handleBoostDrop(sourceGuildId) {
    const state = guildState.get(sourceGuildId);
    const targetGuildId = CLAIM_GUILD_ID || sourceGuildId;
    if (!state || state.busy || !targetGuildId || !state.body) return;

    state.busy = true;
    const triggerStartNs = process.hrtime.bigint();
    const triggerAtMs = nowMs();

    try {
        for (let i = 0; i < REQUEST_COUNT; i++) {
            const delayMs = i * STEP_MS;
            if (i > 0) {
                await sleep(delayMs);
            }
            await sendViaHttp2(targetGuildId, state, {
                step: i + 1,
                delayMs,
                elapsedMs: diffMs(triggerStartNs),
                triggerAtMs
            });
        }
    } finally {
        setTimeout(() => {
            const current = guildState.get(sourceGuildId);
            if (current) current.busy = false;
        }, 500);
    }
}

function trackGuildPayload(d) {
    if (!d || typeof d !== 'object') return;
    const guildId = d.id ? String(d.id) : (d.guild_id ? String(d.guild_id) : '');
    if (!guildId) return;

    const prev = guildState.get(guildId) || {
        code: '',
        boosts: 0,
        body: '',
        byteLength: 0,
        busy: false
    };

    const nextCode = (typeof d.vanity_url_code === 'string' && d.vanity_url_code.length > 0)
        ? d.vanity_url_code
        : prev.code;

    const cached = nextCode !== prev.code
        ? buildPayloadCache(nextCode)
        : { body: prev.body, byteLength: prev.byteLength };

    const prevBoosts = prev.boosts;
    const nextBoosts = typeof d.premium_subscription_count === 'number'
        ? d.premium_subscription_count
        : prevBoosts;

    guildState.set(guildId, {
        code: nextCode,
        boosts: nextBoosts,
        body: cached.body,
        byteLength: cached.byteLength,
        busy: prev.busy
    });

    if (prevBoosts >= 14 && nextBoosts < 14) {
        handleBoostDrop(guildId);
    }
}

function connectGateway() {
    const ws = new WebSocket('wss://gateway.discord.gg/?v=10&encoding=json', {
        skipUTF8Validation: true,
        perMessageDeflate: false
    });
    let heartbeat;

    ws.on('open', () => {
        if (ws._socket) {
            ws._socket.setNoDelay(true);
            ws._socket.setTimeout(0);
        }
    });

    ws.on('message', (data) => {
        let msg;
        try {
            msg = JSON.parse(data.toString());
        } catch {
            return;
        }

        if (msg.op === 10 && msg.d?.heartbeat_interval) {
            ws.send(IDENTIFY_PAYLOAD);
            clearInterval(heartbeat);
            heartbeat = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(HEARTBEAT_PAYLOAD);
                }
            }, msg.d.heartbeat_interval);
        } else if (msg.op === 7) {
            ws.close();
        } else if (msg.t === 'READY') {
            const guilds = msg.d?.guilds || [];
            guildState.clear();
            for (const g of guilds) {
                const code = g.vanity_url_code || '';
                const cached = buildPayloadCache(code);
                guildState.set(String(g.id), {
                    code,
                    boosts: Number(g.premium_subscription_count ?? 0),
                    body: cached.body,
                    byteLength: cached.byteLength,
                    busy: false
                });
            }
            console.log(`ready ${guilds.length}`);
        } else if (msg.d) {
            if (Array.isArray(msg.d.guilds)) {
                for (const g of msg.d.guilds) trackGuildPayload(g);
            } else {
                trackGuildPayload(msg.d);
            }
        }
    });

    ws.on('close', (code, reason) => {
        clearInterval(heartbeat);
        console.log({ wsClose: code, reason: reason?.toString() || '' });
        setTimeout(connectGateway, 1000);
    });

    ws.on('error', (err) => {
        console.log({ wsError: err.message });
    });
}

connectGateway();
