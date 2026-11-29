import express from 'express';
import fs from 'fs';
import path from 'path';

const MAX_MESSAGES_PER_ROOM = 500;
const HTTP_PRESENCE_TTL_MS = 12_000;
const DATA_DIR = path.join('/tmp', 'veil-data');
const DATA_FILE = path.join(DATA_DIR, 'vaults.json');
const VAPID_FILE = path.join(DATA_DIR, 'vapid.json');

function getRedisRestConfig() {
  const url = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '';
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';
  if (url && token) {
    return { url: url.replace(/\/+$/, ''), token };
  }
  return null;
}

class ServerlessVaultStore {
  constructor() {
    this.db = { rooms: {} };
    this.httpPresence = new Map();
    this.redis = getRedisRestConfig();
    this.vapidKeys = null;
    this.vapidInitPromise = null;
    this.webpushModule = null;
    this.loadLocalDatabase();
  }

  async getWebPush() {
    if (this.webpushModule) return this.webpushModule;
    try {
      const mod = await import('web-push');
      this.webpushModule = mod.default || mod;
      return this.webpushModule;
    } catch (err) {
      console.error('web-push load failed:', err);
      return null;
    }
  }

  ensureDataDir() {
    try {
      if (!fs.existsSync(DATA_DIR)) {
        fs.mkdirSync(DATA_DIR, { recursive: true });
      }
      return true;
    } catch {
      return false;
    }
  }

  loadLocalDatabase() {
    if (this.redis) return;
    try {
      if (fs.existsSync(DATA_FILE)) {
        const raw = fs.readFileSync(DATA_FILE, 'utf-8');
        const parsed = JSON.parse(raw);
        if (parsed && typeof parsed === 'object' && parsed.rooms) {
          this.db = parsed;
        }
      }
    } catch {
      this.db = { rooms: {} };
    }
  }

  flushLocalSave() {
    if (this.redis) return;
    try {
      if (!this.ensureDataDir()) return;
      const tempFile = `${DATA_FILE}.tmp`;
      fs.writeFileSync(tempFile, JSON.stringify(this.db), 'utf-8');
      fs.renameSync(tempFile, DATA_FILE);
    } catch {
      // Ignore read-only filesystem errors; in-memory store stays intact for warm lambda
    }
  }

  async redisCommand(args) {
    if (!this.redis) return null;
    const res = await fetch(this.redis.url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${this.redis.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(args),
    });
    if (!res.ok) {
      throw new Error(`KV store request failed (${res.status})`);
    }
    const json = await res.json();
    if (json.error) {
      throw new Error(json.error);
    }
    return json.result ?? null;
  }

  async ensureVapidReady() {
    if (this.vapidKeys) return this.vapidKeys;
    if (this.vapidInitPromise) return this.vapidInitPromise;

    this.vapidInitPromise = (async () => {
      const webpush = await this.getWebPush();
      const envPub = process.env.VAPID_PUBLIC_KEY;
      const envPriv = process.env.VAPID_PRIVATE_KEY;

      if (envPub && envPriv) {
        const keys = { publicKey: envPub, privateKey: envPriv };
        this.vapidKeys = keys;
        webpush?.setVapidDetails('mailto:alerts@veil.local', keys.publicKey, keys.privateKey);
        return keys;
      }

      if (this.redis) {
        try {
          const raw = await this.redisCommand(['GET', 'veil:vapid']);
          if (raw) {
            const parsed = JSON.parse(raw);
            if (parsed.publicKey && parsed.privateKey) {
              this.vapidKeys = parsed;
              webpush?.setVapidDetails(
                'mailto:alerts@veil.local',
                parsed.publicKey,
                parsed.privateKey
              );
              return parsed;
            }
          }
        } catch {
          // Fall through
        }
      } else {
        try {
          if (fs.existsSync(VAPID_FILE)) {
            const parsed = JSON.parse(fs.readFileSync(VAPID_FILE, 'utf-8'));
            if (parsed.publicKey && parsed.privateKey) {
              this.vapidKeys = parsed;
              webpush?.setVapidDetails(
                'mailto:alerts@veil.local',
                parsed.publicKey,
                parsed.privateKey
              );
              return parsed;
            }
          }
        } catch {
          // Fall through
        }
      }

      if (!webpush) {
        throw new Error('Web Push library unavailable.');
      }

      const generated = webpush.generateVAPIDKeys();
      this.vapidKeys = generated;
      webpush.setVapidDetails(
        'mailto:alerts@veil.local',
        generated.publicKey,
        generated.privateKey
      );

      if (this.redis) {
        try {
          await this.redisCommand(['SET', 'veil:vapid', JSON.stringify(generated)]);
        } catch {
          // Ignore
        }
      } else {
        try {
          if (this.ensureDataDir()) {
            fs.writeFileSync(VAPID_FILE, JSON.stringify(generated, null, 2), 'utf-8');
          }
        } catch {
          // Ignore
        }
      }
      return generated;
    })();

    return this.vapidInitPromise;
  }

  async getRoom(roomId) {
    if (this.redis) {
      const raw = await this.redisCommand(['GET', `veil:room:${roomId}`]);
      if (!raw) return null;
      return JSON.parse(raw);
    }
    this.loadLocalDatabase();
    return this.db.rooms[roomId] ?? null;
  }

  async saveRoom(room) {
    if (this.redis) {
      await this.redisCommand(['SET', `veil:room:${room.roomId}`, JSON.stringify(room)]);
      return;
    }
    this.db.rooms[room.roomId] = room;
    this.flushLocalSave();
  }

  pruneRoomExpiredMessages(room) {
    const now = Date.now();
    const expiredIds = [];
    const kept = [];
    for (const msg of room.messages) {
      if (msg.expiresAt !== null && msg.expiresAt <= now) {
        expiredIds.push(msg.id);
      } else {
        kept.push(msg);
      }
    }
    if (expiredIds.length > 0) {
      room.messages = kept;
    }
    return expiredIds;
  }

  async touchHttpPresence(roomId, clientId, isTyping) {
    const now = Date.now();
    if (this.redis) {
      const key = `veil:presence:${roomId}`;
      let map = {};
      try {
        const raw = await this.redisCommand(['GET', key]);
        if (raw) map = JSON.parse(raw);
      } catch {
        map = {};
      }
      map[clientId] = { lastSeen: now, isTyping };
      const cleaned = {};
      let activeCount = 0;
      let partnerOnline = false;
      let partnerTyping = false;

      for (const [cid, entry] of Object.entries(map)) {
        if (now - entry.lastSeen <= HTTP_PRESENCE_TTL_MS) {
          cleaned[cid] = entry;
          activeCount += 1;
          if (cid !== clientId) {
            partnerOnline = true;
            if (entry.isTyping) partnerTyping = true;
          }
        }
      }
      try {
        await this.redisCommand(['SET', key, JSON.stringify(cleaned), 'EX', '30']);
      } catch {
        // Ignore
      }
      return { activeCount: Math.max(1, activeCount), partnerOnline, partnerTyping };
    }

    let roomMap = this.httpPresence.get(roomId);
    if (!roomMap) {
      roomMap = new Map();
      this.httpPresence.set(roomId, roomMap);
    }
    roomMap.set(clientId, { lastSeen: now, isTyping });

    let activeCount = 0;
    let partnerOnline = false;
    let partnerTyping = false;
    for (const [cid, entry] of roomMap.entries()) {
      if (now - entry.lastSeen > HTTP_PRESENCE_TTL_MS) {
        roomMap.delete(cid);
        continue;
      }
      activeCount += 1;
      if (cid !== clientId) {
        partnerOnline = true;
        if (entry.isTyping) partnerTyping = true;
      }
    }
    return { activeCount: Math.max(1, activeCount), partnerOnline, partnerTyping };
  }

  hasHttpOnlinePartner(roomId, excludeClientId) {
    const roomMap = this.httpPresence.get(roomId);
    if (!roomMap) return false;
    const now = Date.now();
    for (const [cid, entry] of roomMap.entries()) {
      if (cid !== excludeClientId && now - entry.lastSeen <= HTTP_PRESENCE_TTL_MS) {
        return true;
      }
    }
    return false;
  }

  async sendHighPriorityPushToPartners(room, senderClientId) {
    const subs = room.pushSubscriptions;
    if (!subs || subs.length === 0) return;

    const webpush = await this.getWebPush();
    if (!webpush) return;
    await this.ensureVapidReady();

    const payload = JSON.stringify({
      title: 'Veil',
      body: 'New encrypted activity · Open & unlock to view',
      tag: 'veil-private-alert',
    });

    const staleEndpoints = new Set();
    await Promise.all(
      subs.map(async (entry) => {
        if (senderClientId && entry.clientId === senderClientId) return;
        try {
          await webpush.sendNotification(entry.subscription, payload, {
            urgency: 'high',
            TTL: 86400,
          });
        } catch (err) {
          if (err && (err.statusCode === 404 || err.statusCode === 410)) {
            staleEndpoints.add(entry.subscription.endpoint);
          }
        }
      })
    );

    if (staleEndpoints.size > 0 && room.pushSubscriptions) {
      room.pushSubscriptions = room.pushSubscriptions.filter(
        (s) => !staleEndpoints.has(s.subscription.endpoint)
      );
      await this.saveRoom(room);
    }
  }
}

const globalForVeil = globalThis;
const store = globalForVeil.__veilServerlessStore || new ServerlessVaultStore();
globalForVeil.__veilServerlessStore = store;

function normalizeVercelApiUrl(rawUrl) {
  const url = rawUrl || '/api';
  try {
    const parsed = new URL(url, 'http://localhost');
    const rewrittenPath = parsed.searchParams.get('__path');
    if (rewrittenPath !== null) {
      parsed.searchParams.delete('__path');
      const cleanSubPath = rewrittenPath.startsWith('/') ? rewrittenPath : `/${rewrittenPath}`;
      const qs = parsed.searchParams.toString();
      return `/api${cleanSubPath}${qs ? `?${qs}` : ''}`;
    }
    for (const prefix of ['/api/index.mjs', '/api/index']) {
      if (parsed.pathname.startsWith(prefix)) {
        const subPath = parsed.pathname.slice(prefix.length) || '/';
        const qs = parsed.searchParams.toString();
        return `/api${subPath.startsWith('/') ? subPath : `/${subPath}`}${qs ? `?${qs}` : ''}`;
      }
    }
    return url;
  } catch {
    return url;
  }
}

const app = express();
app.set('trust proxy', true);

app.use((req, _res, next) => {
  req.url = normalizeVercelApiUrl(req.url);
  next();
});

app.use(express.json({ limit: '25mb' }));

const asyncHandler = (fn) => (req, res, next) => {
  Promise.resolve(fn(req, res, next)).catch(next);
};

app.get('/api/health', (_req, res) => {
  res.json({ ok: true, storage: store.redis ? 'kv' : 'tmp' });
});

app.get('/api/device-info', (req, res) => {
  const forwarded = req.headers['x-forwarded-for'];
  const forwardedStr = Array.isArray(forwarded) ? forwarded[0] : forwarded;
  const rawIp =
    (forwardedStr ? forwardedStr.split(',')[0].trim() : null) ||
    (typeof req.headers['x-real-ip'] === 'string' ? req.headers['x-real-ip'] : null) ||
    req.ip ||
    req.socket?.remoteAddress ||
    'Unknown';
  const cleanIp = rawIp.replace(/^::ffff:/, '');

  const city =
    req.headers['x-vercel-ip-city'] ||
    req.headers['x-appengine-city'] ||
    req.headers['cf-ipcity'] ||
    null;
  const region =
    req.headers['x-vercel-ip-country-region'] || req.headers['x-appengine-region'] || null;
  const country =
    req.headers['x-vercel-ip-country'] ||
    req.headers['x-appengine-country'] ||
    req.headers['cf-ipcountry'] ||
    null;

  res.json({
    ip: cleanIp,
    city,
    region,
    country,
    userAgent: req.headers['user-agent'] || 'Unknown',
    serverTime: Date.now(),
  });
});

app.get(
  '/api/push/vapid-public-key',
  asyncHandler(async (_req, res) => {
    const keys = await store.ensureVapidReady();
    res.json({ publicKey: keys.publicKey });
  })
);

app.post(
  '/api/rooms/:roomId/push-subscribe',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    const { clientId, subscription } = req.body || {};
    if (!clientId || !subscription || !subscription.endpoint) {
      res.status(400).json({ error: 'Invalid push subscription.' });
      return;
    }

    if (!room.pushSubscriptions) room.pushSubscriptions = [];
    room.pushSubscriptions = room.pushSubscriptions.filter(
      (s) => s.subscription.endpoint !== subscription.endpoint && s.clientId !== clientId
    );
    room.pushSubscriptions.push({ clientId, subscription });
    await store.saveRoom(room);
    res.json({ ok: true });
  })
);

app.delete(
  '/api/rooms/:roomId/push-subscribe',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const clientId = req.header('x-client-id');
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    if (room.pushSubscriptions && clientId) {
      room.pushSubscriptions = room.pushSubscriptions.filter((s) => s.clientId !== clientId);
      await store.saveRoom(room);
    }
    res.json({ ok: true });
  })
);

app.post(
  '/api/rooms/join',
  asyncHandler(async (req, res) => {
    const { roomId, gateHash, mode } = req.body || {};
    if (
      !roomId ||
      !gateHash ||
      typeof roomId !== 'string' ||
      typeof gateHash !== 'string' ||
      !/^[a-f0-9]{64}$/.test(roomId) ||
      !/^[a-f0-9]{64}$/.test(gateHash)
    ) {
      res.status(400).json({ error: 'Invalid encrypted space identifier or passphrase hash.' });
      return;
    }

    const existing = await store.getRoom(roomId);
    if (!existing) {
      if (mode === 'join') {
        res.status(404).json({
          error: 'No private space found with that unique name. Switch to Create Space to start it.',
        });
        return;
      }
      const created = {
        roomId,
        gateHash,
        createdAt: Date.now(),
        messages: [],
        pushSubscriptions: [],
      };
      await store.saveRoom(created);
      res.json({ ok: true, isNew: true, messages: [] });
      return;
    }

    if (existing.gateHash !== gateHash) {
      if (mode === 'create') {
        res.status(409).json({
          code: 'SPACE_NAME_TAKEN',
          error:
            'This unique space name is already registered with a different passphrase. Choose a new unique name or switch to Join Partner.',
        });
        return;
      }
      res.status(403).json({
        error: 'Incorrect secret passphrase for this unique space name.',
      });
      return;
    }

    const expiredIds = store.pruneRoomExpiredMessages(existing);
    if (expiredIds.length > 0) {
      await store.saveRoom(existing);
    }
    res.json({ ok: true, isNew: false, messages: existing.messages });
  })
);

app.get(
  '/api/rooms/:roomId/messages',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }
    const expiredIds = store.pruneRoomExpiredMessages(room);
    if (expiredIds.length > 0) {
      await store.saveRoom(room);
    }
    res.json({ ok: true, messages: room.messages });
  })
);

app.post(
  '/api/rooms/:roomId/sync',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const clientId = req.header('x-client-id') || '';
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    const body = req.body || {};
    let modified = store.pruneRoomExpiredMessages(room).length > 0;
    const readSet = new Set(Array.isArray(body.readMessageIds) ? body.readMessageIds : []);

    for (const msg of room.messages) {
      if (msg.senderClientId && msg.senderClientId !== clientId) {
        if (readSet.has(msg.id) && msg.receiptStatus !== 'read') {
          msg.receiptStatus = 'read';
          modified = true;
        } else if (!msg.receiptStatus || msg.receiptStatus === 'sent') {
          msg.receiptStatus = 'delivered';
          modified = true;
        }
      }
    }

    if (modified) {
      await store.saveRoom(room);
    }

    const presence = clientId
      ? await store.touchHttpPresence(roomId, clientId, Boolean(body.isTyping))
      : { activeCount: 1, partnerOnline: false, partnerTyping: false };

    res.json({
      ok: true,
      messages: room.messages,
      activeCount: presence.activeCount,
      partnerOnline: presence.partnerOnline,
      partnerTyping: presence.partnerTyping,
    });
  })
);

app.post(
  '/api/rooms/:roomId/messages',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const senderClientId = req.header('x-client-id') || undefined;
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    const body = req.body;
    if (
      !body ||
      typeof body.id !== 'string' ||
      typeof body.iv !== 'string' ||
      typeof body.ciphertext !== 'string' ||
      typeof body.timestamp !== 'number'
    ) {
      res.status(400).json({ error: 'Malformed encrypted envelope.' });
      return;
    }

    if (room.messages.some((m) => m.id === body.id)) {
      res.json({ ok: true, duplicate: true });
      return;
    }

    const hasOnlinePartner = store.hasHttpOnlinePartner(roomId, senderClientId);
    const envelope = {
      id: body.id,
      iv: body.iv,
      ciphertext: body.ciphertext,
      timestamp: body.timestamp,
      expiresAt: typeof body.expiresAt === 'number' ? body.expiresAt : null,
      senderClientId,
      receiptStatus: hasOnlinePartner ? 'delivered' : 'sent',
    };

    room.messages.push(envelope);
    if (room.messages.length > MAX_MESSAGES_PER_ROOM) {
      room.messages = room.messages.slice(-MAX_MESSAGES_PER_ROOM);
    }
    await store.saveRoom(room);
    store.sendHighPriorityPushToPartners(room, senderClientId).catch(() => undefined);

    res.json({ ok: true, message: envelope });
  })
);

app.post(
  '/api/rooms/:roomId/messages/:messageId/soft-delete',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const messageId = String(req.params.messageId);
    const gateHash = req.header('x-gate-hash');
    const clientId = req.header('x-client-id') || 'unknown';
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    const target = room.messages.find((m) => m.id === messageId);
    if (target) {
      target.deletedForEveryone = true;
      target.deletedByClientId = clientId;
      target.iv = '';
      target.ciphertext = '';
      await store.saveRoom(room);
    }
    res.json({ ok: true });
  })
);

app.delete(
  '/api/rooms/:roomId/messages/:messageId',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const messageId = String(req.params.messageId);
    const gateHash = req.header('x-gate-hash');
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    const beforeLen = room.messages.length;
    room.messages = room.messages.filter((m) => m.id !== messageId);
    if (room.messages.length !== beforeLen) {
      await store.saveRoom(room);
    }
    res.json({ ok: true });
  })
);

app.delete(
  '/api/rooms/:roomId/messages',
  asyncHandler(async (req, res) => {
    const roomId = String(req.params.roomId);
    const gateHash = req.header('x-gate-hash');
    const room = await store.getRoom(roomId);

    if (!room) {
      res.status(404).json({ error: 'Private space not found.' });
      return;
    }
    if (!gateHash || room.gateHash !== gateHash) {
      res.status(403).json({ error: 'Unauthorized space access.' });
      return;
    }

    room.messages = [];
    await store.saveRoom(room);
    res.json({ ok: true });
  })
);

app.use('/api', (err, _req, res, _next) => {
  const status = err && typeof err.status === 'number' ? err.status : 500;
  const message = err && err.message ? err.message : 'Unexpected server error.';
  res.status(status).json({ error: message });
});

export default app;
