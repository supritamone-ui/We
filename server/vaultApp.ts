import express from 'express';
import fs from 'fs';
import path from 'path';
import { createRequire } from 'module';
import type * as WebPushType from 'web-push';

const require = createRequire(import.meta.url);
const webpush = require('web-push') as typeof WebPushType;

export interface EncryptedMessageEnvelope {
  id: string;
  iv: string;
  ciphertext: string;
  timestamp: number;
  expiresAt: number | null;
  senderClientId?: string;
  receiptStatus?: 'sent' | 'delivered' | 'read';
  deletedForEveryone?: boolean;
  deletedByClientId?: string;
}

export interface StoredPushSubscription {
  clientId: string;
  subscription: WebPushType.PushSubscription;
}

export interface StoredRoom {
  roomId: string;
  gateHash: string;
  createdAt: number;
  messages: EncryptedMessageEnvelope[];
  pushSubscriptions?: StoredPushSubscription[];
}

export interface VapidKeys {
  publicKey: string;
  privateKey: string;
}

interface VaultDatabase {
  rooms: Record<string, StoredRoom>;
}

interface HttpClientPresence {
  lastSeen: number;
  isTyping: boolean;
}

export interface VaultRealtimeHooks {
  hasOnlinePartner?: (roomId: string, excludeClientId?: string) => boolean;
  broadcastToRoom?: (roomId: string, payload: unknown, excludeClientId?: string) => void;
}

const MAX_MESSAGES_PER_ROOM = 500;
const HTTP_PRESENCE_TTL_MS = 12_000;

function resolveDataDir(): string {
  if (process.env.VERCEL || process.env.AWS_LAMBDA_FUNCTION_NAME) {
    return path.join('/tmp', 'veil-data');
  }
  return path.resolve(process.cwd(), '.data');
}

function getRedisRestConfig(): { url: string; token: string } | null {
  const url =
    process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '';
  const token =
    process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';
  if (url && token) {
    return { url: url.replace(/\/+$/, ''), token };
  }
  return null;
}

export class VaultStore {
  private dataDir = resolveDataDir();
  private dataFile = path.join(this.dataDir, 'vaults.json');
  private vapidFile = path.join(this.dataDir, 'vapid.json');
  private db: VaultDatabase = { rooms: {} };
  private writeTimer: ReturnType<typeof setTimeout> | null = null;
  private httpPresence = new Map<string, Map<string, HttpClientPresence>>();
  private redis = getRedisRestConfig();
  private vapidKeys: VapidKeys | null = null;
  private vapidInitPromise: Promise<VapidKeys> | null = null;

  constructor() {
    this.loadLocalDatabase();
  }

  private ensureDataDir(): boolean {
    try {
      if (!fs.existsSync(this.dataDir)) {
        fs.mkdirSync(this.dataDir, { recursive: true });
      }
      return true;
    } catch {
      if (this.dataDir !== path.join('/tmp', 'veil-data')) {
        this.dataDir = path.join('/tmp', 'veil-data');
        this.dataFile = path.join(this.dataDir, 'vaults.json');
        this.vapidFile = path.join(this.dataDir, 'vapid.json');
        try {
          if (!fs.existsSync(this.dataDir)) {
            fs.mkdirSync(this.dataDir, { recursive: true });
          }
          return true;
        } catch {
          return false;
        }
      }
      return false;
    }
  }

  private loadLocalDatabase(): void {
    try {
      if (fs.existsSync(this.dataFile)) {
        const raw = fs.readFileSync(this.dataFile, 'utf-8');
        const parsed = JSON.parse(raw) as VaultDatabase;
        if (parsed && typeof parsed === 'object' && parsed.rooms) {
          this.db = parsed;
        }
      }
    } catch (err) {
      console.error('Failed to load encrypted vault store:', err);
      this.db = { rooms: {} };
    }
  }

  private scheduleLocalSave(): void {
    if (this.redis) return;
    if (this.writeTimer) return;
    this.writeTimer = setTimeout(() => {
      this.writeTimer = null;
      this.flushLocalSave();
    }, 150);
  }

  private flushLocalSave(): void {
    if (this.redis) return;
    try {
      if (!this.ensureDataDir()) return;
      const tempFile = `${this.dataFile}.tmp`;
      fs.writeFileSync(tempFile, JSON.stringify(this.db), 'utf-8');
      fs.renameSync(tempFile, this.dataFile);
    } catch (err) {
      console.error('Failed to persist encrypted vault store:', err);
    }
  }

  private async redisCommand<T = unknown>(args: unknown[]): Promise<T | null> {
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
    const json = (await res.json()) as { result?: T; error?: string };
    if (json.error) {
      throw new Error(json.error);
    }
    return json.result ?? null;
  }

  async ensureVapidReady(): Promise<VapidKeys> {
    if (this.vapidKeys) return this.vapidKeys;
    if (this.vapidInitPromise) return this.vapidInitPromise;

    this.vapidInitPromise = (async () => {
      const envPub = process.env.VAPID_PUBLIC_KEY;
      const envPriv = process.env.VAPID_PRIVATE_KEY;
      if (envPub && envPriv) {
        const keys = { publicKey: envPub, privateKey: envPriv };
        this.vapidKeys = keys;
        webpush.setVapidDetails('mailto:alerts@veil.local', keys.publicKey, keys.privateKey);
        return keys;
      }

      if (this.redis) {
        try {
          const raw = await this.redisCommand<string>(['GET', 'veil:vapid']);
          if (raw) {
            const parsed = JSON.parse(raw) as VapidKeys;
            if (parsed.publicKey && parsed.privateKey) {
              this.vapidKeys = parsed;
              webpush.setVapidDetails(
                'mailto:alerts@veil.local',
                parsed.publicKey,
                parsed.privateKey
              );
              return parsed;
            }
          }
        } catch {
          // Fall through to generation
        }
      } else {
        try {
          if (fs.existsSync(this.vapidFile)) {
            const parsed = JSON.parse(fs.readFileSync(this.vapidFile, 'utf-8')) as VapidKeys;
            if (parsed.publicKey && parsed.privateKey) {
              this.vapidKeys = parsed;
              webpush.setVapidDetails(
                'mailto:alerts@veil.local',
                parsed.publicKey,
                parsed.privateKey
              );
              return parsed;
            }
          }
        } catch {
          // Fall through to generation
        }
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
          // Ignore KV write failure
        }
      } else {
        try {
          if (this.ensureDataDir()) {
            fs.writeFileSync(this.vapidFile, JSON.stringify(generated, null, 2), 'utf-8');
          }
        } catch {
          // Ignore read-only FS
        }
      }
      return generated;
    })();

    return this.vapidInitPromise;
  }

  async getRoom(roomId: string): Promise<StoredRoom | null> {
    if (this.redis) {
      const raw = await this.redisCommand<string>(['GET', `veil:room:${roomId}`]);
      if (!raw) return null;
      return JSON.parse(raw) as StoredRoom;
    }
    return this.db.rooms[roomId] ?? null;
  }

  async saveRoom(room: StoredRoom, immediate = false): Promise<void> {
    if (this.redis) {
      await this.redisCommand(['SET', `veil:room:${room.roomId}`, JSON.stringify(room)]);
      return;
    }
    this.db.rooms[room.roomId] = room;
    if (immediate) {
      this.flushLocalSave();
    } else {
      this.scheduleLocalSave();
    }
  }

  getAllLocalRooms(): Record<string, StoredRoom> {
    return this.db.rooms;
  }

  pruneRoomExpiredMessages(room: StoredRoom): string[] {
    const now = Date.now();
    const expiredIds: string[] = [];
    const kept: EncryptedMessageEnvelope[] = [];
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

  async touchHttpPresence(
    roomId: string,
    clientId: string,
    isTyping: boolean
  ): Promise<{ activeCount: number; partnerOnline: boolean; partnerTyping: boolean }> {
    const now = Date.now();

    if (this.redis) {
      const key = `veil:presence:${roomId}`;
      let map: Record<string, HttpClientPresence> = {};
      try {
        const raw = await this.redisCommand<string>(['GET', key]);
        if (raw) map = JSON.parse(raw) as Record<string, HttpClientPresence>;
      } catch {
        map = {};
      }
      map[clientId] = { lastSeen: now, isTyping };
      const cleaned: Record<string, HttpClientPresence> = {};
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
        // Ignore transient KV presence error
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

  hasHttpOnlinePartner(roomId: string, excludeClientId?: string): boolean {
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

  async sendHighPriorityPushToPartners(
    room: StoredRoom,
    senderClientId?: string
  ): Promise<void> {
    const subs = room.pushSubscriptions;
    if (!subs || subs.length === 0) return;

    await this.ensureVapidReady();

    const payload = JSON.stringify({
      title: 'Veil',
      body: 'New encrypted activity · Open & unlock to view',
      tag: 'veil-private-alert',
    });

    const staleEndpoints = new Set<string>();

    await Promise.all(
      subs.map(async (entry) => {
        if (senderClientId && entry.clientId === senderClientId) return;
        try {
          await webpush.sendNotification(entry.subscription, payload, {
            urgency: 'high',
            TTL: 86400,
          });
        } catch (err: unknown) {
          const statusCode = (err as { statusCode?: number }).statusCode;
          if (statusCode === 404 || statusCode === 410) {
            staleEndpoints.add(entry.subscription.endpoint);
          }
        }
      })
    );

    if (staleEndpoints.size > 0 && room.pushSubscriptions) {
      room.pushSubscriptions = room.pushSubscriptions.filter(
        (s) => !staleEndpoints.has(s.subscription.endpoint)
      );
      await this.saveRoom(room, Boolean(process.env.VERCEL));
    }
  }
}

export function createVaultExpressApp(
  store: VaultStore,
  hooks: VaultRealtimeHooks = {}
): express.Express {
  const app = express();
  app.set('trust proxy', true);
  app.use(express.json({ limit: '25mb' }));

  const isServerless = Boolean(process.env.VERCEL || process.env.AWS_LAMBDA_FUNCTION_NAME);

  const asyncHandler =
    (
      fn: (
        req: express.Request,
        res: express.Response,
        next: express.NextFunction
      ) => Promise<void>
    ): express.RequestHandler =>
    (req, res, next) => {
      Promise.resolve(fn(req, res, next)).catch(next);
    };

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
  });

  app.get('/api/device-info', (req, res) => {
    const forwarded = req.headers['x-forwarded-for'];
    const forwardedStr = Array.isArray(forwarded) ? forwarded[0] : forwarded;
    const rawIp =
      (forwardedStr ? forwardedStr.split(',')[0].trim() : null) ||
      (typeof req.headers['x-real-ip'] === 'string' ? req.headers['x-real-ip'] : null) ||
      req.ip ||
      req.socket.remoteAddress ||
      'Unknown';
    const cleanIp = rawIp.replace(/^::ffff:/, '');

    const city =
      (req.headers['x-vercel-ip-city'] as string | undefined) ||
      (req.headers['x-appengine-city'] as string | undefined) ||
      (req.headers['cf-ipcity'] as string | undefined) ||
      null;
    const region =
      (req.headers['x-vercel-ip-country-region'] as string | undefined) ||
      (req.headers['x-appengine-region'] as string | undefined) ||
      null;
    const country =
      (req.headers['x-vercel-ip-country'] as string | undefined) ||
      (req.headers['x-appengine-country'] as string | undefined) ||
      (req.headers['cf-ipcountry'] as string | undefined) ||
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

      const { clientId, subscription } = req.body as {
        clientId?: string;
        subscription?: WebPushType.PushSubscription;
      };

      if (!clientId || !subscription || !subscription.endpoint) {
        res.status(400).json({ error: 'Invalid push subscription.' });
        return;
      }

      if (!room.pushSubscriptions) {
        room.pushSubscriptions = [];
      }

      room.pushSubscriptions = room.pushSubscriptions.filter(
        (s) => s.subscription.endpoint !== subscription.endpoint && s.clientId !== clientId
      );
      room.pushSubscriptions.push({ clientId, subscription });
      await store.saveRoom(room, isServerless);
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
        await store.saveRoom(room, isServerless);
      }
      res.json({ ok: true });
    })
  );

  app.post(
    '/api/rooms/join',
    asyncHandler(async (req, res) => {
      const { roomId, gateHash, mode } = req.body as {
        roomId?: string;
        gateHash?: string;
        mode?: 'create' | 'join' | 'auto';
      };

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
        const created: StoredRoom = {
          roomId,
          gateHash,
          createdAt: Date.now(),
          messages: [],
          pushSubscriptions: [],
        };
        await store.saveRoom(created, isServerless);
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
        await store.saveRoom(existing, isServerless);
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
        await store.saveRoom(room, isServerless);
      }
      res.json({ ok: true, messages: room.messages });
    })
  );

  // HTTP sync endpoint for serverless environments without WebSockets (e.g. Vercel)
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

      const body = (req.body || {}) as {
        isTyping?: boolean;
        readMessageIds?: string[];
      };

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
        await store.saveRoom(room, isServerless);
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

      const body = req.body as Partial<EncryptedMessageEnvelope>;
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

      const hasOnlinePartner =
        Boolean(hooks.hasOnlinePartner?.(roomId, senderClientId)) ||
        store.hasHttpOnlinePartner(roomId, senderClientId);

      const envelope: EncryptedMessageEnvelope = {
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
      await store.saveRoom(room, isServerless);

      hooks.broadcastToRoom?.(roomId, { type: 'message:created', message: envelope });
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
        await store.saveRoom(room, isServerless);
        hooks.broadcastToRoom?.(roomId, {
          type: 'message:soft-deleted',
          messageId,
          deletedByClientId: clientId,
        });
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
        await store.saveRoom(room, isServerless);
        hooks.broadcastToRoom?.(roomId, { type: 'message:deleted', messageId });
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
      await store.saveRoom(room, isServerless);
      hooks.broadcastToRoom?.(roomId, { type: 'room:cleared' });
      res.json({ ok: true });
    })
  );

  app.use(
    '/api',
    (
      err: unknown,
      _req: express.Request,
      res: express.Response,
      _next: express.NextFunction
    ) => {
      const status =
        typeof (err as { status?: number })?.status === 'number'
          ? (err as { status: number }).status
          : 500;
      const message =
        err instanceof Error && err.message ? err.message : 'Unexpected server error.';
      res.status(status).json({ error: message });
    }
  );

  return app;
}
