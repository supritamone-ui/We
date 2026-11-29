import express from 'express';
import http from 'http';
import path from 'path';
import { WebSocketServer, WebSocket } from 'ws';
import {
  createVaultExpressApp,
  type EncryptedMessageEnvelope,
  type StoredRoom,
  VaultStore,
} from './server/vaultApp.ts';

interface SubscribedClient {
  ws: WebSocket;
  roomId: string;
  clientId: string;
}

const PORT = Number(process.env.PORT) || 3000;
const MAX_MESSAGES_PER_ROOM = 500;

const store = new VaultStore();
void store.ensureVapidReady();

const roomSubscribers = new Map<string, Set<SubscribedClient>>();

function broadcastToRoom(roomId: string, payload: unknown, excludeClientId?: string): void {
  const subscribers = roomSubscribers.get(roomId);
  if (!subscribers) return;
  const serialized = JSON.stringify(payload);
  for (const sub of subscribers) {
    if (excludeClientId && sub.clientId === excludeClientId) continue;
    if (sub.ws.readyState === WebSocket.OPEN) {
      sub.ws.send(serialized);
    }
  }
}

function hasWsOnlinePartner(roomId: string, excludeClientId?: string): boolean {
  return Array.from(roomSubscribers.get(roomId) || []).some(
    (s) => s.clientId !== excludeClientId && s.ws.readyState === WebSocket.OPEN
  );
}

function broadcastPresence(roomId: string): void {
  const subscribers = roomSubscribers.get(roomId);
  if (!subscribers) return;
  const distinctClientIds = new Set<string>();
  for (const sub of subscribers) {
    if (sub.ws.readyState === WebSocket.OPEN) {
      distinctClientIds.add(sub.clientId);
    }
  }
  const activeCount = distinctClientIds.size;
  for (const sub of subscribers) {
    if (sub.ws.readyState === WebSocket.OPEN) {
      let otherCount = 0;
      for (const cid of distinctClientIds) {
        if (cid !== sub.clientId) otherCount += 1;
      }
      sub.ws.send(
        JSON.stringify({
          type: 'presence:update',
          activeCount,
          partnerOnline: otherCount > 0,
        })
      );
    }
  }
}

const app = createVaultExpressApp(store, {
  hasOnlinePartner: hasWsOnlinePartner,
  broadcastToRoom,
});

setInterval(() => {
  for (const [roomId, room] of Object.entries(store.getAllLocalRooms())) {
    const expiredIds = store.pruneRoomExpiredMessages(room);
    if (expiredIds.length > 0) {
      void store.saveRoom(room);
      broadcastToRoom(roomId, { type: 'messages:expired', messageIds: expiredIds });
    }
  }
}, 5000);

async function startServer(): Promise<void> {
  const httpServer = http.createServer(app);
  const wss = new WebSocketServer({
    server: httpServer,
    path: '/ws',
    maxPayload: 25 * 1024 * 1024,
  });

  wss.on('connection', (ws) => {
    let activeSub: SubscribedClient | null = null;

    ws.on('message', async (raw) => {
      try {
        const data = JSON.parse(raw.toString()) as {
          type?: string;
          requestId?: string;
          mode?: 'create' | 'join' | 'auto';
          roomId?: string;
          gateHash?: string;
          clientId?: string;
          isTyping?: boolean;
          message?: EncryptedMessageEnvelope;
          messageId?: string;
          messageIds?: string[];
        };

        if (data.type === 'room:join') {
          const { roomId, gateHash, mode, requestId } = data;
          if (
            !roomId ||
            !gateHash ||
            typeof roomId !== 'string' ||
            typeof gateHash !== 'string' ||
            !/^[a-f0-9]{64}$/.test(roomId) ||
            !/^[a-f0-9]{64}$/.test(gateHash)
          ) {
            ws.send(
              JSON.stringify({
                type: 'room:join:result',
                requestId,
                ok: false,
                status: 400,
                error: 'Invalid encrypted space identifier or passphrase hash.',
              })
            );
            return;
          }

          const existing = await store.getRoom(roomId);
          if (!existing) {
            if (mode === 'join') {
              ws.send(
                JSON.stringify({
                  type: 'room:join:result',
                  requestId,
                  ok: false,
                  status: 404,
                  error:
                    'No private space found with that unique name. Switch to Create Space to start it.',
                })
              );
              return;
            }
            const created: StoredRoom = {
              roomId,
              gateHash,
              createdAt: Date.now(),
              messages: [],
              pushSubscriptions: [],
            };
            await store.saveRoom(created);
            ws.send(
              JSON.stringify({
                type: 'room:join:result',
                requestId,
                ok: true,
                isNew: true,
                messages: [],
              })
            );
            return;
          }

          if (existing.gateHash !== gateHash) {
            if (mode === 'create') {
              ws.send(
                JSON.stringify({
                  type: 'room:join:result',
                  requestId,
                  ok: false,
                  status: 409,
                  code: 'SPACE_NAME_TAKEN',
                  error:
                    'This unique space name is already registered with a different passphrase. Choose a new unique name or switch to Join Partner.',
                })
              );
              return;
            }
            ws.send(
              JSON.stringify({
                type: 'room:join:result',
                requestId,
                ok: false,
                status: 403,
                error: 'Incorrect secret passphrase for this unique space name.',
              })
            );
            return;
          }

          const expiredIds = store.pruneRoomExpiredMessages(existing);
          if (expiredIds.length > 0) {
            await store.saveRoom(existing);
          }
          ws.send(
            JSON.stringify({
              type: 'room:join:result',
              requestId,
              ok: true,
              isNew: false,
              messages: existing.messages,
            })
          );
          return;
        }

        if (data.type === 'room:subscribe') {
          const { roomId, gateHash, clientId } = data;
          if (!roomId || !gateHash || !clientId) return;
          const room = await store.getRoom(roomId);
          if (!room || room.gateHash !== gateHash) {
            ws.send(
              JSON.stringify({
                type: 'error',
                code: 'UNAUTHORIZED',
                message: 'Space verification failed.',
              })
            );
            return;
          }

          if (activeSub) {
            roomSubscribers.get(activeSub.roomId)?.delete(activeSub);
            broadcastPresence(activeSub.roomId);
          }

          activeSub = { ws, roomId, clientId };
          if (!roomSubscribers.has(roomId)) {
            roomSubscribers.set(roomId, new Set());
          }
          roomSubscribers.get(roomId)!.add(activeSub);

          let modified = store.pruneRoomExpiredMessages(room).length > 0;

          const newlyDeliveredIds: string[] = [];
          for (const msg of room.messages) {
            if (
              msg.senderClientId &&
              msg.senderClientId !== clientId &&
              (!msg.receiptStatus || msg.receiptStatus === 'sent')
            ) {
              msg.receiptStatus = 'delivered';
              newlyDeliveredIds.push(msg.id);
              modified = true;
            }
          }
          if (modified) {
            await store.saveRoom(room);
          }
          if (newlyDeliveredIds.length > 0) {
            broadcastToRoom(
              roomId,
              { type: 'receipt:updated', messageIds: newlyDeliveredIds, status: 'delivered' },
              clientId
            );
          }

          ws.send(
            JSON.stringify({
              type: 'room:synced',
              messages: room.messages,
            })
          );
          broadcastPresence(roomId);
          return;
        }

        if (!activeSub) return;
        const room = await store.getRoom(activeSub.roomId);
        if (!room) return;

        if (data.type === 'typing') {
          broadcastToRoom(
            activeSub.roomId,
            {
              type: 'partner:typing',
              clientId: activeSub.clientId,
              isTyping: Boolean(data.isTyping),
            },
            activeSub.clientId
          );
          return;
        }

        if (data.type === 'receipt:delivered' && Array.isArray(data.messageIds)) {
          const idSet = new Set(data.messageIds);
          const updatedIds: string[] = [];
          for (const msg of room.messages) {
            if (
              idSet.has(msg.id) &&
              msg.senderClientId !== activeSub.clientId &&
              (!msg.receiptStatus || msg.receiptStatus === 'sent')
            ) {
              msg.receiptStatus = 'delivered';
              updatedIds.push(msg.id);
            }
          }
          if (updatedIds.length > 0) {
            await store.saveRoom(room);
            broadcastToRoom(activeSub.roomId, {
              type: 'receipt:updated',
              messageIds: updatedIds,
              status: 'delivered',
            });
          }
          return;
        }

        if (data.type === 'receipt:read' && Array.isArray(data.messageIds)) {
          const idSet = new Set(data.messageIds);
          const updatedIds: string[] = [];
          for (const msg of room.messages) {
            if (
              idSet.has(msg.id) &&
              msg.senderClientId !== activeSub.clientId &&
              msg.receiptStatus !== 'read'
            ) {
              msg.receiptStatus = 'read';
              updatedIds.push(msg.id);
            }
          }
          if (updatedIds.length > 0) {
            await store.saveRoom(room);
            broadcastToRoom(activeSub.roomId, {
              type: 'receipt:updated',
              messageIds: updatedIds,
              status: 'read',
            });
          }
          return;
        }

        if (data.type === 'message:send' && data.message) {
          const msg = data.message;
          if (
            typeof msg.id !== 'string' ||
            typeof msg.iv !== 'string' ||
            typeof msg.ciphertext !== 'string' ||
            typeof msg.timestamp !== 'number'
          ) {
            return;
          }
          if (!room.messages.some((m) => m.id === msg.id)) {
            const hasOnlinePartner =
              hasWsOnlinePartner(activeSub.roomId, activeSub.clientId) ||
              store.hasHttpOnlinePartner(activeSub.roomId, activeSub.clientId);

            const envelope: EncryptedMessageEnvelope = {
              id: msg.id,
              iv: msg.iv,
              ciphertext: msg.ciphertext,
              timestamp: msg.timestamp,
              expiresAt: typeof msg.expiresAt === 'number' ? msg.expiresAt : null,
              senderClientId: activeSub.clientId,
              receiptStatus: hasOnlinePartner ? 'delivered' : 'sent',
            };
            room.messages.push(envelope);
            if (room.messages.length > MAX_MESSAGES_PER_ROOM) {
              room.messages = room.messages.slice(-MAX_MESSAGES_PER_ROOM);
            }
            await store.saveRoom(room);
            broadcastToRoom(activeSub.roomId, { type: 'message:created', message: envelope });
            store.sendHighPriorityPushToPartners(room, activeSub.clientId).catch(() => undefined);
          }
          return;
        }

        if (data.type === 'message:delete' && typeof data.messageId === 'string') {
          const before = room.messages.length;
          room.messages = room.messages.filter((m) => m.id !== data.messageId);
          if (room.messages.length !== before) {
            await store.saveRoom(room);
            broadcastToRoom(activeSub.roomId, {
              type: 'message:deleted',
              messageId: data.messageId,
            });
          }
        }
      } catch (err) {
        console.error('WebSocket message error:', err);
      }
    });

    ws.on('close', () => {
      if (activeSub) {
        const subs = roomSubscribers.get(activeSub.roomId);
        if (subs) {
          subs.delete(activeSub);
          if (subs.size === 0) {
            roomSubscribers.delete(activeSub.roomId);
          } else {
            broadcastToRoom(
              activeSub.roomId,
              { type: 'partner:typing', clientId: activeSub.clientId, isTyping: false },
              activeSub.clientId
            );
            broadcastPresence(activeSub.roomId);
          }
        }
        activeSub = null;
      }
    });
  });

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: {
        middlewareMode: true,
        hmr: process.env.DISABLE_HMR !== 'true',
      },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`Veil encrypted server listening on http://0.0.0.0:${PORT}`);
  });
}

startServer();
