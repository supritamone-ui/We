import type { IncomingMessage, ServerResponse } from 'http';
import { createVaultExpressApp, VaultStore } from '../server/vaultApp.ts';

const globalForVeil = globalThis as unknown as {
  __veilStore?: VaultStore;
  __veilApp?: ReturnType<typeof createVaultExpressApp>;
};

const store = globalForVeil.__veilStore ?? new VaultStore();
globalForVeil.__veilStore = store;

const app = globalForVeil.__veilApp ?? createVaultExpressApp(store);
globalForVeil.__veilApp = app;

export default function handler(req: IncomingMessage, res: ServerResponse) {
  return app(req as Parameters<typeof app>[0], res as Parameters<typeof app>[1]);
}
