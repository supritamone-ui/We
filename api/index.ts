import type { IncomingMessage, ServerResponse } from 'http';
import { createVaultExpressApp, VaultStore } from '../server/vaultApp';

const globalForVeil = globalThis as unknown as {
  __veilStore?: VaultStore;
  __veilApp?: ReturnType<typeof createVaultExpressApp>;
};

const store = globalForVeil.__veilStore ?? new VaultStore();
globalForVeil.__veilStore = store;

const app = globalForVeil.__veilApp ?? createVaultExpressApp(store);
globalForVeil.__veilApp = app;

function normalizeVercelApiUrl(rawUrl: string | undefined): string {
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
    if (parsed.pathname.startsWith('/api/index')) {
      const subPath = parsed.pathname.slice('/api/index'.length) || '/';
      const qs = parsed.searchParams.toString();
      return `/api${subPath.startsWith('/') ? subPath : `/${subPath}`}${qs ? `?${qs}` : ''}`;
    }
    return url;
  } catch {
    return url;
  }
}

export default function handler(req: IncomingMessage, res: ServerResponse) {
  req.url = normalizeVercelApiUrl(req.url);
  return app(req as Parameters<typeof app>[0], res as Parameters<typeof app>[1]);
}
