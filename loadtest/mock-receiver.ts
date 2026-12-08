import '../src/loadEnv.js';
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from 'node:http';
import { z } from 'zod';
import { verify } from '../src/lib/signing.js';

const portSchema = z.coerce.number().int().min(1).max(65535).default(9000);
const port = portSchema.parse(process.env.MOCK_RECEIVER_PORT);
const registrationSchema = z.object({
  path: z.string().startsWith('/').max(200),
  secret: z.string().min(1),
});

const secretsByPath = new Map<string, string>();
const receivedIds = new Set<string>();
let requests = 0;
let invalidSignatures = 0;
let duplicateWebhookIds = 0;

function readBody(request: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    request.on('data', (chunk: Buffer | string) => {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      size += buffer.length;
      if (size > 1_048_576) {
        request.destroy(new Error('Request body exceeds 1 MiB'));
        reject(new Error('Request body exceeds 1 MiB'));
        return;
      }
      chunks.push(buffer);
    });
    request.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    request.on('error', reject);
  });
}

function sendJson(
  response: ServerResponse,
  statusCode: number,
  value: unknown,
): void {
  response.writeHead(statusCode, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}

async function handleWebhook(
  request: IncomingMessage,
  response: ServerResponse,
  path: string,
): Promise<void> {
  const rawBody = await readBody(request);
  const secret = secretsByPath.get(path);
  const timestamp = request.headers['webhook-timestamp'];
  const signature = request.headers['webhook-signature'];
  if (
    !secret ||
    typeof timestamp !== 'string' ||
    typeof signature !== 'string' ||
    !verify(secret, timestamp, rawBody, signature)
  ) {
    invalidSignatures += 1;
    sendJson(response, 401, { error: 'Invalid signature' });
    return;
  }

  requests += 1;
  const deliveryId = request.headers['webhook-id'];
  if (typeof deliveryId === 'string') {
    if (receivedIds.has(deliveryId)) duplicateWebhookIds += 1;
    receivedIds.add(deliveryId);
  }

  if (path.endsWith('/always-fail')) {
    response.writeHead(500).end('configured permanent outage');
    return;
  }

  const outcome = Math.random();
  if (outcome < 0.3) {
    response.writeHead(500).end('simulated server failure');
  } else if (outcome < 0.35) {
    const timer = setTimeout(() => {
      if (!response.destroyed) response.writeHead(500).end('simulated timeout');
    }, 10_000);
    request.once('aborted', () => clearTimeout(timer));
  } else if (outcome < 0.4) {
    response.writeHead(429, { 'retry-after': '1' }).end('simulated rate limit');
  } else {
    response.writeHead(200).end('ok');
  }
}

const server = createServer((request, response) => {
  const requestUrl = new URL(request.url ?? '/', 'http://localhost');
  const path = requestUrl.pathname;

  if (request.method === 'GET' && path === '/healthz') {
    sendJson(response, 200, { status: 'ok' });
    return;
  }
  if (request.method === 'GET' && path === '/stats') {
    sendJson(response, 200, {
      requests,
      invalidSignatures,
      uniqueWebhookIds: receivedIds.size,
      duplicateWebhookIds,
    });
    return;
  }
  if (request.method === 'POST' && path === '/register') {
    void readBody(request)
      .then((body) => {
        const parsed = registrationSchema.safeParse(
          JSON.parse(body) as unknown,
        );
        if (!parsed.success) {
          sendJson(response, 400, { error: 'Invalid registration' });
          return;
        }
        secretsByPath.set(parsed.data.path, parsed.data.secret);
        sendJson(response, 201, { registered: true });
      })
      .catch((error: unknown) => {
        console.error('Mock receiver registration failed', error);
        if (!response.destroyed)
          sendJson(response, 400, { error: 'Invalid JSON' });
      });
    return;
  }
  if (request.method === 'POST') {
    void handleWebhook(request, response, path).catch((error: unknown) => {
      console.error('Mock receiver request failed', error);
      if (!response.destroyed)
        sendJson(response, 400, { error: 'Invalid request' });
    });
    return;
  }
  sendJson(response, 404, { error: 'Not found' });
});

server.listen(port, '0.0.0.0', () => {
  console.info(`Load-test mock receiver listening on port ${port}`);
});

const shutdown = (): void => {
  server.close((error) => {
    if (error) {
      console.error('Mock receiver shutdown failed', error);
      process.exitCode = 1;
    }
  });
};

process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
