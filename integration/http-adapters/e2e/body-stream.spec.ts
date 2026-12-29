import {
  Body,
  BodyStream,
  Controller,
  createParamDecorator,
  INestApplication,
  Module,
  Put,
  ValidationPipe,
} from '@nestjs/common';
import { createHash } from 'crypto';
import type { FastifyInstance } from 'fastify';
import { Agent, IncomingMessage, request } from 'http';
import { Readable, Transform } from 'stream';
import { adapters, createApp } from '../src/adapters.js';

const binary = 'application/octet-stream';
const first = Buffer.from([0, 255, 128, 1]);
const rest = Buffer.from(Array.from({ length: 256 }, (_, i) => i));
const digest = (...chunks: Buffer[]) =>
  createHash('sha256').update(Buffer.concat(chunks)).digest('hex');

function signal() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => (resolve = done));
  return { promise, resolve };
}

function invert() {
  return new Transform({
    transform(chunk, _, done) {
      done(
        null,
        chunk.map((byte: number) => byte ^ 255),
      );
    },
  });
}

describe.each(adapters('express', 'fastify', 'node'))(
  'BodyStream (%s)',
  name => {
    let app: INestApplication;
    let agent: Agent;
    let received: ReturnType<typeof signal>;
    let release: ReturnType<typeof signal>;
    let cancelled: ReturnType<typeof signal>;
    let payload: Readable;
    let slow: boolean;
    const CustomStream = createParamDecorator((_, ctx) => {
      const req = ctx.switchToHttp().getRequest();
      return req.body instanceof Readable ? req.body : (req.raw ?? req);
    });

    @Controller()
    class UploadController {
      @Put('upload')
      async upload(@BodyStream() stream: Readable) {
        payload = stream;
        const hash = createHash('sha256');
        try {
          for await (const chunk of stream) {
            hash.update(chunk);
            received.resolve();
            if (slow) await release.promise;
          }
          return hash.digest('hex');
        } finally {
          if (stream.destroyed && !stream.readableEnded) cancelled.resolve();
        }
      }

      @Put('ignore')
      ignore(@BodyStream() _stream: Readable) {
        return 'ignored';
      }

      @Put('custom')
      custom(@CustomStream() value: unknown) {
        return value;
      }

      @Put('json')
      json(@Body() body: object) {
        return body;
      }
    }

    @Module({ controllers: [UploadController] })
    class UploadModule {}

    beforeEach(async () => {
      received = signal();
      release = signal();
      cancelled = signal();
      slow = false;
      agent = new Agent({ keepAlive: true, maxSockets: 1 });
      app = await createApp(name, UploadModule, server => {
        server.useGlobalPipes(
          {
            transform(value) {
              if (value instanceof Readable) return 'intercepted';
              return value;
            },
          },
          new ValidationPipe({
            transform: true,
            validateCustomDecorators: true,
          }),
        );
        if (name === 'fastify') {
          const instance: FastifyInstance = server
            .getHttpAdapter()
            .getInstance();
          instance.addHook('preParsing', (req, _res, stream, done) => {
            done(null, req.headers.invert ? stream.pipe(invert()) : stream);
          });
          instance.addContentTypeParser(binary, (_req, stream, done) =>
            done(null, stream),
          );
        } else {
          server.use((req, _res, next) => {
            if (req.headers.invert) req.body = req.pipe(invert());
            next();
          });
        }
      });
    });

    afterEach(async () => {
      release.resolve();
      agent.destroy();
      await app?.close();
    });

    function put(path = 'upload', headers: Record<string, string> = {}) {
      const req = request({
        agent,
        host: '127.0.0.1',
        port: app.getHttpServer().address().port,
        method: 'PUT',
        path: '/' + path,
        headers: { 'content-type': binary, ...headers },
      });
      req.setTimeout(8000, () => req.destroy(new Error('upload timed out')));
      const response = new Promise<string>((resolve, reject) => {
        req.on('error', reject);
        req.on('response', res => {
          let text = '';
          res.on('error', reject);
          res.on('data', chunk => (text += chunk));
          res.on('end', () =>
            res.statusCode === 200
              ? resolve(text)
              : reject(new Error(`${res.statusCode} ${text}`)),
          );
        });
      });
      return { req, response };
    }

    async function waitForChunk(response: Promise<string>) {
      let timer: NodeJS.Timeout;
      try {
        await Promise.race([
          received.promise,
          response.then(() => {
            throw new Error('response before first chunk');
          }),
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('first chunk timed out')),
              5000,
            );
          }),
        ]);
      } finally {
        clearTimeout(timer!);
      }
    }

    it('reads binary data before the client finishes a chunked upload', async () => {
      const { req, response } = put('upload', {
        'transfer-encoding': 'chunked',
      });
      req.write(first);
      await waitForChunk(response);
      req.end(rest);
      expect(await response).toBe(digest(first, rest));
    });

    it('allows global pipes to replace a custom decorator result', async () => {
      const { req, response } = put('custom');
      req.end(first);
      expect(await response).toBe('intercepted');
    });

    it('rejects a body already consumed by the JSON parser', async () => {
      const { req, response } = put('upload', {
        'content-type': 'application/json',
      });
      req.end('{}');
      await expect(response).rejects.toThrow(/^500 .*stream unavailable/);
    });

    it('accepts an empty unread request', async () => {
      const { req, response } = put('upload', { 'content-length': '0' });
      req.end();
      expect(await response).toBe(digest());
    });

    it('uses the payload replaced by middleware or preParsing', async () => {
      const { req, response } = put('upload', { invert: 'yes' });
      req.write(first);
      await waitForChunk(response);
      req.end(first);
      const inverted = Buffer.from([255, 0, 127, 254]);
      expect(await response).toBe(digest(inverted, inverted));
    });

    it('exposes cancellation while reading', async () => {
      const { req, response } = put();
      req.write(first);
      await waitForChunk(response);
      req.destroy();
      await expect(response).rejects.toThrow();
      await cancelled.promise;
    }, 10000);

    it('reuses the connection for parsed JSON after an ignored stream', async () => {
      const ignored = put('ignore');
      ignored.req.end(rest);
      expect(await ignored.response).toBe('ignored');
      const json = put('json', { 'content-type': 'application/json' });
      json.req.end('{"ok":true}');
      expect(JSON.parse(await json.response)).toEqual({ ok: true });
      expect(json.req.reusedSocket).toBe(true);
    });

    it('stops reading ahead when the consumer stalls and resumes intact', async () => {
      slow = true;
      const { req, response } = put();
      req.write(first);
      await waitForChunk(response);
      const large = Buffer.alloc(4 * 1024 * 1024, 0xab);
      req.end(large);
      await vi.waitFor(
        () => {
          expect(payload.readableLength).toBeGreaterThanOrEqual(
            payload.readableHighWaterMark,
          );
        },
        { timeout: 3000 },
      );
      expect(payload).toBeInstanceOf(IncomingMessage);
      expect((payload as IncomingMessage).socket.isPaused()).toBe(true);
      expect(payload.readableLength).toBeLessThan(large.length);
      release.resolve();
      expect(await response).toBe(digest(first, large));
    });

    if (name === 'fastify') {
      it('preserves the default 415 without a streaming parser', async () => {
        await app.close();
        app = await createApp(name, UploadModule);
        const { req, response } = put();
        req.end(first);
        await expect(response).rejects.toThrow(/^415 /);
      });
    }
  },
);
