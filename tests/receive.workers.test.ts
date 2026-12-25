import { env } from 'cloudflare:workers';
import { evictDurableObject, reset, runInDurableObject } from 'cloudflare:test';
import { afterEach, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { Receiver } from '../src';

afterEach(async () => {
  vi.restoreAllMocks();
  await reset();
});

const request = { key: '42', fingerprint: 'add one' };
const options = { scope: 'counter', keepMs: 60_000, outcome: z.number().int().transform((count) => ({ count })) };

function counter(storage: DurableObjectStorage) {
  const { sql } = storage;
  Receiver.install(sql);
  sql.exec('CREATE TABLE IF NOT EXISTS increments (n INTEGER PRIMARY KEY)');
  const increment = () => sql.exec<{ n: number }>('INSERT INTO increments DEFAULT VALUES RETURNING n').one().n;
  return { receiver: new Receiver(storage, options), increment };
}

it('replays the first decoded result after eviction and binds intent only within its scope', async () => {
  const stub = env.FACT_NOTE.getByName(crypto.randomUUID());
  const pending = { ...request, key: '43' };
  const claimed = await runInDurableObject(stub, (_, { storage }) => {
    const { receiver, increment } = counter(storage);
    expect(receiver.receive(request, increment)).toEqual({ kind: 'fresh', outcome: { count: 1 } });
    return receiver.claim(pending, 30_000);
  });
  if (claimed.kind !== 'claimed') throw new Error('Expected a claim');
  await evictDurableObject(stub);
  await runInDurableObject(stub, (_, { storage }) => {
    const { receiver, increment } = counter(storage);
    expect(receiver.claim(request, 50)).toEqual({ kind: 'replay', outcome: { count: 1 } });
    expect(receiver.receive(pending, increment).kind).toBe('pending');
    expect(receiver.receive({ ...request, fingerprint: 'double' }, increment)).toEqual({ kind: 'conflict' });
    const other = new Receiver(storage, { ...options, scope: 'other' });
    expect(other.receive(request, increment)).toEqual({ kind: 'fresh', outcome: { count: 2 } });

    const replacement = { ...request, key: '\uFFFD' };
    expect(receiver.receive(replacement, increment)).toEqual({ kind: 'fresh', outcome: { count: 3 } });
    expect(() => receiver.receive({ ...request, key: '\uD800' }, increment)).toThrow(TypeError);
    expect(receiver.receive(replacement, increment)).toEqual({ kind: 'replay', outcome: { count: 3 } });

    // The claim was taken before the eviction and is ended after it, as a Worker holding it would.
    expect(receiver.finish(claimed.claim, increment)).toEqual({ kind: 'fresh', outcome: { count: 4 } });
    receiver.release(claimed.claim);
    expect(receiver.receive(pending, increment)).toEqual({ kind: 'replay', outcome: { count: 4 } });
  });
});

it('rolls the write back on an unreadable result and never repeats work for an incompatible reader', async () => {
  await runInDurableObject(env.FACT_NOTE.getByName(crypto.randomUUID()), (_, { storage }) => {
    const { receiver, increment } = counter(storage);
    expect(() => receiver.receive(request, () => increment() / 2)).toThrow();
    expect(receiver.receive(request, increment)).toEqual({ kind: 'fresh', outcome: { count: 1 } });
    const incompatible = new Receiver(storage, { ...options, outcome: z.string() });
    expect(() => incompatible.receive(request, () => String(increment()))).toThrow();
    expect(receiver.receive(request, increment)).toEqual({ kind: 'replay', outcome: { count: 1 } });
    expect(increment()).toBe(2);
  });
});

it('fences a delayed finisher across takeover and keeps the answer for a full window from completion', async () => {
  await runInDurableObject(env.FACT_NOTE.getByName(crypto.randomUUID()), async (_, { storage }) => {
    const { receiver, increment } = counter(storage);
    const clock = vi.spyOn(Date, 'now').mockReturnValue(100);
    const first = receiver.claim(request, 50);
    if (first.kind !== 'claimed') throw new Error('Expected a claim');
    await storage.sync();
    expect(receiver.receive(request, increment)).toEqual({ kind: 'pending', retryAt: 150 });
    clock.mockReturnValue(150);
    const changed = { ...request, fingerprint: 'double' };
    expect(receiver.claim(changed, 50)).toEqual({ kind: 'conflict' });
    const next = receiver.claim(request, 50);
    if (next.kind !== 'claimed') throw new Error('Expected recovery');
    expect(receiver.finish(first.claim, increment)).toEqual({ kind: 'stale' });
    expect(() => receiver.finish(next.claim, () => { increment(); throw new Error('interrupted'); })).toThrow('interrupted');
    clock.mockReturnValue(180);
    expect(receiver.finish(next.claim, increment)).toEqual({ kind: 'fresh', outcome: { count: 1 } });
    expect(receiver.finish(next.claim, increment)).toEqual({ kind: 'stale' });
    clock.mockReturnValue(180 + options.keepMs - 1);
    expect(receiver.receive(request, increment)).toEqual({ kind: 'replay', outcome: { count: 1 } });
    clock.mockReturnValue(180 + options.keepMs);
    expect(receiver.receive(changed, increment)).toEqual({ kind: 'fresh', outcome: { count: 2 } });
  });
});
