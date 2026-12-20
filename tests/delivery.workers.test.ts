import { env } from 'cloudflare:workers';
import { reset, runInDurableObject } from 'cloudflare:test';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { EffectDelivery, FactDelivery, FactOwner, defineEffect, defineFact, effectKey, type Fact } from '../src';
import { noteTitle } from './fixtures/fact-objects';

afterEach(async () => {
  await reset();
});

const read = () => ({ title: 'Herons' });

/** A note object's storage with the owed-lane index laid. */
async function inNote(check: (storage: DurableObjectStorage) => Promise<void>): Promise<void> {
  await runInDurableObject(env.FACT_NOTE.getByName(crypto.randomUUID()), async (_note, { storage }) => {
    FactOwner.installDeliveryIndex(storage.sql);
    await check(storage);
  });
}

describe('two effects of one fact, each forgetting the keys it answers', () => {
  it('keeps a key the second effect has not run yet when the first answers and forgets it', async () => {
    await inNote(async (storage) => {
      const ran: string[] = [];
      // Each effect is built as its own object would build it, from its own read of the storage.
      const effect = (name: string) => {
        const delivery: EffectDelivery<'note.title', { title: string }> = new EffectDelivery(
          defineEffect(noteTitle, { name, run: ({ key }) => { ran.push(`${name} ${key}`); return Promise.resolve({ kind: 'done' }); } }),
          { sql: storage.sql, read, scheduleAlarm: () => Promise.resolve(), answered: (key) => { storage.transactionSync(() => delivery.forget(key)); } },
        );
        return delivery;
      };
      const mail = effect('mail');
      const webhook = effect('webhook');
      new FactOwner(storage.sql).touch(noteTitle, 'n1');

      await mail.deliver();
      await webhook.deliver();

      expect(ran).toEqual(['mail n1', 'webhook n1']);
      // The last to answer dropped the key.
      expect(storage.sql.exec('SELECT key FROM fact_version UNION ALL SELECT key FROM fact_cursor').toArray()).toEqual([]);
    });
  });
});

describe('the key an effect hands its receiver', () => {
  it('keeps the key it always issued for a colon key, and names apart a fact whose name holds the separator', async () => {
    await inNote(async ({ sql }) => {
      const keys: string[] = [];
      const mail = (fact: Fact<string, { title: string }>) => new EffectDelivery(defineEffect(fact, {
        name: 'mail', run: (_envelope, idempotencyKey) => {
          keys.push(idempotencyKey);
          return Promise.resolve({ kind: 'done' });
        },
      }), { sql, read, scheduleAlarm: () => Promise.resolve() });
      const owner = new FactOwner(sql);
      const shelfNote = defineFact({ name: 'note.title:shelf', shape: noteTitle.shape });
      owner.touch(noteTitle, 'shelf:n1');
      owner.touch(shelfNote, 'n1');
      await mail(noteTitle).deliver();
      await mail(shelfNote).deliver();
      // The first is the key every earlier release issued; the second would equal it, and a shared receiver skip it.
      expect(keys).toEqual(['note.title:shelf:n1:0.1', 'note.title%3Ashelf:n1:0.1']);
      expect(effectKey('note.title%3Ashelf', 'n1', { gen: 0, seq: 1 })).toBe('note.title%253Ashelf:n1:0.1');
    });
  });
});

describe('a lane in backoff', () => {
  it('keeps an overloaded effect owed across edits and restart, starting the wait at the failure', async () => {
    await inNote(async ({ sql }) => {
      const owner = new FactOwner(sql);
      const sent: number[] = [];
      let now = Date.now();
      const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
      const start = () => new EffectDelivery(defineEffect(noteTitle, {
        name: 'index', run: ({ version }) => {
          sent.push(version.seq);
          if (sent.length > 1) return Promise.resolve({ kind: 'done' });
          now += 10_000;
          throw new Error('index unavailable', { cause: Object.assign(new Error('busy'), { overloaded: true }) });
        },
      }), { sql, read, scheduleAlarm: () => Promise.resolve() });
      try {
        owner.touch(noteTitle, 'a');
        const delivery = start();
        const answer = await delivery.deliver();
        const retry = delivery.nextAt(now);
        expect(retry).toBeGreaterThanOrEqual(now + 30_000);
        expect(answer[0]?.delivered).toMatchObject({ kind: 'unreachable', overloaded: true });
        const restarted = start();
        owner.touch(noteTitle, 'a');
        await restarted.deliver();
        expect(restarted.nextAt(now)).toBe(retry);
        now = Number(retry);
        await restarted.deliver();
        expect(sent).toEqual([1, 2]);
        expect(restarted.owes()).toBe(false);
      } finally {
        clock.mockRestore();
      }
    });
  });

  it('spreads simultaneous failures even at the cap and after a restart', async () => {
    await inNote(async ({ sql }) => {
      const owner = new FactOwner(sql);
      const start = () => new FactDelivery(noteTitle, {
        sql, read, scheduleAlarm: () => Promise.resolve(),
        followers: () => [{ name: 'shelf', send: () => Promise.reject(new Error('offline')) }],
      });
      let now = Date.now();
      const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
      let draw = 0;
      const random = vi.spyOn(Math, 'random').mockImplementation(() => (draw++ % 4) / 4);
      try {
        for (const key of ['a', 'b', 'c', 'd']) owner.touch(noteTitle, key);
        const delivery = start();
        for (const [sender, min, max] of [[delivery, 2_000, 4_000], [delivery, 150_000, 300_000], [start(), 30_000, 300_000]] as const) {
          await sender.deliver();
          const waits = sender.owed().map(({ nextAt }) => nextAt - now);
          expect(new Set(waits).size).toBeGreaterThan(1);
          expect(Math.min(...waits)).toBeGreaterThanOrEqual(min);
          expect(Math.max(...waits)).toBeLessThanOrEqual(max);
          now += 600_000;
        }
      } finally {
        random.mockRestore();
        clock.mockRestore();
      }
    });
  });

  it('yields a continuously changing key to another run without marking it answered', async () => {
    await inNote(async ({ sql }) => {
      const owner = new FactOwner(sql);
      const answered = vi.fn();
      const delivery = new FactDelivery(noteTitle, {
        sql, read, answered, scheduleAlarm: () => Promise.resolve(),
        followers: () => [{ name: 'shelf', send: ({ version }) => {
          if (version.seq < 10) owner.touch(noteTitle, 'a');
          return Promise.resolve({ kind: 'applied', version });
        } }],
      });
      owner.touch(noteTitle, 'a');
      await delivery.deliver();
      expect(answered).not.toHaveBeenCalled();
      expect(delivery.isDue(Date.now())).toBe(true);
      expect(delivery.owes('a', 'shelf')).toBe(true);
    });
  });

  it('is not tried again by the deliveries of other keys\' changes, and is tried at its retry', async () => {
    await inNote(async (storage) => {
      const owner = new FactOwner(storage.sql);
      const sent: string[] = [];
      const delivery = new FactDelivery(noteTitle, {
        sql: storage.sql, read, scheduleAlarm: () => Promise.resolve(),
        followers: () => [{ name: 'shelf', send: ({ key, version }) => {
          sent.push(key);
          return key === 'a' ? Promise.reject(new Error('shelf unreachable')) : Promise.resolve({ kind: 'applied', version });
        } }],
      });
      owner.touch(noteTitle, 'a');
      await delivery.deliver();

      for (let change = 0; change < 3; change += 1) {
        await new Promise((resolve) => setTimeout(resolve, 100));
        owner.touch(noteTitle, 'b');
        await delivery.deliver();
      }
      expect(sent).toEqual(['a', 'b', 'b', 'b']);

      // The alarm's run at the retry the delivery books.
      const retry = delivery.nextAt(Date.now());
      if (retry === null) throw new Error('a lane in backoff books no retry');
      await delivery.deliverDue(retry);
      expect(sent).toEqual(['a', 'b', 'b', 'b', 'a']);
    });
  });

  it('is tried at once by a caller waiting on its key, which tries no other lane and dates the next retry', async () => {
    await inNote(async (storage) => {
      const owner = new FactOwner(storage.sql);
      let reachable = false;
      const sent: string[] = [];
      const delivery = new FactDelivery(noteTitle, {
        sql: storage.sql, read, scheduleAlarm: () => Promise.resolve(),
        followers: () => [{ name: 'shelf', send: ({ key, version }) => {
          sent.push(key);
          return reachable ? Promise.resolve({ kind: 'applied', version }) : Promise.reject(new Error('shelf unreachable'));
        } }],
      });
      owner.touch(noteTitle, 'a');
      owner.touch(noteTitle, 'b');
      // `a` is sent before any run reviewed it; its outage dates a retry, so the write's run that follows sends only `b`.
      await delivery.deliverKey('a');
      await delivery.deliver();
      expect(sent).toEqual(['a', 'b']);

      await delivery.deliverKey('a');
      expect(sent).toEqual(['a', 'b', 'a']);
      expect(delivery.isDue(Date.now())).toBe(false);

      reachable = true;
      expect(await delivery.deliverKey('a')).toEqual([{ key: 'a', follower: 'shelf', delivered: { kind: 'applied', version: owner.version(noteTitle, 'a') } }]);
      expect(sent).toEqual(['a', 'b', 'a', 'a']);
      expect(delivery.owes('a', 'shelf')).toBe(false);
      expect(delivery.owes('b', 'shelf')).toBe(true);
    });
  });
});

describe('what a delivery still owes', () => {
  /** A delivery to `shelf`, which is down for the keys in `down`. */
  function shelfDelivery(storage: DurableObjectStorage, down: Set<string>) {
    return new FactDelivery(noteTitle, {
      sql: storage.sql, read, scheduleAlarm: () => Promise.resolve(),
      followers: () => [{ name: 'shelf', send: ({ key, version }) =>
        down.has(key) ? Promise.reject(new Error('shelf unreachable')) : Promise.resolve({ kind: 'applied', version }) }],
    });
  }

  it('lists a changed key, an asked-for lane and a lane in backoff with its next try, and nothing once all are answered', async () => {
    await inNote(async (storage) => {
      const owner = new FactOwner(storage.sql);
      const down = new Set(['b']);
      const delivery = shelfDelivery(storage, down);
      const taken = owner.touch(noteTitle, 'a');
      const c = owner.touch(noteTitle, 'c');
      await delivery.deliver();
      const b = owner.touch(noteTitle, 'b');
      await delivery.deliver();
      const retry = delivery.nextAt(Date.now());
      const a = owner.touch(noteTitle, 'a');
      owner.ask(noteTitle, 'c', 'shelf');

      expect(delivery.owed()).toEqual([
        { key: 'a', follower: 'shelf', owed: a, answered: taken, nextAt: 0 },
        { key: 'c', follower: 'shelf', owed: c, answered: null, nextAt: 0 },
        { key: 'b', follower: 'shelf', owed: b, answered: null, nextAt: retry },
      ]);

      down.clear();
      await delivery.deliverDue(Date.now() + 60_000);
      expect(delivery.owed()).toEqual([]);
    });
  });

  it('logs a failed try with how long its lane has failed and its next try, or that the start is not known after eviction', async () => {
    await inNote(async (storage) => {
      const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
      const lastLine = () => String(logged.mock.lastCall?.[0]);
      new FactOwner(storage.sql).touch(noteTitle, 'b');
      const delivery = shelfDelivery(storage, new Set(['b']));
      await delivery.deliver();
      const [first] = delivery.owed();
      expect(lastLine()).toContain('shelf unreachable');
      expect(lastLine()).toMatch(/failing for \d+ s/);
      expect(lastLine()).toContain(`next try at ${new Date(first?.nextAt ?? 0).toISOString()}`);

      // The object evicted: a new delivery over the same storage finds the lane dated, by a send it did not see.
      const restarted = shelfDelivery(storage, new Set(['b']));
      await restarted.deliverDue(Date.now() + 60_000);
      const [again] = restarted.owed();
      expect(lastLine()).toContain('not known');
      expect(lastLine()).not.toMatch(/failing for \d+ s/);
      expect(lastLine()).toContain(`next try at ${new Date(again?.nextAt ?? 0).toISOString()}`);

      // Evicted again, and the shelf asks: the ask starts the lane's new life, and the count with the try after it.
      const asked = shelfDelivery(storage, new Set(['b']));
      new FactOwner(storage.sql).ask(noteTitle, 'b', 'shelf');
      await asked.deliver();
      expect(lastLine()).toMatch(/failing for \d+ s/);
    });
  });

  it('lists a lane whose first send is in flight as tried now, not as a retry', async () => {
    await inNote(async (storage) => {
      let answer = (): void => undefined;
      const answered = new Promise<void>((resolve) => { answer = resolve; });
      const delivery = new FactDelivery(noteTitle, {
        sql: storage.sql, read, scheduleAlarm: () => Promise.resolve(),
        followers: () => [{ name: 'shelf', send: async ({ version }) => { await answered; return { kind: 'applied', version }; } }],
      });
      const owed = new FactOwner(storage.sql).touch(noteTitle, 'a');
      const running = delivery.deliver();
      // The send's retry is dated before it leaves.
      await vi.waitUntil(() => storage.sql.exec('SELECT due FROM fact_cursor WHERE due > 0').toArray().length === 1);
      expect(delivery.owed()).toEqual([{ key: 'a', follower: 'shelf', owed, answered: null, nextAt: 0 }]);
      answer();
      await running;
      expect(delivery.owed()).toEqual([]);
    });
  });
});
