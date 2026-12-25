/*
 * Explicit-state search over every order of one key's life: deliveries claim it, a delivery with no claim stores its
 * outcome, another key is received (which prunes what has expired), time passes the lease and then the keeping, and each
 * claim ever given is finished or released at any moment, again and again, since a lost reply makes its holder call
 * again. A holder that died is one that never calls. The receiver is made anew for every event, so the object may restart
 * between any two. Promises:
 *   alone: the key is given only when every earlier holder let go or outstayed its lease;
 *   once: the first answer is the key's until it expires, and every delivery before that is told it;
 *   kept: a finish within `keepMs` of its claim is refused only when the key was answered, released or given to another
 *     since, and one after it always, whatever other keys were received;
 *   free: a delivery waits only for a holder that is still at work, and one that comes after every lease gets the key.
 * The engine is the real `../src/receive` over SQLite; each variant breaks one of its statements.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { RECEIPT_TABLE, Receiver, type Claim } from '../src/receive';
import { sqliteStorage } from './fixtures/sqlite-storage';

const LEASE = 2;
const KEEP = 3;
const REQUEST = { key: 'order', fingerprint: 'one site' };
const ANOTHER = { key: 'another order', fingerprint: 'another site' };

type Row = { scope: string; key: string; fingerprint: string; token: string | null; lease_until: number | null; outcome: string | null; expires_at: number };
/** `letGo`: its holder has called finish or release at least once, so it is no longer at work. */
type Given = { claim: Claim; until: number; letGo: boolean };
/** `answer` is what the first delivery told `fresh` was told; `holder` the last claim given, until released. Each expires. */
type World = {
  now: number; row: Row | null; given: Given[]; stores: number;
  holder: { by: number; until: number } | null;
  answer: { text: string; until: number } | null;
};
type Event = { kind: 'claim' } | { kind: 'store' } | { kind: 'another' } | { kind: 'tick' } | { kind: 'finish' | 'release'; by: number };
type Bounds = { claims: number; stores: number; ticks: number };
/** Rewrites one statement of the engine, at the time it runs. */
type Variant = (query: string, now: number) => string;

const VARIANTS = {
  /** A finish ends whatever claim the key holds. */
  finishAnyClaim: (query) => (/^(SELECT 1|UPDATE)/.test(query) ? query.replace('token = ?', '? IS NOT NULL AND token IS NOT NULL') : query),
  /** A repeated release deletes a newer delivery's claim. */
  releaseAnyClaim: (query) => (query.startsWith('DELETE') ? query.replace('token = ?', '? IS NOT NULL AND token IS NOT NULL') : query),
  /** A release repeated after a finish deletes the answer. */
  releaseAnswer: (query) => (query.startsWith('DELETE') ? query.replace('token = ?', '(token = ? OR token IS NULL)') : query),
  /** A late finish is refused though nobody took the key, as Cato 0.6 did. */
  refuseLateFinish: (query, now) => (query.startsWith('SELECT 1') ? `${query} AND lease_until > ${now}` : query),
  /** A finish past `keepMs` commits if no other key was received meanwhile. */
  finishExpired: (query) => (query.startsWith('SELECT 1') ? query.replace('expires_at > ?', '? IS NOT NULL') : query),
  /** A delivery takes the key from a holder still at work. */
  ignoreLease: (query) => (query.startsWith('SELECT fingerprint') ? query.replace('lease_until', '0 AS lease_until') : query),
} satisfies Record<string, Variant>;

const storage = sqliteStorage();
storage.exec(RECEIPT_TABLE);

let clock = 0;
beforeAll(() => { vi.spyOn(Date, 'now').mockImplementation(() => clock); });
afterAll(() => { vi.restoreAllMocks(); });

function receiver(variant: Variant) {
  const sql: SqlStorage = {
    exec: (query, ...bindings: SqlStorageValue[]) => storage.exec(variant(query, clock), ...bindings),
    databaseSize: 0, Cursor: storage.Cursor, Statement: storage.Statement,
  };
  return new Receiver({ sql, transactionSync: (run) => run() }, { scope: 'setup', keepMs: KEEP, outcome: z.string() });
}

function load({ now, row }: World): void {
  clock = now;
  storage.exec('DELETE FROM cato_receipt');
  if (row !== null) {
    storage.exec('INSERT INTO cato_receipt (scope, key, fingerprint, token, lease_until, outcome, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
      row.scope, row.key, row.fingerprint, row.token, row.lease_until, row.outcome, row.expires_at);
  }
}

/** Time passes; an answer or a claim that has expired is nobody's. */
function at(world: World, now: number): World {
  const standing = <T extends { until: number }>(held: T | null) => (held !== null && held.until > now ? held : null);
  return { ...world, now, holder: standing(world.holder), answer: standing(world.answer) };
}

/** The world after the event, or the promise the engine's answer broke. */
function step(world: World, event: Event, variant: Variant): World | string {
  if (event.kind === 'tick') return at(world, world.now + 1);
  load(world);
  const engine = receiver(variant);
  const until = world.now + KEEP;
  const after = (change: Partial<World>): World => ({
    ...world, ...change, row: storage.exec<Row>('SELECT * FROM cato_receipt WHERE key = ?', REQUEST.key).toArray()[0] ?? null,
  });
  if (event.kind === 'another') {
    engine.receive(ANOTHER, () => 'another');
    return after({});
  }
  const atWork = world.given.some((one) => !one.letGo && one.until > world.now);

  if (event.kind === 'claim' || event.kind === 'store') {
    const stores = world.stores + (event.kind === 'store' ? 1 : 0);
    const told = event.kind === 'claim' ? engine.claim(REQUEST, LEASE) : engine.receive(REQUEST, () => `refused ${stores}`);
    if (told.kind === 'conflict') return 'the same intent was told conflict';
    if (told.kind === 'replay') return told.outcome === world.answer?.text ? after({ stores }) : `once: told ${told.outcome}, answered ${world.answer?.text}`;
    if (world.answer !== null) return `once: told ${told.kind} after the key was answered ${world.answer.text}`;
    if (told.kind === 'pending') return atWork ? after({ stores }) : 'free: told to wait with nobody at work';
    if (atWork) return `alone: told ${told.kind} while another holder is at work`;
    if (told.kind === 'fresh') return after({ stores, answer: { text: told.outcome, until } });
    return after({
      holder: { by: world.given.length, until },
      given: [...world.given, { claim: told.claim, until: world.now + LEASE, letGo: false }],
    });
  }

  const given = world.given.map((one, by) => (by === event.by ? { ...one, letGo: true } : one));
  const claim = world.given[event.by]?.claim;
  if (claim === undefined) throw new Error(`no claim ${event.by}`);
  const holds = world.answer === null && world.holder?.by === event.by;
  if (event.kind === 'release') {
    engine.release(claim);
    return after({ given, holder: holds ? null : world.holder });
  }
  const told = engine.finish(claim, () => `run ${event.by}`);
  if (told.kind === 'stale') return holds ? `kept: the finish of run ${event.by} was refused though nobody took the key` : after({ given });
  if (!holds) return `once: run ${event.by} finished a key it no longer held`;
  return after({ given, answer: { text: told.outcome, until } });
}

function moves(world: World, bounds: Bounds): Event[] {
  const next: Event[] = world.given.flatMap((_, by) => [{ kind: 'finish', by } as const, { kind: 'release', by } as const]);
  next.push({ kind: 'another' });
  if (world.given.length < bounds.claims) next.push({ kind: 'claim' });
  if (world.stores < bounds.stores) next.push({ kind: 'store' });
  if (world.now < bounds.ticks) next.push({ kind: 'tick' });
  return next;
}

/** Once every lease has passed, the next delivery is told the answer or runs and leaves one. */
function settles(world: World, variant: Variant): string | null {
  const claimed = step(at(world, world.now + LEASE), { kind: 'claim' }, variant);
  if (typeof claimed === 'string') return claimed;
  if (claimed.answer !== null) return null;
  const finished = step(claimed, { kind: 'finish', by: claimed.given.length - 1 }, variant);
  if (typeof finished === 'string') return finished;
  return finished.answer === null ? 'free: the last delivery left the key unanswered' : null;
}

/** Tokens are random: two worlds alike but for them are one. */
function keyOf(world: World): string {
  return world.given.reduce((text, { claim }, by) => text.replaceAll(claim.token, `claim ${by}`), JSON.stringify(world));
}

function search(bounds: Bounds, variant: Variant) {
  const start: World = { now: 0, row: null, given: [], holder: null, answer: null, stores: 0 };
  const seen = new Set([keyOf(start)]);
  const queue: { world: World; story: string[] }[] = [{ world: start, story: [] }];
  for (const { world, story } of queue) {
    const unsettled = settles(world, variant);
    if (unsettled !== null) return { states: seen.size, broken: [...story, unsettled].join('\n  ') };
    for (const event of moves(world, bounds)) {
      const next = step(world, event, variant);
      const told = [...story, JSON.stringify(event)];
      if (typeof next === 'string') return { states: seen.size, broken: [...told, next].join('\n  ') };
      const key = keyOf(next);
      if (seen.has(key)) continue;
      seen.add(key);
      queue.push({ world: next, story: told });
    }
  }
  return { states: seen.size, broken: null };
}

const BOUNDS: Bounds = { claims: 3, stores: 1, ticks: KEEP + LEASE };

describe('one key, every order of claims, answers, repeats and time', () => {
  it('is held by one at a time, answered once, and never left waiting for nobody', () => {
    const { states, broken } = search(BOUNDS, (query) => query);
    console.log(`receive: ${states} states`);
    expect(broken).toBeNull();
  });

  it.each(Object.entries(VARIANTS))('breaks when %s replaces the engine’s statement', (name, variant) => {
    const { states, broken } = search(BOUNDS, variant);
    console.log(`${name}: broken after ${states} states\n  ${broken}`);
    expect(broken).not.toBeNull();
  });
});
