/*
 * Explicit-state search over every order of an effect of many keys run by the real `EffectDelivery`, over the object's
 * own SQLite: work is recorded under a key (one-time work: a key already held is not numbered again), a delivery run
 * starts, each send arrives and is answered done, gone or refused, or fails (an outage), the object stops with sends in
 * flight (their answers are lost), and the alarm wakes at the earliest retry. Once a key is answered the holder forgets
 * it, as an object that keeps no row for work done; a holder may also ask to forget any key at any moment. The class
 * keeps its retries and sends in flight in memory, so each state is rebuilt by replaying its path on a fresh object.
 * Promises:
 *   converge: from every reachable state, with no more failures, the alarm's runs come to rest with every recorded key
 *     answered, nothing owed, and no row left of an answered key;
 *   independent: a key owed with no send in flight and no outage since its last answer (a send a stop cut off counts
 *     as one) is due now, whatever another key's outages;
 *   kept: a key recorded and not yet answered is owed: it is never forgotten unanswered;
 *   refused once: no key is sent a version again after its refusal of that version was heard.
 * Mutants are made by editing the production source and rerunning this file.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { newer, ZERO_VERSION, type Version } from '../src/core';
import { DELIVERY_RUN_LANES } from '../src/delivery';
import { EffectDelivery, defineEffect, effectKey, type EffectAnswer } from '../src/effect';
import { defineFact } from '../src/fact';
import { FactOwner } from '../src/owner';
import { sqliteStorage } from './fixtures/sqlite-storage';

const KEYS = ['k1', 'k2'] as const;
type Key = (typeof KEYS)[number];
const START = 1_000_000;
const FOLLOWER = 'effect:run';

const signInEnd = defineFact({ name: 'work.recorded', shape: z.string() });

type Budget = { records: number; outages: number; refusals: number; gones: number; stops: number; forgets: number };
type Outcome = 'done' | 'gone' | 'refuse' | 'outage';
type Event =
  | { kind: 'record'; key: Key }
  | { kind: 'deliver' }
  | { kind: 'alarm' }
  | { kind: 'arrive'; index: number; outcome: Outcome }
  | { kind: 'forget'; key: Key }
  | { kind: 'stop' };

type Send = { key: string; version: Version; instance: number; reply: (answer: EffectAnswer | Error) => void };

const isKey = (key: string): key is Key => KEYS.some((known) => known === key);

/** One object rebuilt from a path: its SQLite, the live delivery, the sends in flight and what was answered. */
class World {
  readonly sql = sqliteStorage();
  readonly owner = new FactOwner(this.sql);
  now = START;
  instance = 0;
  delivery: EffectDelivery<'work.recorded', string>;
  sends: Send[] = [];
  /** Keys recorded and not answered since, by the live object. */
  pending = new Set<Key>();
  /** Per key: an outage since its last answer. */
  failed = { k1: false, k2: false };
  /** Per key: the version whose refusal the live object heard, which it must never send again. */
  refusedHeard: Record<Key, Version | null> = { k1: null, k2: null };
  breaches: string[] = [];

  constructor() {
    FactOwner.install(this.sql);
    FactOwner.installDeliveryIndex(this.sql);
    this.delivery = this.start();
  }

  private start(): EffectDelivery<'work.recorded', string> {
    const instance = this.instance;
    const effect = defineEffect(signInEnd, {
      name: 'run',
      run: (envelope, idempotencyKey) => new Promise<EffectAnswer>((resolve, reject) => {
        const { key } = envelope;
        if (idempotencyKey !== effectKey(signInEnd.name, key, envelope.version)) this.breaches.push(`key: ${idempotencyKey} names no version`);
        const refused = isKey(key) ? this.refusedHeard[key] : null;
        if (refused !== null && !newer(envelope.version, refused)) this.breaches.push(`refused once: ${key} sent ${JSON.stringify(envelope.version)} again after refusing it`);
        this.sends.push({ key, version: envelope.version, instance, reply: (answer) => (answer instanceof Error ? reject(answer) : resolve(answer)) });
      }),
    });
    const delivery: EffectDelivery<'work.recorded', string> = new EffectDelivery(effect, {
      sql: this.sql, read: (key) => key, scheduleAlarm: () => Promise.resolve(),
      answered: (key) => {
        delivery.forget(key);
      },
    });
    return delivery;
  }

  async apply(event: Event): Promise<void> {
    vi.setSystemTime(this.now);
    switch (event.kind) {
      case 'record': this.record(event.key); break;
      case 'deliver': void this.delivery.deliver(); break;
      case 'alarm': {
        const at = this.delivery.nextAt(this.now);
        if (at !== null) this.now = Math.max(this.now, at);
        vi.setSystemTime(this.now);
        void this.delivery.deliverDue(this.now);
        break;
      }
      case 'arrive': this.arrive(event.index, event.outcome); break;
      case 'forget': this.delivery.forget(event.key); break;
      case 'stop':
        // A send the stop cut off goes unheard, as an outage: its lane waits for the retry dated before it left.
        for (const send of this.sends) if (send.instance === this.instance && isKey(send.key)) this.failed[send.key] = true;
        this.instance += 1;
        this.delivery = this.start();
        break;
    }
    await settle();
    this.checkKept();
  }

  /** One-time work: a key the object holds a version of is the same work, so it owes nothing new. */
  private record(key: Key): void {
    const held = this.owner.version(signInEnd, key);
    if (held.gen === ZERO_VERSION.gen && held.seq === ZERO_VERSION.seq) {
      this.owner.touch(signInEnd, key);
      this.refusedHeard[key] = null;
    }
    if (this.owes(key)) this.pending.add(key);
  }

  private arrive(index: number, outcome: Outcome): void {
    const [send] = this.sends.splice(index, 1);
    if (send === undefined) throw new Error(`no send at ${index}`);
    if (send.instance !== this.instance) return;
    if (!isKey(send.key)) throw new Error(`the search answers ${send.key}, a key it never records`);
    if (outcome === 'outage') {
      this.failed[send.key] = true;
      send.reply(new Error('unreached'));
      return;
    }
    this.failed[send.key] = false;
    this.pending.delete(send.key);
    if (outcome === 'refuse') this.refusedHeard[send.key] = send.version;
    send.reply(outcome === 'done' ? { kind: 'done' } : { kind: outcome === 'gone' ? 'gone' : 'refused', reason: outcome });
  }

  owes(key: Key): boolean {
    return this.owner.owes(signInEnd, key, FOLLOWER);
  }

  private checkKept(): void {
    for (const key of this.pending) {
      if (!this.owes(key)) this.breaches.push(`kept: ${key} was recorded and never answered, and is owed nothing`);
    }
  }

  checkIndependent(): void {
    for (const key of KEYS) {
      const inFlight = this.sends.some((send) => send.key === key && send.instance === this.instance);
      if (this.owes(key) && !inFlight && !this.failed[key] && !this.delivery.isDue(this.now)) {
        this.breaches.push(`independent: ${key} is owed, never failed, and nothing is due at ${this.now - START}`);
      }
    }
  }

  /** No more failures: what is in flight arrives done, and the alarm runs until nothing is owed. */
  async rest(): Promise<string | null> {
    for (let round = 0; round < 30; round += 1) {
      if (this.sends.length > 0) await this.apply({ kind: 'arrive', index: 0, outcome: 'done' });
      else if (this.delivery.nextAt(this.now) !== null) await this.apply({ kind: 'alarm' });
      else break;
    }
    if (this.pending.size > 0) return `converge: ${[...this.pending].join(', ')} recorded and never answered at rest`;
    if (this.delivery.owes()) return 'converge: owed at rest';
    const rows = this.sql.exec('SELECT key FROM fact_version UNION ALL SELECT key FROM fact_cursor').toArray();
    if (rows.length > 0) return `converge: rows of answered keys left at rest: ${JSON.stringify(rows)}`;
    return null;
  }

  /** What the next steps can tell apart: the tables, the sends, the answers, and the alarm relative to now. */
  key(budget: Budget): string {
    const versions = this.sql.exec('SELECT key, gen, seq FROM fact_version ORDER BY key').toArray();
    const cursors = this.sql.exec('SELECT key, life, gen, seq FROM fact_cursor ORDER BY key').toArray();
    const sends = this.sends.map(({ key, version, instance }) => [key, version.seq, instance === this.instance]);
    const next = this.delivery.nextAt(this.now);
    return JSON.stringify([versions, cursors, sends, [...this.pending].sort(), this.failed, this.refusedHeard, next === null ? null : next - this.now, budget]);
  }
}

/** Lets every promise the last event resolved run to its next wait. */
async function settle(): Promise<void> {
  for (let tick = 0; tick < 4; tick += 1) await new Promise((resolve) => setImmediate(resolve));
}

function moves(world: World, budget: Budget): { event: Event; budget: Budget }[] {
  const next: { event: Event; budget: Budget }[] = [];
  if (budget.records > 0) for (const key of KEYS) next.push({ event: { kind: 'record', key }, budget: { ...budget, records: budget.records - 1 } });
  if (world.delivery.owes()) next.push({ event: { kind: 'deliver' }, budget }, { event: { kind: 'alarm' }, budget });
  world.sends.forEach((_, index) => {
    next.push({ event: { kind: 'arrive', index, outcome: 'done' }, budget });
    if (budget.outages > 0) next.push({ event: { kind: 'arrive', index, outcome: 'outage' }, budget: { ...budget, outages: budget.outages - 1 } });
    if (budget.refusals > 0) next.push({ event: { kind: 'arrive', index, outcome: 'refuse' }, budget: { ...budget, refusals: budget.refusals - 1 } });
    if (budget.gones > 0) next.push({ event: { kind: 'arrive', index, outcome: 'gone' }, budget: { ...budget, gones: budget.gones - 1 } });
  });
  if (budget.forgets > 0) for (const key of KEYS) next.push({ event: { kind: 'forget', key }, budget: { ...budget, forgets: budget.forgets - 1 } });
  if (budget.stops > 0) next.push({ event: { kind: 'stop' }, budget: { ...budget, stops: budget.stops - 1 } });
  return next;
}

async function replay(path: readonly Event[]): Promise<World> {
  const world = new World();
  for (const event of path) await world.apply(event);
  return world;
}

async function search(budget: Budget): Promise<{ states: number; broken: string | null }> {
  const seen = new Set<string>();
  const queue: { path: Event[]; budget: Budget }[] = [{ path: [], budget }];
  for (let head = 0; head < queue.length; head += 1) {
    const node = queue[head];
    if (node === undefined) continue;
    const world = await replay(node.path);
    const key = world.key(node.budget);
    if (seen.has(key)) continue;
    seen.add(key);
    world.checkIndependent();
    const trace = node.path.map((event) => JSON.stringify(event)).join('\n  ');
    if (world.breaches.length > 0) return { states: seen.size, broken: `${trace}\n  => ${world.breaches[0]}` };
    for (const move of moves(world, node.budget)) queue.push({ path: [...node.path, move.event], budget: move.budget });
    const atRest = await world.rest();
    const broken = atRest ?? world.breaches[0] ?? null;
    if (broken !== null) return { states: seen.size, broken: `${trace}\n  => ${broken}` };
  }
  return { states: seen.size, broken: null };
}

const WORLDS = {
  'two keys, a repeat, an outage on one and a stop mid-send': { records: 3, outages: 1, refusals: 0, gones: 0, stops: 1, forgets: 0 },
  'two keys, two outages': { records: 2, outages: 2, refusals: 0, gones: 0, stops: 0, forgets: 0 },
  'a refusal, a gone, an outage and a stop': { records: 3, outages: 1, refusals: 1, gones: 1, stops: 1, forgets: 0 },
  'a forget asked at any moment, with an outage and a stop': { records: 2, outages: 1, refusals: 0, gones: 0, stops: 1, forgets: 1 },
} satisfies Record<string, Budget>;

describe('an effect of many keys, every order', () => {
  beforeAll(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.spyOn(Math, 'random').mockReturnValue(0.5);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
  });
  afterAll(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it.each(Object.entries(WORLDS))('answers every key once owed, one never holding up another: %s', async (name, budget) => {
    const { states, broken } = await search(budget);
    expect(broken).toBeNull();
    expect(states, name).toBeGreaterThan(100);
  }, 600_000);

  it('sends a bounded number of keys in one run and owes the rest to the next, due at once', async () => {
    const world = new World();
    const keys = Array.from({ length: DELIVERY_RUN_LANES + 8 }, (_, index) => `end-${index}`);
    for (const key of keys) world.owner.touch(signInEnd, key);
    vi.setSystemTime(world.now);
    void world.delivery.deliver();
    await settle();
    expect(world.sends).toHaveLength(DELIVERY_RUN_LANES);
    expect(world.delivery.nextAt(world.now)).toBe(world.now);
  });
});
