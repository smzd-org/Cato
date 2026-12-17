/*
 * Explicit-state search over every order of one key delivered to two followers by the real `FactDelivery`, over the
 * object's own SQLite: the owner changes the key, a delivery run starts, each send arrives and is answered or fails
 * (an outage, or a refusal for good), the object stops with sends in flight (their answers are lost, the sends still
 * arrive), and the alarm wakes at the earliest retry. The class keeps its retries and sends in flight in memory, so
 * each state is rebuilt by replaying its path on a fresh object. Promises:
 *   converge: from every reachable state, with no more failures, the alarm's runs come to rest with each follower
 *     holding the key's latest version or having refused it, and nothing owed;
 *   independent: a follower owed with no send in flight and no outage since its last answer is due now, whatever
 *     the other follower's outages;
 *   refused once: no follower is sent a version again after its refusal of that version was settled.
 * Mutants are made by editing the production source and rerunning this file.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { answerDelivery, newer, type ApplyAnswer, type Version } from '../src/core';
import { FactDelivery, type DeliveryFollower } from '../src/delivery';
import { defineFact, type Envelope } from '../src/fact';
import { FactOwner } from '../src/owner';
import { sqliteStorage } from './fixtures/sqlite-storage';

const FOLLOWERS = ['a', 'b'] as const;
type Name = (typeof FOLLOWERS)[number];
const KEY = 'site';
const START = 1_000_000;

const siteVersion = defineFact({ name: 'site.version', shape: z.string() });

type Budget = { touches: number; outages: number; refusals: number; stops: number };
type Event =
  | { kind: 'touch' }
  | { kind: 'deliver' }
  | { kind: 'alarm' }
  | { kind: 'arrive'; index: number; outcome: 'answer' | 'outage' | 'refuse' }
  | { kind: 'stop' };

type Send = { to: Name; version: Version; life: number; instance: number; reply: (answer: ApplyAnswer | Error) => void };

/** One object rebuilt from a path: its SQLite, the live delivery, the sends in flight and what each follower holds. */
class World {
  readonly sql = sqliteStorage();
  readonly owner = new FactOwner(this.sql);
  now = START;
  instance = 0;
  delivery: FactDelivery<'site.version', string>;
  sends: Send[] = [];
  held: Record<Name, Version | null> = { a: null, b: null };
  /** Per follower: an outage since its last answer. */
  failed = { a: false, b: false };
  /** Per follower: the version whose refusal its live object heard, which it must never send again. */
  refusedHeard: Record<Name, Version | null> = { a: null, b: null };
  breaches: string[] = [];

  constructor() {
    FactOwner.install(this.sql);
    this.delivery = this.start();
  }

  private start(): FactDelivery<'site.version', string> {
    const instance = this.instance;
    const followers = FOLLOWERS.map((to): DeliveryFollower<'site.version', string> => ({
      name: to,
      send: (envelope: Envelope<'site.version', string>) => new Promise<ApplyAnswer>((resolve, reject) => {
        const refused = this.refusedHeard[to];
        if (refused !== null && !newer(envelope.version, refused)) this.breaches.push(`refused once: ${to} sent ${envelope.value} again after refusing it`);
        this.sends.push({
          to, version: envelope.version, life: envelope.life, instance,
          reply: (answer) => (answer instanceof Error ? reject(answer) : resolve(answer)),
        });
      }),
    }));
    return new FactDelivery(siteVersion, {
      sql: this.sql, keys: () => [KEY], read: () => JSON.stringify(this.owner.version(siteVersion, KEY)),
      followers: () => followers, scheduleAlarm: () => Promise.resolve(),
    });
  }

  async apply(event: Event): Promise<void> {
    vi.setSystemTime(this.now);
    switch (event.kind) {
      case 'touch': this.owner.touch(siteVersion, KEY); break;
      case 'deliver': void this.delivery.deliver(); break;
      case 'alarm': {
        const at = this.delivery.nextAt(this.now);
        if (at !== null) this.now = Math.max(this.now, at);
        vi.setSystemTime(this.now);
        void this.delivery.deliverDue(this.now);
        break;
      }
      case 'arrive': this.arrive(event.index, event.outcome); break;
      case 'stop':
        this.instance += 1;
        this.delivery = this.start();
        break;
    }
    await settle();
  }

  /** The follower takes the send by `answerDelivery`, fails, or refuses; only the live object hears the answer. */
  private arrive(index: number, outcome: 'answer' | 'outage' | 'refuse'): void {
    const [send] = this.sends.splice(index, 1);
    if (send === undefined) throw new Error(`no send at ${index}`);
    const live = send.instance === this.instance;
    if (outcome === 'outage') {
      if (live) this.failed[send.to] = true;
      if (live) send.reply(new Error('unreached'));
      return;
    }
    let answer: ApplyAnswer;
    if (outcome === 'refuse') answer = { kind: 'refused', reason: 'malformed' };
    else {
      const held = this.held[send.to];
      answer = answerDelivery({ version: held }, send.version);
      if (answer.kind === 'applied') this.held[send.to] = send.version;
    }
    if (!live) return;
    this.failed[send.to] = false;
    if (outcome === 'refuse') this.refusedHeard[send.to] = send.version;
    send.reply(answer);
  }

  owes(to: Name): boolean {
    return this.delivery.owes(KEY, to);
  }

  checkIndependent(): void {
    for (const to of FOLLOWERS) {
      const inFlight = this.sends.some((send) => send.to === to && send.instance === this.instance);
      if (this.owes(to) && !inFlight && !this.failed[to] && !this.delivery.isDue(this.now)) {
        this.breaches.push(`independent: ${to} is owed, never failed, and nothing is due at ${this.now - START}`);
      }
    }
  }

  /** No more failures: what is in flight arrives, and the alarm runs until nothing is owed. */
  async rest(): Promise<string | null> {
    for (let round = 0; round < 30; round += 1) {
      if (this.sends.length > 0) await this.apply({ kind: 'arrive', index: 0, outcome: 'answer' });
      else if (this.delivery.nextAt(this.now) !== null) await this.apply({ kind: 'alarm' });
      else break;
    }
    const latest = this.owner.version(siteVersion, KEY);
    for (const to of FOLLOWERS) {
      if (this.owes(to)) return `converge: ${to} still owed at rest`;
      const held = this.held[to];
      const refused = this.refusedHeard[to];
      const reached = (held !== null && !newer(latest, held)) || (refused !== null && !newer(latest, refused)) || latest.seq === 0;
      if (!reached) return `converge: ${to} holds ${JSON.stringify(held)} at rest, the key is at ${JSON.stringify(latest)}`;
    }
    return null;
  }

  /** What the next steps can tell apart: the tables, the sends, the followers, and the alarm relative to now. */
  key(budget: Budget): string {
    const cursors = this.sql.exec('SELECT follower, life, gen, seq FROM fact_cursor ORDER BY follower').toArray();
    const sends = this.sends.map(({ to, version, life, instance }) => [to, version.seq, life, instance === this.instance]);
    const next = this.delivery.nextAt(this.now);
    return JSON.stringify([this.owner.version(siteVersion, KEY), cursors, sends, this.held, this.failed, this.refusedHeard, next === null ? null : next - this.now, budget]);
  }
}

/** Lets every promise the last event resolved run to its next wait. */
async function settle(): Promise<void> {
  for (let tick = 0; tick < 3; tick += 1) await new Promise((resolve) => setImmediate(resolve));
}

function moves(world: World, budget: Budget): { event: Event; budget: Budget }[] {
  const next: { event: Event; budget: Budget }[] = [];
  if (budget.touches > 0) next.push({ event: { kind: 'touch' }, budget: { ...budget, touches: budget.touches - 1 } });
  if (FOLLOWERS.some((to) => world.owes(to))) next.push({ event: { kind: 'deliver' }, budget }, { event: { kind: 'alarm' }, budget });
  world.sends.forEach((_, index) => {
    next.push({ event: { kind: 'arrive', index, outcome: 'answer' }, budget });
    if (budget.outages > 0) next.push({ event: { kind: 'arrive', index, outcome: 'outage' }, budget: { ...budget, outages: budget.outages - 1 } });
    if (budget.refusals > 0) next.push({ event: { kind: 'arrive', index, outcome: 'refuse' }, budget: { ...budget, refusals: budget.refusals - 1 } });
  });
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
  'two changes, an outage and a stop mid-send': { touches: 2, outages: 1, refusals: 0, stops: 1 },
  'two changes, two outages': { touches: 2, outages: 2, refusals: 0, stops: 0 },
  'a refusal, an outage and a stop': { touches: 2, outages: 1, refusals: 1, stops: 1 },
} satisfies Record<string, Budget>;

describe('one key delivered to two followers, every order', () => {
  beforeAll(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
  });
  afterAll(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it.each(Object.entries(WORLDS))('brings both to the latest version, one never holding up the other: %s', async (name, budget) => {
    const { states, broken } = await search(budget);
    expect(broken).toBeNull();
    expect(states, name).toBeGreaterThan(300);
  }, 600_000);
});
