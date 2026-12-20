/*
 * Explicit-state search over every order of one key delivered to two followers by the real `FactDelivery`, over the
 * object's own SQLite and its one alarm: the owner changes the key and books the alarm for now (the event that makes
 * work books it), a request changes the key and delivers it in the same call, booking nothing itself (as Mailupt's
 * address move does), a delivery run starts, each send arrives and is answered (taken, or refused for good on the
 * follower's own state) or fails (an outage, or `unreadable` from a follower still on a release that cannot read it,
 * whose later answers are its fixed release's),
 * the object stops with sends in flight (their answers are lost, the sends still arrive; an alarm run cut short runs
 * again, as Durable Objects retry it), and the alarm fires: its handler runs `deliverDue`, then books `nextAt`, as the
 * holder contract asks of every alarm. The holder books as SMZD's do, never later than it is booked, after a storage
 * read's wait (their `getAlarm`), so a send issued before the booking resolves leaves first. The class keeps its retries and sends in flight in memory, so each state is rebuilt by
 * replaying its path on a fresh object. A lane's retry is the backoff since its first send unanswered (`since`, lost on
 * a stop), or now for an owed lane never tried. The object starts from fresh tables, or from tables upgraded over more
 * keys than one run's cap that both followers answered through 0.1's owner path, or from those after a stay on 0.1
 * that numbered and answered each key again: either way those keys are current and unreviewed. In one world follower b
 * joins the delivery later (a release that adds it), and a's holder forgets the key as it would once a answers (naming
 * a, as an effect's forget did in 0.2.0), so a forget can land before b's first review, when b holds no row. Promises:
 *   booked before it leaves: as a send leaves, the alarm is booked at or before that lane's retry;
 *   not early: no send leaves before its lane's retry, whichever call runs the delivery;
 *   kept: a forget drops the key only while no follower the delivery names is owed it;
 *   none unbooked: after every step, each owed lane has the alarm booked at or before its retry, or an alarm run under
 *     way;
 *   no booking without a send: a call that sends nothing books nothing (a holder whose booking plans other work, as
 *     Mailupt's roster does mid-run, would be pinned to now);
 *   converge: from every reachable state, with no more failures and only the booked alarm waking the object, each
 *     follower comes to hold the key's latest version, a version it could not read included, or to have refused it, and
 *     nothing is owed;
 *   independent: a follower owed with no send in flight and no outage or unread send since its last answer (a send a stop
 *     cut off counts as one) is due now, whatever the other follower's;
 *   refused once: no follower is sent a version again after its refusal of that version was settled.
 * Mutants are made by editing the production source and rerunning this file.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { answerDelivery, newer, type ApplyAnswer, type Version } from '../src/core';
import { DELIVERY_RUN_LANES, FactDelivery, type DeliveredTo, type DeliveryFollower } from '../src/delivery';
import { defineFact, type Envelope } from '../src/fact';
import { FactOwner } from '../src/owner';
import { sqliteStorage } from './fixtures/sqlite-storage';

const FOLLOWERS = ['a', 'b'] as const;
type Name = (typeof FOLLOWERS)[number];
const KEY = 'site';
const START = 1_000_000;

const siteVersion = defineFact({ name: 'site.version', shape: z.string() });

/** One key more than a run's cap, answered before the walk starts. */
const OLD_KEYS = DELIVERY_RUN_LANES + 1;

type History = 'fresh' | 'upgraded' | 'back from 0.1';
/** `joins`: 1 while b is yet to join the delivery, 0 where it is named from the start. */
type Budget = { touches: number; outages: number; unreadable: number; refusals: number; stops: number; joins: number; forgets: number };
type Event =
  | { kind: 'touch' }
  | { kind: 'change' }
  | { kind: 'deliver' }
  | { kind: 'fire' }
  | { kind: 'arrive'; index: number; outcome: 'answer' | 'outage' | 'unreadable' | 'refuse' }
  | { kind: 'stop' }
  | { kind: 'join' }
  | { kind: 'forget' };

type Send = { to: Name; version: Version; life: number; instance: number; reply: (answer: ApplyAnswer | Error) => void };

/** One object rebuilt from a path: its SQLite, its alarm, the live delivery, the sends in flight and what each follower holds. */
class World {
  readonly sql = sqliteStorage();
  readonly owner = new FactOwner(this.sql);
  now = START;
  instance = 0;
  delivery: FactDelivery<'site.version', string>;
  sends: Send[] = [];
  /** The object's one alarm, as stored. */
  alarm: number | null = null;
  /** An alarm handler of the live object is running: should the object stop, the alarm runs again. */
  alarmRunning = false;
  /** How often the delivery called the holder's `scheduleAlarm`. */
  bookings = 0;
  held: Record<Name, Version | null> = { a: null, b: null };
  /** Per follower: an outage or unread send since its last answer. */
  failed = { a: false, b: false };
  /** Per follower: when its first send since its last answer left (the backoff's start, lost on a stop). */
  since: Record<Name, number | null> = { a: null, b: null };
  /** Per follower: the retry of its last send not answered. */
  retryAt: Record<Name, number | null> = { a: null, b: null };
  /** Per follower: the version whose refusal its live object heard, which it must never send again. */
  refusedHeard: Record<Name, Version | null> = { a: null, b: null };
  breaches: string[] = [];

  /** `joined`: b is named by the delivery, from the start or once it joined. */
  constructor(public joined: boolean) {
    FactOwner.install(this.sql);
    this.delivery = this.start();
  }

  /** The followers the delivery names now. */
  named(): readonly Name[] {
    return this.joined ? FOLLOWERS : ['a'];
  }

  /** The tables the walk starts from: the index is laid after what 0.1 answered, and a stay on 0.1 answers it all again. */
  async lay(history: History): Promise<void> {
    if (history !== 'fresh') await this.answerBy01();
    FactOwner.installDeliveryIndex(this.sql);
    if (history !== 'back from 0.1') return;
    const answering = FOLLOWERS.map((name) => ({ name, send: ({ version }: Envelope<'site.version', string>) => Promise.resolve<ApplyAnswer>({ kind: 'applied', version }) }));
    const before = new FactDelivery(siteVersion, { sql: this.sql, read: () => '', followers: () => answering, scheduleAlarm: () => Promise.resolve() });
    while (before.nextAt(this.now) !== null) await before.deliver();
    await this.answerBy01();
  }

  /** What 0.1 does for each old key: number it, send it to each follower, settle each cursor on the answer. */
  private async answerBy01(): Promise<void> {
    for (let index = 0; index < OLD_KEYS; index += 1) {
      this.owner.touch(siteVersion, `old-${index}`);
      for (const name of FOLLOWERS) {
        await this.owner.deliver(siteVersion, `old-${index}`, () => '', { name, send: ({ version }) => Promise.resolve({ kind: 'applied', version }) });
      }
    }
  }

  private start(): FactDelivery<'site.version', string> {
    const instance = this.instance;
    const followers = FOLLOWERS.map((to): DeliveryFollower<'site.version', string> => ({
      name: to,
      send: (envelope: Envelope<'site.version', string>) => new Promise<ApplyAnswer>((resolve, reject) => {
        this.leaves(to, envelope.version);
        this.sends.push({
          to, version: envelope.version, life: envelope.life, instance,
          reply: (answer) => (answer instanceof Error ? reject(answer) : resolve(answer)),
        });
      }),
    }));
    return new FactDelivery(siteVersion, {
      sql: this.sql, read: () => JSON.stringify(this.owner.version(siteVersion, KEY)),
      followers: () => followers.filter(({ name }) => this.named().some((to) => to === name)),
      scheduleAlarm: () => {
        this.bookings += 1;
        return this.book();
      },
    });
  }

  /** The holder's booking: `nextAt` as it stands, then, after a storage read's wait, the stored alarm moved only earlier. */
  private async book(): Promise<void> {
    const at = this.delivery.nextAt(Date.now());
    await new Promise((resolve) => setImmediate(resolve));
    if (at !== null && (this.alarm === null || at < this.alarm)) this.alarm = at;
  }

  /** A send leaves: its retry is the backoff since the lane's first unanswered send, and the alarm must be at or before it. */
  private leaves(to: Name, version: Version): void {
    const refused = this.refusedHeard[to];
    if (refused !== null && !newer(version, refused)) this.breaches.push(`refused once: ${to} sent ${JSON.stringify(version)} again after refusing it`);
    const owedRetry = this.retryAt[to];
    if (owedRetry !== null && this.now < owedRetry) this.breaches.push(`not early: ${to}'s send left at ${this.at(this.now)}, before its retry at ${this.at(owedRetry)}`);
    const since = this.since[to] ?? this.now;
    const retry = this.datedRetry(to);
    if (retry < this.now + 2_000) this.breaches.push('send booked a rapid retry');
    if (this.alarm === null || this.alarm > retry) {
      this.breaches.push(`booked before it leaves: ${to}'s send left with the alarm at ${this.at(this.alarm)}, its retry at ${this.at(retry)}`);
    }
    this.since[to] = since;
    this.retryAt[to] = retry;
  }

  private datedRetry(to: Name): number {
    const { due } = this.sql.exec<{ due: number | null }>('SELECT due FROM fact_cursor WHERE fact = ? AND key = ? AND follower = ?', siteVersion.name, KEY, to).one();
    if (due === null || due <= this.now || due > this.now + 300_000) throw new Error(`${to} has no bounded retry`);
    return due;
  }

  async apply(event: Event): Promise<void> {
    vi.setSystemTime(this.now);
    switch (event.kind) {
      case 'touch':
        this.owner.touch(siteVersion, KEY);
        if (this.alarm === null || this.alarm > this.now) this.alarm = this.now;
        break;
      case 'change':
        this.owner.touch(siteVersion, KEY);
        this.watch(this.delivery.deliver());
        break;
      case 'deliver': this.watch(this.delivery.deliver()); break;
      case 'fire': this.fire(); break;
      case 'arrive': {
        const send = this.sends[event.index];
        this.arrive(event.index, event.outcome);
        if (send?.instance === this.instance && this.failed[send.to]) {
          await settle();
          // A late failure can move an expired retry forward. No later event may send before the new date.
          const retry = this.datedRetry(send.to);
          if (retry < (this.retryAt[send.to] ?? 0)) this.breaches.push('failure shortened the wait');
          this.retryAt[send.to] = retry;
        }
        break;
      }
      case 'stop':
        // A send the stop cut off goes unheard, as an outage: its lane waits for the retry dated before it left.
        for (const send of this.sends) if (send.instance === this.instance) this.failed[send.to] = true;
        this.instance += 1;
        this.delivery = this.start();
        this.since = { a: null, b: null };
        if (this.alarmRunning && (this.alarm === null || this.alarm > this.now)) this.alarm = this.now;
        this.alarmRunning = false;
        break;
      case 'join':
        // The release that names b books the alarm at its start, as the event that makes work does.
        this.joined = true;
        if (this.alarm === null || this.alarm > this.now) this.alarm = this.now;
        break;
      case 'forget': this.forget(); break;
    }
    await settle();
    this.checkBooked();
  }

  /** a's holder forgets the key: it may drop the key only while no follower the delivery names is owed it. */
  private forget(): void {
    const owed = this.named().filter((to) => this.owes(to));
    if (this.owner.forget(siteVersion, KEY) && owed.length > 0) this.breaches.push(`kept: the key was forgotten while ${owed.join(' and ')} was owed it`);
  }

  /** The alarm's handler: what is due, then its own booking of what is next. */
  private fire(): void {
    if (this.alarm === null) throw new Error('no alarm to fire');
    this.now = Math.max(this.now, this.alarm);
    vi.setSystemTime(this.now);
    this.alarm = null;
    this.alarmRunning = true;
    const instance = this.instance;
    const run = this.delivery.deliverDue(this.now);
    this.watch(run);
    void run.catch(() => undefined).then(async () => {
      if (instance !== this.instance) return;
      await this.book();
      this.alarmRunning = false;
    });
  }

  /** A call that resolves having sent nothing must have booked nothing. */
  private watch(call: Promise<DeliveredTo>): void {
    const before = this.bookings;
    void call.then((lanes) => {
      if (lanes.length === 0 && this.bookings !== before) this.breaches.push('no booking without a send: a call that sent nothing booked the alarm');
    }, () => undefined);
  }

  /**
   * The follower takes the send by `answerDelivery`, fails, cannot read it, or refuses it for good, the last two writing
   * nothing; only the live object hears the answer. An `unreadable` answer leaves the lane unanswered, its retry kept,
   * as an outage does; a refusal is an answer.
   */
  private arrive(index: number, outcome: 'answer' | 'outage' | 'unreadable' | 'refuse'): void {
    const [send] = this.sends.splice(index, 1);
    if (send === undefined) throw new Error(`no send at ${index}`);
    if (send.instance !== this.instance) {
      if (outcome === 'answer' && answerDelivery({ version: this.held[send.to] }, send.version).kind === 'applied') this.held[send.to] = send.version;
      return;
    }
    if (outcome === 'outage' || outcome === 'unreadable') {
      this.failed[send.to] = true;
      send.reply(outcome === 'outage' ? new Error('unreached') : { kind: 'unreadable', reason: 'does not decode' });
      return;
    }
    const answer: ApplyAnswer = outcome === 'refuse' ? { kind: 'refused', reason: 'held by another member' } : answerDelivery({ version: this.held[send.to] }, send.version);
    if (outcome === 'refuse') this.refusedHeard[send.to] = send.version;
    if (answer.kind === 'applied') this.held[send.to] = send.version;
    this.failed[send.to] = false;
    this.since[send.to] = null;
    this.retryAt[send.to] = null;
    send.reply(answer);
  }

  owes(to: Name): boolean {
    return this.delivery.owes(KEY, to);
  }

  private checkBooked(): void {
    if (this.alarmRunning) return;
    for (const to of this.named()) {
      const due = this.retryAt[to] ?? this.now;
      if (this.owes(to) && (this.alarm === null || this.alarm > due)) {
        this.breaches.push(`none unbooked: ${to} is owed from ${this.at(due)} with the alarm at ${this.at(this.alarm)}`);
      }
    }
  }

  checkIndependent(): void {
    for (const to of this.named()) {
      const inFlight = this.sends.some((send) => send.to === to && send.instance === this.instance);
      if (this.owes(to) && !inFlight && !this.failed[to] && !this.delivery.isDue(this.now)) {
        this.breaches.push(`independent: ${to} is owed, never failed, and nothing is due at ${this.at(this.now)}`);
      }
    }
  }

  /** No more failures: what is in flight arrives, and the booked alarm fires until nothing wakes the object. */
  async rest(): Promise<string | null> {
    for (let round = 0; round < 30; round += 1) {
      if (this.sends.length > 0) await this.apply({ kind: 'arrive', index: 0, outcome: 'answer' });
      else if (this.alarm !== null && !this.alarmRunning) await this.apply({ kind: 'fire' });
      else break;
    }
    const latest = this.owner.version(siteVersion, KEY);
    for (const to of this.named()) {
      if (this.owes(to)) return `converge: ${to} still owed at rest`;
      const held = this.held[to];
      const refused = this.refusedHeard[to];
      const reached = (held !== null && !newer(latest, held)) || (refused !== null && !newer(latest, refused)) || latest.seq === 0;
      if (!reached) return `converge: ${to} holds ${JSON.stringify(held)} at rest, the key is at ${JSON.stringify(latest)}`;
    }
    return null;
  }

  /** What the next steps can tell apart: the tables, the sends, the followers, the alarm and the retries relative to now. */
  key(budget: Budget): string {
    const cursors = this.sql.exec('SELECT follower, key, life, gen, seq, stamp, due - ? AS due FROM fact_cursor ORDER BY follower, key', this.now).toArray();
    const sends = this.sends.map(({ to, version, life, instance }) => [to, version.seq, life, instance === this.instance]);
    const next = this.delivery.nextAt(this.now);
    const times = [next, this.alarm, this.since.a, this.since.b, this.retryAt.a, this.retryAt.b].map((at) => (at === null ? null : at - this.now));
    return JSON.stringify([this.owner.version(siteVersion, KEY), cursors, sends, this.held, this.failed, this.refusedHeard, times, this.alarmRunning, budget]);
  }

  private at(time: number | null): string {
    return time === null ? 'none' : `+${time - START}`;
  }
}

/** Lets every promise the last event resolved run to its next wait. */
async function settle(): Promise<void> {
  for (let tick = 0; tick < 8; tick += 1) await new Promise((resolve) => setImmediate(resolve));
}

function moves(world: World, budget: Budget): { event: Event; budget: Budget }[] {
  const next: { event: Event; budget: Budget }[] = [];
  if (budget.touches > 0) {
    next.push({ event: { kind: 'touch' }, budget: { ...budget, touches: budget.touches - 1 } });
    next.push({ event: { kind: 'change' }, budget: { ...budget, touches: budget.touches - 1 } });
  }
  if (world.named().some((to) => world.owes(to))) next.push({ event: { kind: 'deliver' }, budget });
  if (world.alarm !== null && !world.alarmRunning) next.push({ event: { kind: 'fire' }, budget });
  world.sends.forEach((_, index) => {
    next.push({ event: { kind: 'arrive', index, outcome: 'answer' }, budget });
    if (budget.outages > 0) next.push({ event: { kind: 'arrive', index, outcome: 'outage' }, budget: { ...budget, outages: budget.outages - 1 } });
    if (budget.unreadable > 0) next.push({ event: { kind: 'arrive', index, outcome: 'unreadable' }, budget: { ...budget, unreadable: budget.unreadable - 1 } });
    if (budget.refusals > 0) next.push({ event: { kind: 'arrive', index, outcome: 'refuse' }, budget: { ...budget, refusals: budget.refusals - 1 } });
  });
  if (budget.stops > 0) next.push({ event: { kind: 'stop' }, budget: { ...budget, stops: budget.stops - 1 } });
  if (budget.joins > 0) next.push({ event: { kind: 'join' }, budget: { ...budget, joins: budget.joins - 1 } });
  if (budget.forgets > 0) next.push({ event: { kind: 'forget' }, budget: { ...budget, forgets: budget.forgets - 1 } });
  return next;
}

async function replay(history: History, joinsLater: boolean, path: readonly Event[]): Promise<World> {
  const world = new World(!joinsLater);
  await world.lay(history);
  for (const event of path) await world.apply(event);
  return world;
}

async function search({ history, budget }: { history: History; budget: Budget }): Promise<{ states: number; broken: string | null }> {
  const seen = new Set<string>();
  const queue: { path: Event[]; budget: Budget }[] = [{ path: [], budget }];
  for (let head = 0; head < queue.length; head += 1) {
    const node = queue[head];
    if (node === undefined) continue;
    const world = await replay(history, budget.joins > 0, node.path);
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
  'two changes, an outage and a stop mid-send': { history: 'fresh', budget: { touches: 2, outages: 1, unreadable: 0, refusals: 0, stops: 1, joins: 0, forgets: 0 } },
  'two changes, two outages': { history: 'fresh', budget: { touches: 2, outages: 2, unreadable: 0, refusals: 0, stops: 0, joins: 0, forgets: 0 } },
  'a value the follower reads once fixed, an outage and a stop': { history: 'fresh', budget: { touches: 2, outages: 1, unreadable: 1, refusals: 0, stops: 1, joins: 0, forgets: 0 } },
  'two changes and a refusal for good': { history: 'fresh', budget: { touches: 2, outages: 0, unreadable: 0, refusals: 1, stops: 0, joins: 0, forgets: 0 } },
  'upgraded over keys 0.1 answered: a change, an outage and a stop': { history: 'upgraded', budget: { touches: 1, outages: 1, unreadable: 0, refusals: 0, stops: 1, joins: 0, forgets: 0 } },
  'back from a stay on 0.1: a change, an outage and a stop': { history: 'back from 0.1', budget: { touches: 1, outages: 1, unreadable: 0, refusals: 0, stops: 1, joins: 0, forgets: 0 } },
  'b joins and a forgets, around b\'s first review': { history: 'fresh', budget: { touches: 2, outages: 0, unreadable: 0, refusals: 0, stops: 0, joins: 1, forgets: 1 } },
} satisfies Record<string, { history: History; budget: Budget }>;

describe('one key delivered to two followers under one alarm, every order', () => {
  beforeAll(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.spyOn(Math, 'random').mockReturnValue(0.5);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
  });
  afterAll(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it.each(Object.entries(WORLDS))('brings both to the latest version under the booked alarm, one never holding up the other: %s', async (name, world) => {
    const { states, broken } = await search(world);
    expect(broken).toBeNull();
    expect(states, name).toBeGreaterThan(300);
  }, 600_000);
});
