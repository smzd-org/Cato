import type { ApplyAnswer } from './core';
import type { Envelope, Fact } from './fact';
import { FactOwner, type Delivered } from './owner';

const RETRY_MIN = 2_000;
const RETRY_CAP = 5 * 60_000;

/**
 * The most lanes one run sends side by side: an object owing many keys (a sign-out that ends a hundred sessions) sends
 * them over several runs, the rest due at once, rather than opening every request in one wake.
 */
export const DELIVERY_RUN_LANES = 32;

/** The next try after an outage: the wait doubles with each, as the time since the lane fell due, up to five minutes. */
export function deliveryRetryAt(since: number, now: number): number {
  return now + Math.min(Math.max(now - since, RETRY_MIN), RETRY_CAP);
}

/** One follower of the fact, by the name its cursors hold: `send` answers, or throws on an outage. */
export type DeliveryFollower<Name extends string, Value> = {
  name: string;
  send: (envelope: Envelope<Name, Value>) => Promise<ApplyAnswer>;
};

/** What the delivery reads of the owner object. */
export type DeliveryHolder<Name extends string, Value> = {
  sql: SqlStorage;
  /** The fact's keys this object delivers now, the first to send first; none before the object knows them. */
  keys: () => readonly string[];
  read: (key: string) => Value;
  /** Who follows the keys now: a follower no longer named is not sent to, whatever its cursors owe. */
  followers: () => readonly DeliveryFollower<Name, Value>[];
  /** Sets the object's one alarm at the earliest of its work, `nextAt` among it. */
  scheduleAlarm: () => Promise<void>;
  /** Called once a run leaves `follower` answered for `key` and owed nothing of it, before the alarm is set again. */
  answered?: (key: string, follower: string) => void;
};

/** One lane's answer to a delivery run: null where nothing was owed. */
export type DeliveredLane = { key: string; follower: string; delivered: Delivered | null };

/** Each lane's answer to one delivery run. */
export type DeliveredTo = readonly DeliveredLane[];

type Lane<Name extends string, Value> = { id: string; key: string; follower: DeliveryFollower<Name, Value> };

type Retry = { at: number; since: number };

/**
 * Delivers the keys of a fact to each of their followers, a lane per (key, follower). What is owed is the owner
 * tables' to say, so an object stopped mid-send owes what it owed; this keeps, per lane, only the retry after an outage
 * (booked before each send, so a stop leaves its alarm) and the one send in flight. Lanes are sent side by side, at
 * most `DELIVERY_RUN_LANES` a run: one that is unreachable holds up no other. A refusal settles the cursor like every
 * answer, and is reported, never retried.
 */
export class FactDelivery<Name extends string, Value> {
  private readonly owner: FactOwner;
  private readonly retries = new Map<string, Retry>();
  private readonly inFlight = new Map<string, Promise<Delivered | null>>();

  constructor(private readonly fact: Fact<Name, Value>, private readonly holder: DeliveryHolder<Name, Value>) {
    this.owner = new FactOwner(holder.sql);
  }

  /** True while `follower` has not answered for the latest version of `key`. */
  owes(key: string, follower: string): boolean {
    return this.owner.owes(this.fact, key, follower);
  }

  /** When the alarm next sends: now while an owed lane is due, else the earliest owed lane's retry. */
  nextAt(now: number): number | null {
    let next: number | null = null;
    for (const lane of this.lanes()) {
      if (!this.owes(lane.key, lane.follower.name)) continue;
      const at = this.retries.get(lane.id)?.at ?? now;
      if (at <= now) return now;
      if (next === null || at < next) next = at;
    }
    return next;
  }

  isDue(now: number): boolean {
    const at = this.nextAt(now);
    return at !== null && at <= now;
  }

  /**
   * Sends every owed lane what it is owed, and again for a version numbered during its send; a call during a lane's
   * send shares it. The alarm is set again as each lane's run ends.
   */
  deliver(): Promise<DeliveredTo> {
    return this.deliverTo(this.lanes());
  }

  /** As `deliver`, for the lanes whose retry has come (the alarm's run). */
  deliverDue(now: number): Promise<DeliveredTo> {
    return this.deliverTo(this.lanes().filter(({ id }) => (this.retries.get(id)?.at ?? now) <= now));
  }

  private lanes(): Lane<Name, Value>[] {
    const followers = this.holder.followers();
    return this.holder.keys().flatMap((key) => followers.map((follower) => ({ id: JSON.stringify([key, follower.name]), key, follower })));
  }

  private async deliverTo(lanes: readonly Lane<Name, Value>[]): Promise<DeliveredTo> {
    const sending = lanes.filter((lane) => this.inFlight.has(lane.id) || this.owes(lane.key, lane.follower.name)).slice(0, DELIVERY_RUN_LANES);
    const answers = await Promise.all(sending.map((lane) => this.run(lane)));
    return sending.map(({ key, follower }, index) => ({ key, follower: follower.name, delivered: answers[index] ?? null }));
  }

  private run(lane: Lane<Name, Value>): Promise<Delivered | null> {
    const running = this.inFlight.get(lane.id);
    if (running !== undefined) return running;
    const started = this.deliverOwed(lane).finally(() => {
      this.inFlight.delete(lane.id);
    });
    this.inFlight.set(lane.id, started);
    return started;
  }

  private async deliverOwed(lane: Lane<Name, Value>): Promise<Delivered | null> {
    const { key, follower } = lane;
    let delivered: Delivered | null = null;
    try {
      while (this.owes(key, follower.name)) {
        delivered = await this.send(lane);
        if (delivered.kind === 'unreachable') break;
      }
      if (delivered !== null && delivered.kind !== 'unreachable') this.holder.answered?.(key, follower.name);
    } finally {
      await this.holder.scheduleAlarm();
    }
    return delivered;
  }

  private async send({ id, key, follower }: Lane<Name, Value>): Promise<Delivered> {
    const now = Date.now();
    const since = this.retries.get(id)?.since ?? now;
    const retry = { at: deliveryRetryAt(since, now), since };
    this.retries.set(id, retry);
    await this.holder.scheduleAlarm();
    const delivered = await this.owner.deliver(this.fact, key, () => this.holder.read(key), follower);
    const about = `${this.fact.name} ${key} to ${follower.name}`;
    if (delivered.kind === 'unreachable') {
      console.error(`${about} was not answered: ${delivered.reason}; tried again at ${new Date(retry.at).toISOString()}`);
      return delivered;
    }
    this.retries.delete(id);
    if (delivered.kind === 'refused') console.error(`${about} was refused for good: ${delivered.reason}`);
    return delivered;
  }
}
