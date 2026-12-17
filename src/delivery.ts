import { FIRST_CURSOR, owes, type ApplyAnswer } from './core';
import type { Envelope, Fact } from './fact';
import { FactOwner, cursorOf, hasDeliveryIndex, type Delivered } from './owner';

const RETRY_MIN = 2_000;
const RETRY_CAP = 5 * 60_000;

/**
 * The most lanes one run sends side by side, and dates per follower: an object owing many keys (a sign-out that ends
 * a hundred sessions) sends them over several runs, the rest due at once, rather than opening every request in one wake.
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

/**
 * Books the object's one alarm no later than the delivery's `nextAt`, keeping its other work. The delivery calls it
 * only around its own sends: once before a run's sends leave (none leaves until it resolves) and once after they end.
 * A call that sends nothing books nothing, so the object's alarm handler books its own next run, `nextAt` among it.
 */
export type ScheduleAlarm = () => Promise<void>;

/** What the delivery reads of the owner object. */
export type DeliveryHolder<Name extends string, Value> = {
  sql: SqlStorage;
  /**
   * Whether this object delivers `key` at its current version (all keys if omitted); a key it does not stays owed and
   * unsent until it is numbered again or asked for.
   */
  delivers?: (key: string) => boolean;
  read: (key: string) => Value;
  /** Who follows the keys now: a follower no longer named is not sent to, whatever its cursors owe. */
  followers: () => readonly DeliveryFollower<Name, Value>[];
  scheduleAlarm: ScheduleAlarm;
  /** Called once a run leaves `follower` answered for `key` and owed nothing of it, before the alarm is booked again. */
  answered?: (key: string, follower: string) => void;
};

/** One lane's answer to a delivery run: null where nothing was owed. */
export type DeliveredLane = { key: string; follower: string; delivered: Delivered | null };

/** Each lane's answer to one delivery run. */
export type DeliveredTo = readonly DeliveredLane[];

type Lane<Name extends string, Value> = { id: string; key: string; follower: DeliveryFollower<Name, Value> };

/** A key changed since the follower's last review, with the follower's cursor of it (null life: no row). */
type Unreviewed = { key: string; gen: number; seq: number; stamp: number; life: number | null; answered_gen: number | null; answered_seq: number | null; due: number | null };

/** The keys whose stamp is above every stamp the follower's cursors were reviewed at, the first changed first. */
const UNREVIEWED = `SELECT v.key, v.gen, v.seq, v.stamp, c.life, c.gen AS answered_gen, c.seq AS answered_seq, c.due
  FROM fact_version v LEFT JOIN fact_cursor c ON c.fact = v.fact AND c.key = v.key AND c.follower = ?
  WHERE v.fact = ? AND v.stamp > coalesce((SELECT max(stamp) FROM fact_cursor WHERE fact = ? AND follower = ?), 0)
  ORDER BY v.stamp LIMIT ?`;

/**
 * Delivers the keys of a fact to each of their followers, a lane per (key, follower), over the owner tables' owed-lane
 * index (`FactOwner.installDeliveryIndex`). What is owed is the cursors' to say; the index keeps when each owed lane is
 * next tried (`due`), written before each send leaves, so an object stopped mid-send owes what it owed, dated. A run
 * reviews the keys changed since the follower's last review, until `DELIVERY_RUN_LANES` lanes are owed, and sends the
 * lanes that are due, at most `DELIVERY_RUN_LANES`, side by side: its sends are bounded whatever the backlog, each
 * version is reviewed once per follower, and one unreachable lane holds up no other. A refusal settles the cursor like
 * every answer, and is reported, never retried.
 */
export class FactDelivery<Name extends string, Value> {
  private readonly owner: FactOwner;
  private readonly delivers: (key: string) => boolean;
  /** Per lane, when its first send since its last answer left: the backoff's start. */
  private readonly since = new Map<string, number>();
  private readonly inFlight = new Map<string, Promise<Delivered>>();
  private indexed = false;

  constructor(private readonly fact: Fact<Name, Value>, private readonly holder: DeliveryHolder<Name, Value>) {
    this.owner = new FactOwner(holder.sql);
    this.delivers = holder.delivers ?? (() => true);
  }

  /** True while `follower` has not answered for the latest version of `key`. */
  owes(key: string, follower: string): boolean {
    return this.owner.owes(this.fact, key, follower);
  }

  /** When the alarm next sends: now while a key awaits review or a lane is due, else the earliest lane's retry. */
  nextAt(now: number): number | null {
    this.requireIndex();
    let next: number | null = null;
    for (const { name } of this.holder.followers()) {
      const { unreviewed, due } = this.holder.sql.exec<{ unreviewed: number; due: number | null }>(
        `SELECT EXISTS (SELECT 1 FROM fact_version WHERE fact = ? AND stamp > coalesce((SELECT max(stamp) FROM fact_cursor WHERE fact = ? AND follower = ?), 0)) AS unreviewed,
          (SELECT min(due) FROM fact_cursor WHERE fact = ? AND follower = ? AND due IS NOT NULL) AS due`,
        this.fact.name, this.fact.name, name, this.fact.name, name,
      ).one();
      if (unreviewed === 1 || (due !== null && due <= now)) return now;
      if (due !== null && (next === null || due < next)) next = due;
    }
    return next;
  }

  isDue(now: number): boolean {
    const at = this.nextAt(now);
    return at !== null && at <= now;
  }

  /**
   * Sends every owed lane what it is owed, and again for a version numbered during its send; a call during a lane's
   * send shares it. Books the alarm before the sends leave and after they end; a call that sends nothing books nothing.
   */
  deliver(): Promise<DeliveredTo> {
    return this.deliverTo(null);
  }

  /** As `deliver`, for the lanes whose retry has come (the alarm's run). */
  deliverDue(now: number): Promise<DeliveredTo> {
    return this.deliverTo(now);
  }

  private async deliverTo(dueBy: number | null): Promise<DeliveredTo> {
    this.requireIndex();
    const followers = this.holder.followers();
    for (const { name } of followers) this.review(name);
    const sending = this.due(followers, dueBy);
    const starting = sending.filter((lane) => !this.inFlight.has(lane.id));
    for (const lane of starting) this.retryLater(lane);
    const booked = starting.length === 0 ? Promise.resolve() : this.holder.scheduleAlarm();
    const answers = await Promise.all(sending.map(async (lane) => ({ key: lane.key, follower: lane.follower.name, delivered: await (this.inFlight.get(lane.id) ?? this.start(lane, booked)) })));
    if (starting.length > 0) await this.holder.scheduleAlarm();
    return answers;
  }

  /**
   * Dates the lanes of the keys changed since `follower`'s last review: due now if owed and delivered, unless already
   * dated; else nothing to send. A lane in flight keeps its date. All in one turn, in stamp order, so every key at or
   * below the follower's highest reviewed stamp has been reviewed, and a key changed later stamps above it. Goes on
   * until it has dated `DELIVERY_RUN_LANES` lanes or none is left: a key found current (all of them, after the upgrade
   * or a stay on 0.1) takes no place from one owed, and each version is still reviewed once per follower.
   */
  private review(follower: string): void {
    const { sql } = this.holder;
    let dated = 0;
    let page: Unreviewed[];
    do {
      page = sql.exec<Unreviewed>(UNREVIEWED, follower, this.fact.name, this.fact.name, follower, DELIVERY_RUN_LANES).toArray();
      for (const row of page) {
        const cursor = row.life === null ? FIRST_CURSOR : cursorOf({ life: row.life, gen: row.answered_gen, seq: row.answered_seq });
        const owed = owes(cursor, { gen: row.gen, seq: row.seq }) && this.delivers(row.key);
        const due = this.inFlight.has(laneId(row.key, follower)) ? row.due : owed ? row.due ?? 0 : null;
        sql.exec(
          'INSERT INTO fact_cursor (fact, key, follower, life, stamp, due) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (fact, key, follower) DO UPDATE SET stamp = excluded.stamp, due = excluded.due',
          this.fact.name, row.key, follower, FIRST_CURSOR.life, row.stamp, due,
        );
        if (due !== null) dated += 1;
        if (dated === DELIVERY_RUN_LANES) return;
      }
    } while (page.length === DELIVERY_RUN_LANES);
  }

  /**
   * The lanes due by `dueBy` (any date if null), earliest first, `DELIVERY_RUN_LANES` at most. A lane in flight is
   * shared; one no longer delivered is cleared. A dated lane answered outside this delivery is found current when sent.
   */
  private due(followers: readonly DeliveryFollower<Name, Value>[], dueBy: number | null): Lane<Name, Value>[] {
    const { sql } = this.holder;
    const dated = followers.flatMap((follower) => sql.exec<{ key: string; due: number }>(
      'SELECT key, due FROM fact_cursor WHERE fact = ? AND follower = ? AND due IS NOT NULL AND due <= ? ORDER BY due LIMIT ?',
      this.fact.name, follower.name, dueBy ?? Number.MAX_SAFE_INTEGER, DELIVERY_RUN_LANES,
    ).toArray().map(({ key, due }) => ({ id: laneId(key, follower.name), key, follower, due })));
    const lanes = dated.sort((left, right) => left.due - right.due).slice(0, DELIVERY_RUN_LANES);
    return lanes.filter(({ id, key, follower }) => {
      if (this.inFlight.has(id) || this.delivers(key)) return true;
      this.date(key, follower.name, null);
      return false;
    });
  }

  /** The lane's run, held as its one send in flight until it ends. */
  private start(lane: Lane<Name, Value>, booked: Promise<void>): Promise<Delivered> {
    const run = booked.then(() => this.deliverOwed(lane)).finally(() => {
      this.inFlight.delete(lane.id);
    });
    this.inFlight.set(lane.id, run);
    return run;
  }

  /**
   * Sends until the lane is owed nothing or is unreachable; a send after the first books its own retry first. A lane
   * read as owed nothing is cleared in the same turn; an unreachable one keeps its retry.
   */
  private async deliverOwed(lane: Lane<Name, Value>): Promise<Delivered> {
    const { key, follower } = lane;
    let delivered = await this.send(lane);
    while (delivered.kind !== 'unreachable' && this.owes(key, follower.name)) {
      this.retryLater(lane);
      await this.holder.scheduleAlarm();
      delivered = await this.send(lane);
    }
    if (delivered.kind === 'unreachable') return delivered;
    this.date(key, follower.name, null);
    if (delivered.kind !== 'current') this.holder.answered?.(key, follower.name);
    return delivered;
  }

  /** Dates the lane's retry, should the send about to leave not be answered. */
  private retryLater({ id, key, follower }: Lane<Name, Value>): void {
    const now = Date.now();
    const since = this.since.get(id) ?? now;
    this.since.set(id, since);
    this.date(key, follower.name, deliveryRetryAt(since, now));
  }

  private date(key: string, follower: string, due: number | null): void {
    this.holder.sql.exec('UPDATE fact_cursor SET due = ? WHERE fact = ? AND key = ? AND follower = ?', due, this.fact.name, key, follower);
  }

  /** One send, its outage or refusal logged. */
  private async send({ id, key, follower }: Lane<Name, Value>): Promise<Delivered> {
    const delivered = await this.owner.deliver(this.fact, key, () => this.holder.read(key), follower);
    const about = `${this.fact.name} ${key} to ${follower.name}`;
    if (delivered.kind === 'unreachable') {
      console.error(`${about} was not answered: ${delivered.reason}; tried again with backoff`);
      return delivered;
    }
    this.since.delete(id);
    if (delivered.kind === 'refused') console.error(`${about} was refused for good: ${delivered.reason}`);
    return delivered;
  }

  private requireIndex(): void {
    if (this.indexed) return;
    if (!hasDeliveryIndex(this.holder.sql)) {
      throw new Error(`${this.fact.name} delivery needs FactOwner.installDeliveryIndex(sql) in this object's schema steps: its fact tables have no owed-lane index`);
    }
    this.indexed = true;
  }
}

function laneId(key: string, follower: string): string {
  return JSON.stringify([key, follower]);
}
