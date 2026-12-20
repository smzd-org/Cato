import { FIRST_CURSOR, owes, type ApplyAnswer, type Cursor, type Version } from './core';
import type { Envelope, Fact } from './fact';
import { FactOwner, cursorOf, hasDeliveryIndex, nameFollowers, type Delivered } from './owner';

const RETRY_MIN = 2_000;
const RETRY_CAP = 5 * 60_000;
const OVERLOAD_WAIT = 30_000;

/**
 * The most lanes one run sends side by side, and dates per follower: an object owing many keys (a sign-out that ends
 * a hundred sessions) sends them over several runs, the rest due at once, rather than opening every request in one wake.
 */
export const DELIVERY_RUN_LANES = 32;

/** Deterministic base time for callers scheduling their own work. Delivery spreads attempts around this backoff. */
export function deliveryRetryAt(since: number, now: number): number {
  return now + Math.min(Math.max(now - since, RETRY_MIN), RETRY_CAP);
}

/** Sample inside the cap. After eviction the previous failure might have been an overload. */
export function laneRetryAt(since: number, now: number, cautious: boolean): number {
  const base = deliveryRetryAt(since, now) - now;
  const low = Math.min(cautious ? Math.max(base, OVERLOAD_WAIT) : base, RETRY_CAP / 2);
  return now + low + Math.floor(Math.random() * low);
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

/**
 * A lane's backoff: when the first try this object made since the lane's last answer left, whether that is the
 * outage's start, and its retry.
 */
type Backoff = { at: number; known: boolean; retryAt: number };

/** A lane a run takes, with the due it read. */
type Lane<Name extends string, Value> = { id: string; key: string; follower: DeliveryFollower<Name, Value>; due: number };

/**
 * A lane the delivery still owes: the version owed, the one the follower last answered for in its life, and when the
 * lane is next tried, 0 for at once (changed or asked for, and not tried since).
 */
export type OwedLane = { key: string; follower: string; owed: Version; answered: Version | null; nextAt: number };

/** The most lanes `owed` lists per follower, so the read's cost is bounded whatever the backlog. */
const OWED_LISTED = 100;

/** A key changed since the follower's last review, with the follower's cursor of it (null life: no row). */
type Unreviewed = { key: string; gen: number; seq: number; stamp: number; life: number | null; answered_gen: number | null; answered_seq: number | null; due: number | null };

/** The keys whose stamp is above every stamp the follower's cursors were reviewed at, the first changed first. */
const UNREVIEWED = `SELECT v.key, v.gen, v.seq, v.stamp, c.life, c.gen AS answered_gen, c.seq AS answered_seq, c.due
  FROM fact_version v LEFT JOIN fact_cursor c ON c.fact = v.fact AND c.key = v.key AND c.follower = ?
  WHERE v.fact = ? AND v.stamp > coalesce((SELECT max(stamp) FROM fact_cursor WHERE fact = ? AND follower = ?), 0)
  ORDER BY v.stamp LIMIT ?`;

/** The follower's dated lanes, earliest first, with the version each key is at, in `Unreviewed`'s columns. */
const DATED = `SELECT c.key, v.gen, v.seq, v.stamp, c.life, c.gen AS answered_gen, c.seq AS answered_seq, c.due
  FROM fact_cursor c JOIN fact_version v ON v.fact = c.fact AND v.key = c.key
  WHERE c.fact = ? AND c.follower = ? AND c.due IS NOT NULL ORDER BY c.due LIMIT ?`;

/**
 * Delivers the keys of a fact to each of their followers, a lane per (key, follower), over the owner tables' owed-lane
 * index (`FactOwner.installDeliveryIndex`). What is owed is the cursors' to say; the index keeps when each owed lane is
 * next tried (`due`), written before each send leaves, so an object stopped mid-send owes what it owed, dated. A run
 * reviews the keys changed since the follower's last review, until `DELIVERY_RUN_LANES` lanes are owed, and sends the
 * lanes that are due, at most `DELIVERY_RUN_LANES`, side by side: its sends are bounded whatever the backlog, each
 * version is reviewed once per follower, and one unreachable lane holds up no other. A refusal settles the cursor and
 * is reported, never retried.
 */
export class FactDelivery<Name extends string, Value> {
  private readonly owner: FactOwner;
  private readonly delivers: (key: string) => boolean;
  private readonly since = new Map<string, Backoff>();
  private readonly inFlight = new Map<string, { lane: Lane<Name, Value>; run: Promise<Delivered> }>();
  private indexed = false;

  constructor(private readonly fact: Fact<Name, Value>, private readonly holder: DeliveryHolder<Name, Value>) {
    this.owner = new FactOwner(holder.sql);
    this.delivers = holder.delivers ?? (() => true);
    nameFollowers(holder.sql, fact, () => holder.followers().map(({ name }) => name));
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
   * Every lane the delivery owes and will send, earliest next try first, `OWED_LISTED` per follower at most: a key
   * changed since the follower's last review is owed and due at once unless its lane is already dated. Writes nothing.
   */
  owed(): OwedLane[] {
    this.requireIndex();
    const { sql } = this.holder;
    const byNextTry = (left: OwedLane, right: OwedLane) => left.nextAt - right.nextAt;
    return this.holder.followers().flatMap(({ name }) => {
      const lanes = new Map<string, OwedLane>();
      for (const row of [
        ...sql.exec<Unreviewed>(UNREVIEWED, name, this.fact.name, this.fact.name, name, OWED_LISTED).toArray(),
        ...sql.exec<Unreviewed>(DATED, this.fact.name, name, OWED_LISTED).toArray(),
      ]) {
        const cursor = lanes.has(row.key) ? null : this.owedCursor(row);
        if (cursor === null) continue;
        // A lane in flight holds the retry dated for its send, should it not be answered: it is being tried now.
        const nextAt = this.inFlight.has(laneId(row.key, name)) ? 0 : row.due ?? 0;
        lanes.set(row.key, { key: row.key, follower: name, owed: { gen: row.gen, seq: row.seq }, answered: cursor.answered, nextAt });
      }
      return [...lanes.values()].sort(byNextTry).slice(0, OWED_LISTED);
    }).sort(byNextTry);
  }

  /** `deliverDue` now: the run a write makes, sending what it made due. */
  deliver(): Promise<DeliveredTo> {
    return this.deliverDue(Date.now());
  }

  /**
   * Sends each lane due by `now` what it is owed, and once more for a version numbered during its send; a lane in backoff
   * waits for its retry, whatever changed. Shares every lane in flight. Books the alarm before the sends leave and after
   * they end; a call that sends nothing books nothing.
   */
  async deliverDue(now: number): Promise<DeliveredTo> {
    this.requireIndex();
    const followers = this.holder.followers();
    for (const { name } of followers) this.review(name);
    return this.run(this.due(followers, now), () => true);
  }

  /**
   * Sends `key` to each follower owed it, at once, whatever its lanes' retry: for a caller that waits on that one key (a
   * person signing in), not for a write, which `deliver` serves. One try per lane, sharing a send in flight; an outage
   * dates the next retry like every other send. No other key is tried.
   */
  async deliverKey(key: string): Promise<DeliveredTo> {
    this.requireIndex();
    const owed = this.delivers(key) ? this.holder.followers().filter(({ name }) => this.owes(key, name)) : [];
    for (const { name } of owed) {
      // A lane never reviewed holds no row to date its retry on; one without a stamp stays unreviewed, its due kept.
      this.holder.sql.exec('INSERT INTO fact_cursor (fact, key, follower, life) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING', this.fact.name, key, name, FIRST_CURSOR.life);
    }
    const lanes = owed.map((follower) => ({ id: laneId(key, follower.name), key, follower, due: this.dueOf(key, follower.name) ?? 0 }));
    return this.run(lanes, (lane) => lane.key === key);
  }

  /** Starts `lanes` but those in flight, and answers for every lane in flight that `awaited` names once it ends. */
  private async run(lanes: readonly Lane<Name, Value>[], awaited: (lane: Lane<Name, Value>) => boolean): Promise<DeliveredTo> {
    const starting = lanes.filter((lane) => !this.inFlight.has(lane.id)).map((lane) => ({ lane, backoff: this.retryLater(lane) }));
    const booked = starting.length === 0 ? Promise.resolve() : this.holder.scheduleAlarm();
    for (const { lane, backoff } of starting) this.start(lane, backoff, booked);
    const answering = [...this.inFlight.values()].filter(({ lane }) => awaited(lane));
    const answers = await Promise.all(answering.map(async ({ lane, run }) => ({ key: lane.key, follower: lane.follower.name, delivered: await run })));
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
        const owed = this.owedCursor(row) !== null;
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

  /** The follower's cursor of the row's key while the lane is owed and delivered; null while there is nothing to send. */
  private owedCursor(row: Unreviewed): Cursor | null {
    const cursor = row.life === null ? FIRST_CURSOR : cursorOf({ life: row.life, gen: row.answered_gen, seq: row.answered_seq });
    return owes(cursor, { gen: row.gen, seq: row.seq }) && this.delivers(row.key) ? cursor : null;
  }

  /**
   * The lanes due by `now`, earliest first, `DELIVERY_RUN_LANES` at most. One no longer delivered is cleared, backoff
   * and all, unless in flight. A dated lane answered outside this delivery is found current when sent.
   */
  private due(followers: readonly DeliveryFollower<Name, Value>[], now: number): Lane<Name, Value>[] {
    const { sql } = this.holder;
    const dated = followers.flatMap((follower) => sql.exec<{ key: string; due: number }>(
      'SELECT key, due FROM fact_cursor WHERE fact = ? AND follower = ? AND due IS NOT NULL AND due <= ? ORDER BY due LIMIT ?',
      this.fact.name, follower.name, now, DELIVERY_RUN_LANES,
    ).toArray().map(({ key, due }) => ({ id: laneId(key, follower.name), key, follower, due })));
    const lanes = dated.sort((left, right) => left.due - right.due).slice(0, DELIVERY_RUN_LANES);
    return lanes.filter(({ id, key, follower }) => {
      if (this.inFlight.has(id) || this.delivers(key)) return true;
      this.date(key, follower.name, null);
      this.since.delete(id);
      return false;
    });
  }

  /** The lane's run, held as its one send in flight until it ends. */
  private start(lane: Lane<Name, Value>, backoff: Backoff, booked: Promise<void>): void {
    const run = booked.then(() => this.deliverOwed(lane, backoff)).finally(() => {
      this.inFlight.delete(lane.id);
    });
    this.inFlight.set(lane.id, { lane, run });
  }

  /**
   * Catch up once, then yield a continuously changing key to the next run. Only a current lane may be forgotten.
   */
  private async deliverOwed(lane: Lane<Name, Value>, first: Backoff): Promise<Delivered> {
    const { key, follower } = lane;
    let delivered = await this.send(lane, first);
    if (delivered.kind === 'unreachable') return delivered;
    if (this.owes(key, follower.name)) {
      const backoff = this.retryLater(lane);
      await this.holder.scheduleAlarm();
      delivered = await this.send(lane, backoff);
      if (delivered.kind === 'unreachable') return delivered;
      if (this.owes(key, follower.name)) {
        this.date(key, follower.name, 0);
        return delivered;
      }
    }
    this.date(key, follower.name, null);
    if (delivered.kind !== 'current') this.holder.answered?.(key, follower.name);
    return delivered;
  }

  /**
   * Dates the lane's retry, should the send about to leave not be answered. A backoff starts at the first try this
   * object makes since the lane's last answer, and is held until an answer. That start is the outage's when the lane was
   * due at once (0): not tried since its last answer, or asked for, since an ask starts the lane's new life. A lane
   * holding a retry (above 0) was left unanswered before the object started, evicted in between: the outage's start is
   * not known. A lane in flight comes here after its own send was answered: its start is this send.
   */
  private retryLater({ id, key, follower, due }: Lane<Name, Value>): Backoff {
    const now = Date.now();
    const { at, known } = this.since.get(id) ?? { at: now, known: this.inFlight.has(id) || due === 0 };
    const backoff = { at, known, retryAt: laneRetryAt(at, now, !known) };
    this.since.set(id, backoff);
    this.date(key, follower.name, backoff.retryAt);
    return backoff;
  }

  private date(key: string, follower: string, due: number | null): void {
    this.holder.sql.exec('UPDATE fact_cursor SET due = ? WHERE fact = ? AND key = ? AND follower = ?', due, this.fact.name, key, follower);
  }

  private dueOf(key: string, follower: string): number | null {
    return this.holder.sql.exec<{ due: number | null }>('SELECT due FROM fact_cursor WHERE fact = ? AND key = ? AND follower = ?', this.fact.name, key, follower).toArray()[0]?.due ?? null;
  }

  /** One send, its outage (what failed, since when, and the next try) or refusal logged. */
  private async send({ id, key, follower }: Lane<Name, Value>, { at, known, retryAt }: Backoff): Promise<Delivered> {
    const delivered = await this.owner.deliver(this.fact, key, () => this.holder.read(key), follower);
    const about = `${this.fact.name} ${key} to ${follower.name}`;
    if (delivered.kind === 'unreachable') {
      const now = Date.now();
      // A slow failure can outlive the date booked before the send. Give overload a full quiet period from receipt.
      if (delivered.overloaded || retryAt <= now) {
        retryAt = laneRetryAt(at, now, delivered.overloaded === true || !known);
        this.date(key, follower.name, retryAt);
      }
      const failing = known ? `failing for ${Math.round((now - at) / 1000)} s` : 'failing since before this object started, for a time not known';
      console.error(`${about} was not taken: ${delivered.reason}; ${failing}; next try at ${new Date(retryAt).toISOString()}`);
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
