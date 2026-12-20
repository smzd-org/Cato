import type { ApplyAnswer, Settling, Version } from './core';
import { FactDelivery, type DeliveredTo, type DeliveryHolder, type OwedLane, type ScheduleAlarm } from './delivery';
import type { Envelope, Fact } from './fact';
import { FactOwner } from './owner';

/**
 * What the receiver of an effect said: it took the work (`done`, a repeat of work it already holds included), the
 * thing the work is for is gone for good (a site erased), or it refused the work for good; no retry mends either.
 */
export type EffectAnswer = { kind: 'done' } | { kind: 'gone'; reason: string } | { kind: 'refused'; reason: string };

/** One try of an effect: the receiver's answer, or an outage (unreached, or an answer that does not stand). */
export type EffectTry = EffectAnswer | { kind: 'outage'; reason: string };

/**
 * The name of the work a version caused: every try of that version names it, so the receiver runs it once. The fact's
 * name, its '%' and ':' escaped, ends at the first ':' and the version follows the last, so the key between may hold
 * anything and no two works share a name. A fact name without '%' or ':' is unchanged.
 */
export function effectKey(fact: string, key: string, version: Version): string {
  return `${fact.replaceAll('%', '%25').replaceAll(':', '%3A')}:${key}:${version.gen}.${version.seq}`;
}

/**
 * How a try settles the effect's cursor: `done` as a follower that took the version, `gone` and `refused` as one that
 * holds no row for the key, since both are the receiver's answer about the work, which no retry mends. An outage
 * settles nothing (null): the version stays owed until an answer, never set aside.
 */
export function settlesEffect(tried: EffectTry, version: Version): Settling | null {
  switch (tried.kind) {
    case 'done': return { kind: 'applied', version };
    case 'gone': case 'refused': return { kind: 'absent' };
    case 'outage': return null;
  }
}

/** An outside side effect of a fact (sync engine § Primitives): `run` answers or throws on an outage. */
export type Effect<Name extends string, Value> = {
  fact: Fact<Name, Value>;
  name: string;
  run: (envelope: Envelope<Name, Value>, idempotencyKey: string) => Promise<EffectAnswer>;
};

export function defineEffect<Name extends string, Value>(fact: Fact<Name, Value>, effect: Omit<Effect<Name, Value>, 'fact'>): Effect<Name, Value> {
  return { fact, ...effect };
}

/** What the delivery reads of the owner object. */
export type EffectHolder<Value> = {
  sql: SqlStorage;
  read: (key: string) => Value;
  scheduleAlarm: ScheduleAlarm;
  /**
   * Called once a run leaves `key` answered by this effect, before the alarm is booked again: where `forget` goes, in
   * each effect of the fact, since it drops the key only once every follower has answered.
   */
  answered?: (key: string) => void;
};

/**
 * An effect riding its fact's cursors (`effect:<name>`): for each key the owner numbered, the latest version not yet
 * answered is run, keyed by that version. It is the one-follower case of `FactDelivery`, which dates a retry and keeps
 * a send in flight per key, so an outage on one key holds up no other.
 */
export class EffectDelivery<Name extends string, Value> {
  private readonly owner: FactOwner;
  private readonly delivery: FactDelivery<Name, Value>;

  constructor(private readonly effect: Effect<Name, Value>, holder: EffectHolder<Value>) {
    this.owner = new FactOwner(holder.sql);
    const follower = { name: `effect:${effect.name}`, send: (envelope: Envelope<Name, Value>) => this.tryOnce(envelope) };
    const delivering: DeliveryHolder<Name, Value> = { sql: holder.sql, read: holder.read, scheduleAlarm: holder.scheduleAlarm, followers: () => [follower] };
    const { answered } = holder;
    if (answered !== undefined) delivering.answered = (key) => answered(key);
    this.delivery = new FactDelivery(effect.fact, delivering);
  }

  /** True while the delivery has a run to come. */
  owes(): boolean {
    return this.delivery.nextAt(Date.now()) !== null;
  }

  /**
   * Drops an answered key's rows, the work it named done; false, writing nothing, while this effect or another follower
   * of the fact in the object is owed it (`FactOwner.forget`), so the last of them to answer drops it. A forgotten key
   * is never recorded again: it would be numbered from the start, and its receiver would take it as work already done.
   */
  forget(key: string): boolean {
    return this.owner.forget(this.effect.fact, key);
  }

  /** When the alarm runs the effect: an outage's retry, or now for what is owed. */
  nextAt(now: number): number | null {
    return this.delivery.nextAt(now);
  }

  isDue(now: number): boolean {
    return this.delivery.isDue(now);
  }

  /** Every key the effect still owes a run, with the version owed and the next try (`FactDelivery.owed`). */
  owed(): OwedLane[] {
    return this.delivery.owed();
  }

  /** `deliverDue` now: the run a write makes, trying what it made due. */
  deliver(): Promise<DeliveredTo> {
    return this.delivery.deliver();
  }

  /**
   * Runs each key due by `now`, again for a version numbered during its try; a key in backoff waits for its retry.
   * Shares every try in flight. Books the alarm before the tries leave and after they end; a call that tries nothing
   * books nothing.
   */
  deliverDue(now: number): Promise<DeliveredTo> {
    return this.delivery.deliverDue(now);
  }

  /** One try; an outage throws, which the owner's delivery reads as unreachable and settles nothing on. */
  private async tryOnce(envelope: Envelope<Name, Value>): Promise<ApplyAnswer> {
    const idempotencyKey = effectKey(envelope.fact, envelope.key, envelope.version);
    const tried = await this.effect.run(envelope, idempotencyKey);
    if (tried.kind === 'refused') console.error(`${idempotencyKey} was refused for good: ${tried.reason}`);
    const settles = settlesEffect(tried, envelope.version);
    if (settles === null) throw new Error(`${idempotencyKey} received no settling answer`);
    return settles;
  }
}
