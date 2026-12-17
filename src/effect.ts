import type { ApplyAnswer, Version } from './core';
import { FactDelivery, type DeliveredTo, type DeliveryHolder } from './delivery';
import type { Envelope, Fact } from './fact';
import { FactOwner } from './owner';

/**
 * What the receiver of an effect said: it took the work (`done`, a repeat of work it already holds included), the
 * thing the work is for is gone for good (a site erased), or it refused the work for good; no retry mends either.
 */
export type EffectAnswer = { kind: 'done' } | { kind: 'gone'; reason: string } | { kind: 'refused'; reason: string };

/** One try of an effect: the receiver's answer, or an outage (unreached, or an answer that does not stand). */
export type EffectTry = EffectAnswer | { kind: 'outage'; reason: string };

/** The name of the work a version caused: every try of that version names it, so the receiver runs it once. */
export function effectKey(fact: string, key: string, version: Version): string {
  return `${fact}:${key}:${version.gen}.${version.seq}`;
}

/**
 * How a try settles the effect's cursor: `done` as a follower that took the version, `gone` as one that holds no row
 * for the key, `refused` as one that refused it. An outage settles nothing (null): the version stays owed until an
 * answer, never set aside.
 */
export function settlesEffect(tried: EffectTry, version: Version): ApplyAnswer | null {
  switch (tried.kind) {
    case 'done': return { kind: 'applied', version };
    case 'gone': return { kind: 'absent' };
    case 'refused': return { kind: 'refused', reason: tried.reason };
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
  /** Sets the object's one alarm at the earliest of its work, `nextAt` among it. */
  scheduleAlarm: () => Promise<void>;
  /** Called once a run leaves `key` answered and owed nothing, before the alarm is set again (where `forget` goes). */
  answered?: (key: string) => void;
};

/**
 * An effect riding its fact's cursors (`effect:<name>`): for each key the owner numbered, the latest version not yet
 * answered is run, keyed by that version. It is the one-follower case of `FactDelivery`, which keeps a retry and a send
 * in flight per key, so an outage on one key holds up no other.
 */
export class EffectDelivery<Name extends string, Value> {
  private readonly follower: string;
  private readonly owner: FactOwner;
  private readonly delivery: FactDelivery<Name, Value>;

  constructor(private readonly effect: Effect<Name, Value>, holder: EffectHolder<Value>) {
    this.follower = `effect:${effect.name}`;
    this.owner = new FactOwner(holder.sql);
    const follower = { name: this.follower, send: (envelope: Envelope<Name, Value>) => this.tryOnce(envelope) };
    const delivering: DeliveryHolder<Name, Value> = {
      sql: holder.sql, read: holder.read, scheduleAlarm: holder.scheduleAlarm,
      keys: () => this.owner.owedKeys(effect.fact, this.follower),
      followers: () => [follower],
    };
    const { answered } = holder;
    if (answered !== undefined) delivering.answered = (key) => answered(key);
    this.delivery = new FactDelivery(effect.fact, delivering);
  }

  /** True while a key's latest version has not been answered for. */
  owes(): boolean {
    return this.owner.owedKeys(this.effect.fact, this.follower).length > 0;
  }

  /**
   * Drops an answered key's rows, the work it named done; false, writing nothing, while it is owed. A forgotten key is
   * never recorded again: it would be numbered from the start, and its receiver would take it as work already done.
   */
  forget(key: string): boolean {
    return this.owner.forget(this.effect.fact, key, [this.follower]);
  }

  /** When the alarm runs the effect: an outage's retry, or now for what is owed. */
  nextAt(now: number): number | null {
    return this.delivery.nextAt(now);
  }

  isDue(now: number): boolean {
    return this.delivery.isDue(now);
  }

  /**
   * Runs what is owed now, each key again for a version numbered during its send; a call during a key's send shares
   * it. The alarm is set again as each key's run ends.
   */
  deliver(): Promise<DeliveredTo> {
    return this.delivery.deliver();
  }

  /** As `deliver`, for the keys whose retry has come (the alarm's run). */
  deliverDue(now: number): Promise<DeliveredTo> {
    return this.delivery.deliverDue(now);
  }

  /** One try; an outage throws, which the owner's delivery reads as unreachable and settles nothing on. */
  private async tryOnce(envelope: Envelope<Name, Value>): Promise<ApplyAnswer> {
    const idempotencyKey = effectKey(envelope.fact, envelope.key, envelope.version);
    let tried: EffectTry;
    try {
      tried = await this.effect.run(envelope, idempotencyKey);
    } catch (error) {
      tried = { kind: 'outage', reason: error instanceof Error ? error.message : String(error) };
    }
    const settles = settlesEffect(tried, envelope.version);
    if (settles === null) throw new Error(`${idempotencyKey} ${tried.kind === 'outage' ? tried.reason : tried.kind}`);
    return settles;
  }
}
