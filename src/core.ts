/**
 * The decisions of the fact engine, with no I/O: the owner object and the follower call these, and the model
 * (core.model.test.ts) drives the same functions over every order of writes, restores, losses and deliveries.
 */

/** An owner's number for one change of a fact: `gen` first, then `seq`. */
export type Version = { gen: number; seq: number };

/** The version of a key its owner never changed: a follower's row made with the key holds its start at it. */
export const ZERO_VERSION: Version = { gen: 0, seq: 0 };

/** True when `a` is a later change than `b`: a higher generation wins whatever its seq. */
export function newer(a: Version, b: Version): boolean {
  return a.gen !== b.gen ? a.gen > b.gen : a.seq > b.seq;
}

/** The version an owner transaction that changes the fact writes. */
export function nextVersion(current: Version): Version {
  return { gen: current.gen, seq: current.seq + 1 };
}

/**
 * The version an owner holds once it starts. `unsent` is the release before's own mark that it changed the state the
 * fact is read from and has not sent it: that release numbers nothing, so the change is numbered now, past every
 * cursor whatever the version, once; the caller clears the mark in the same transaction.
 */
export function startedVersion(current: Version, unsent: boolean): Version {
  return unsent ? nextVersion(current) : current;
}

/**
 * The generation a restore hands in when it restores into a key no follower has ever held: today's keeper restore
 * always makes a new document. A restore over a key followers hold brings its authority's own rising counter.
 */
export const FRESH_KEY_GEN = 1;

/** What a restore's numbering came to: the owner's version, or why the generation it was handed cannot be one. */
export type Restored = { kind: 'restored'; version: Version } | { kind: 'refused'; reason: string };

/**
 * The version of an owner brought back from a copy. `gen` is handed in by the restore's authority, which keeps it
 * outside the restored storage, past every generation that key held at any follower; no clock is read, since a
 * clock may repeat or step back. `held` is what the restored storage holds, which a copy of old tables may carry, so
 * the version is past it too. A `gen` that is not a safe integer of 1 or more is refused.
 */
export function restoredVersion(held: Version, gen: number): Restored {
  if (!Number.isSafeInteger(gen) || gen < 1) return { kind: 'refused', reason: `a restore's generation must be a safe integer of 1 or more; received ${gen}` };
  return { kind: 'restored', version: { gen: Math.max(held.gen + 1, gen), seq: 0 } };
}

/**
 * A follower's answer to a delivered value: it took it, it already holds this version or a later one, it holds no row
 * for the key (deleted, moved away, its workspace destroyed), it refused it for good, a reason about its own state that
 * no resend mends, or it cannot read what arrived (`unreadable`: it does not decode), which the owner sends again,
 * since the follower's later release may read it. A follower on Cato 0.3 answers a delivery it cannot read `refused`.
 */
export type ApplyAnswer =
  | { kind: 'applied'; version: Version }
  | { kind: 'held'; version: Version }
  | { kind: 'absent' }
  | { kind: 'refused'; reason: string }
  | { kind: 'unreadable'; reason: string };

/** The answers that settle a follower's cursor: one it cannot read settles nothing. */
export type Settling = Exclude<ApplyAnswer, { kind: 'unreadable' }>;

/**
 * What a follower holds of one key: null when it holds no row for it; a row's version, null while the row has taken
 * no versioned delivery since it was made (it takes any version, `ZERO_VERSION` too).
 */
export type Held = { version: Version | null } | null;

/** The follower's whole decision. */
export function answerDelivery(held: Held, delivered: Version): ApplyAnswer {
  if (held === null) return { kind: 'absent' };
  if (held.version !== null && !newer(delivered, held.version)) return { kind: 'held', version: held.version };
  return { kind: 'applied', version: delivered };
}

/**
 * What an owner knows of one follower of one key: the life the follower answers in, and the version it last
 * answered for in that life (null: owed whatever the owner holds).
 */
export type Cursor = { life: number; answered: Version | null };

/** A follower the owner has never delivered to, in life 0. */
export const FIRST_CURSOR: Cursor = { life: 0, answered: null };

/**
 * A follower is owed every version it has not answered for. One that has answered nothing is owed the key once its
 * owner changed it, or once it asked: a key at ZERO is owed to the follower that asked for it and to no other.
 */
export function owes(cursor: Cursor, current: Version): boolean {
  if (cursor.answered !== null) return newer(current, cursor.answered);
  return cursor.life > 0 || newer(current, ZERO_VERSION);
}

/**
 * A follower that lost what it held (rebuilt, rewound, a row made again from a copy) asks again: a new life, owed
 * whatever the owner holds, so an answer still in flight from an earlier life settles nothing. Only its own cursor
 * moves: another follower of the key is owed nothing it was not owed before.
 */
export function asked(cursor: Cursor): Cursor {
  return { life: cursor.life + 1, answered: null };
}

/** One delivery as the follower receives it: the version and life it answers for. */
export type Delivery = { version: Version; life: number };

/**
 * The cursor once the follower gave a `Settling` answer to `delivery`: it settles on the version sent, whichever the
 * answer, so it never runs past what the owner holds; an answer from another life changes nothing.
 */
export function settledCursor(cursor: Cursor, delivery: Delivery): Cursor {
  if (delivery.life !== cursor.life) return cursor;
  if (cursor.answered !== null && !newer(delivery.version, cursor.answered)) return cursor;
  return { life: cursor.life, answered: delivery.version };
}
