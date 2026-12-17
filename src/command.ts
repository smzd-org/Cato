import { z } from 'zod';
import { newer, nextVersion, type Cursor, type Version } from './core';
import type { Fact } from './fact';

/**
 * A command on a stored fact, decided with no I/O: the owner reads what it holds, calls `decideCommand`, and writes
 * what it answers in one transaction. The fact names its own refusals (a closed workspace, a kept one); the engine
 * knows only that a refusal is the owner's state, and asks the fact whether it holds for good.
 */
export type Refusal = { kind: string };

/** What a fact's step answers a command: the value the owner now holds, or the state that refuses it. */
export type Stepped<Value, R extends Refusal> = { kind: 'applied'; value: Value } | R;

export type CommandFact<Value, Command, R extends Refusal> = {
  step: (state: Value | null, command: Command) => Stepped<Value, R>;
  /** True when no later change can lift this refusal, so a repeat of the command is answered it again. */
  settles: (refusal: R) => boolean;
};

/** `stale`: the version the caller read is not the owner's; it reads again and decides again. */
export type CommandAnswer<R extends Refusal> = { kind: 'applied'; version: Version } | { kind: 'stale'; current: Version } | R;

/**
 * What an owner answers a command its step decides on the state it holds (`decideOwned`): whether the command changed
 * the fact, or the state that refuses it.
 */
export type OwnedAnswer<R extends Refusal> = { kind: 'applied'; changed: boolean } | R;

/**
 * A fact an owner object changes by command (`FactOwner.change`): its value's shape, its step, and the shape of its
 * refusals, from which the answers it keeps for a repeated command are read back.
 */
export type OwnedCommandFact<Name extends string, Value, Command, R extends Refusal> = Fact<Name, Value> & CommandFact<Value, Command, R> & {
  answer: z.ZodType<OwnedAnswer<R>>;
};

export function defineCommandFact<const Name extends string, Value, Command, R extends Refusal>(
  fact: Fact<Name, Value> & CommandFact<Value, Command, R> & { refusal: z.ZodType<R> },
): OwnedCommandFact<Name, Value, Command, R> {
  const answer = z.union([z.object({ kind: z.literal('applied'), changed: z.boolean() }), fact.refusal]);
  return { name: fact.name, shape: fact.shape, step: fact.step, settles: fact.settles, answer };
}

/**
 * The step's answer on what the owner holds, the value to write if it changed, and whether the answer is kept for a
 * repeat of the command: a passing refusal is never kept, so the same command sent after the owner moves on is decided
 * again.
 */
export type DecidedOwned<Value, R extends Refusal> = { answer: OwnedAnswer<R>; write: Value | null; keep: boolean };

export function decideOwned<Value, Command, R extends Refusal>(fact: CommandFact<Value, Command, R>, held: Value | null, command: Command): DecidedOwned<Value, R> {
  const stepped = fact.step(held, command);
  if (!applied(stepped)) return { answer: stepped, write: null, keep: fact.settles(stepped) };
  // A value left as it was writes nothing: no follower is owed a delivery that changes nothing.
  if (held !== null && JSON.stringify(stepped.value) === JSON.stringify(held)) return { answer: { kind: 'applied', changed: false }, write: null, keep: true };
  return { answer: { kind: 'applied', changed: true }, write: stepped.value, keep: true };
}

/**
 * The answer, the owner's write if any, and whether the answer is kept for a repeat of the command. A `stale` answer
 * and a passing refusal are never kept: the same command sent again after the owner moves on is decided again.
 */
export type Decided<Value, R extends Refusal> = { answer: CommandAnswer<R>; write: { value: Value; version: Version } | null; keep: boolean };

/** `decideOwned` at the version the caller read: a command read at another version is answered `stale`. */
export function decideCommand<Value, Command, R extends Refusal>(
  fact: CommandFact<Value, Command, R>,
  held: { value: Value | null; version: Version },
  request: { expected: Version; command: Command },
): Decided<Value, R> {
  if (held.version.gen !== request.expected.gen || held.version.seq !== request.expected.seq) {
    return { answer: { kind: 'stale', current: held.version }, write: null, keep: false };
  }
  const decided = decideOwned(fact, held.value, request.command);
  if (!appliedAnswer(decided.answer)) return { answer: decided.answer, write: null, keep: decided.keep };
  if (decided.write === null) return { answer: { kind: 'applied', version: held.version }, write: null, keep: true };
  const version = nextVersion(held.version);
  return { answer: { kind: 'applied', version }, write: { value: decided.write, version }, keep: true };
}

function applied<Value, R extends Refusal>(stepped: Stepped<Value, R>): stepped is { kind: 'applied'; value: Value } {
  return stepped.kind === 'applied';
}

export function appliedAnswer<R extends Refusal>(answer: OwnedAnswer<R>): answer is { kind: 'applied'; changed: boolean } {
  return answer.kind === 'applied';
}

/** A feed entry every follower has answered for, in the life it was sent in, is trimmed. */
export function deliveredToAll(version: Version, cursors: readonly Cursor[]): boolean {
  return cursors.every((cursor) => cursor.answered !== null && !newer(version, cursor.answered));
}

/** A kept answer outlives any retry of its command: a caller that has not heard back in a week reads the fact again. */
export const COMMAND_KEPT_MS = 7 * 24 * 60 * 60 * 1000;
