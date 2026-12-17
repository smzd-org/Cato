import type { Version } from './core';
import { validateNow, type StandardSchemaV1 } from './standard-schema';

/**
 * A fact one owner object alone changes, derived: its value is read from the owner's own state when it is delivered,
 * and the owner bumps its version with `touch` in every transaction that changes that state. `shape` is any Standard
 * Schema v1 validator, and `Value` is what it decodes to: a field the release before omits, with a default, is present
 * in it, and a branded id in it stays branded.
 */
export type Fact<Name extends string, Value> = { name: Name; shape: StandardSchemaV1<unknown, Value> };

/** The fact as given: its shape keeps its own type, so the caller can still use it as the schema it is. */
export function defineFact<const Name extends string, Shape extends StandardSchemaV1>(fact: { name: Name; shape: Shape }): { name: Name; shape: Shape } {
  return fact;
}

/** One key's value as the owner delivers it: the version it carries and the life of the follower it is sent to. */
export type Envelope<Name extends string, Value> = { fact: Name; key: string; version: Version; life: number; value: Value };

/** What crossed the wire, decoded against the fact it should carry, or why it cannot be. */
export type Decoded<Name extends string, Value> = { kind: 'decoded'; envelope: Envelope<Name, Value> } | { kind: 'unreadable'; reason: string };

/** The follower decodes a delivery once, where it enters: the envelope's own fields here, then the value by the fact's shape. */
export function decodeEnvelope<Name extends string, Value>(fact: Fact<Name, Value>, delivered: unknown): Decoded<Name, Value> {
  const unreadable = (reason: string): Decoded<Name, Value> => ({ kind: 'unreadable', reason: `delivery of ${fact.name} ${reason}` });
  if (typeof delivered !== 'object' || delivered === null) return unreadable('does not decode: it is not an object');
  const name = 'fact' in delivered ? delivered.fact : undefined;
  const key = 'key' in delivered ? delivered.key : undefined;
  const version = 'version' in delivered ? delivered.version : undefined;
  const life = 'life' in delivered ? delivered.life : undefined;
  if (typeof name !== 'string') return unreadable('does not decode: its fact is not a string');
  if (typeof key !== 'string' || key === '') return unreadable('does not decode: its key is not a non-empty string');
  if (!isVersion(version)) return unreadable('does not decode: its version is not exactly { gen, seq }, whole numbers from 0');
  if (!isCount(life)) return unreadable('does not decode: its life is not a whole number from 0');
  if (name !== fact.name) return unreadable(`carries fact ${name}`);
  const value = validateNow(fact.name, fact.shape, 'value' in delivered ? delivered.value : undefined);
  if (value.kind === 'invalid') return unreadable(`for ${key} carries a value that does not decode: ${value.reason}`);
  return { kind: 'decoded', envelope: { fact: fact.name, key, version: { gen: version.gen, seq: version.seq }, life, value: value.value } };
}

/** Exactly `gen` and `seq`: a version carrying anything else was not written by an owner. */
function isVersion(value: unknown): value is Version {
  return typeof value === 'object' && value !== null && 'gen' in value && 'seq' in value && Object.keys(value).length === 2 && isCount(value.gen) && isCount(value.seq);
}

function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}
