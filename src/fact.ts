import { z } from 'zod';
import type { Version } from './core';

/**
 * A fact one owner object alone changes, derived: its value is read from the owner's own state when it is delivered,
 * and the owner bumps its version with `touch` in every transaction that changes that state. `Value` is what the shape
 * decodes to: a field the release before omits, with a default, is present in it, and a branded id in it stays branded.
 */
export type Fact<Name extends string, Value> = { name: Name; shape: z.ZodType<Value, z.ZodTypeDef, unknown> };

export function defineFact<const Name extends string, Value>(fact: Fact<Name, Value>): Fact<Name, Value> {
  return fact;
}

/**
 * The version a fact's owner gave a value it sends, as it crosses the wire: the owner's life, then its count within
 * that life. A follower holds the newest it took and answers an older or equal one without taking it.
 */
export const FactVersionSchema = z.object({ gen: z.number().int().nonnegative(), seq: z.number().int().nonnegative() }).strict() satisfies z.ZodType<Version>;

/** One key's value as the owner delivers it: the version it carries and the life of the follower it is sent to. */
export type Envelope<Name extends string, Value> = { fact: Name; key: string; version: Version; life: number; value: Value };

/** The envelope's own fields; its value is read against the fact's shape after them. */
const EnvelopeHeadSchema = z.object({ fact: z.string(), key: z.string().min(1), version: FactVersionSchema, life: z.number().int().nonnegative() });

/** What crossed the wire, decoded against the fact it should carry, or why it cannot be. */
export type Decoded<Name extends string, Value> = { kind: 'decoded'; envelope: Envelope<Name, Value> } | { kind: 'refused'; reason: string };

/**
 * The follower decodes a delivery once, where it enters. The value is read against the fact's own shape after the head,
 * since an object schema over a generic member infers it as possibly absent.
 */
export function decodeEnvelope<Name extends string, Value>(fact: Fact<Name, Value>, delivered: unknown): Decoded<Name, Value> {
  const head = EnvelopeHeadSchema.safeParse(delivered);
  if (!head.success) return { kind: 'refused', reason: `delivery of ${fact.name} does not decode: ${head.error.message}` };
  if (head.data.fact !== fact.name) return { kind: 'refused', reason: `delivery of ${fact.name} carries fact ${head.data.fact}` };
  const value = fact.shape.safeParse(typeof delivered === 'object' && delivered !== null && 'value' in delivered ? delivered.value : undefined);
  if (!value.success) return { kind: 'refused', reason: `delivery of ${fact.name} for ${head.data.key} carries a value that does not decode: ${value.error.message}` };
  return { kind: 'decoded', envelope: { fact: fact.name, key: head.data.key, version: head.data.version, life: head.data.life, value: value.data } };
}
