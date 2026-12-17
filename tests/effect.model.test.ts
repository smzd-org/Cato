/*
 * Explicit-state search over every order of an effect's life: publishes (each numbers the fact), a send of what is
 * owed, the receiver taking it, answering it, failing it (an outage, before or after it acted), the owner object
 * stopping with a send in flight (its answer is lost; the send may still arrive), the site erased (the receiver answers
 * gone), and the release before live again after a rollback (it changes the state unnumbered and marks it unsent; this
 * release numbers it when it starts again). The receiver is idempotent on the key it is sent, as the build coordinator
 * is on its build id. Promises:
 *   converge: from every reachable state, delivering what is owed comes to rest with the owner's latest version run
 *     (or the receiver gone), and nothing owed;
 *   once: no version is ever run twice, whatever repeats.
 * The engine is the real `../src/effect` and `../src/core` functions; each variant replaces one.
 */
import { describe, expect, it } from 'vitest';
import * as core from '../src/core';
import { effectKey, settlesEffect, type EffectTry } from '../src/effect';
import type { Cursor, Delivery, Version } from '../src/core';

type Send = { delivery: Delivery; key: string; instance: number };
type Reply = { delivery: Delivery; tried: EffectTry };
/**
 * `instance` counts the owner object's starts: a send made by an earlier one has nobody awaiting its answer. `tries`
 * counts every send, for a variant that names an attempt. `ran` holds, per version, the keys the receiver ran it under.
 */
type World = {
  version: Version; cursor: Cursor; unsent: boolean; live: 'this' | 'before'; instance: number; tries: number;
  sends: Send[]; replies: Reply[]; erased: boolean; seen: string[]; ran: Record<string, string[]>;
};
type Budget = { publishes: number; outages: number; stops: number; erasures: number; rollbacks: number };
type Event =
  | { kind: 'publish' }
  | { kind: 'send' }
  | { kind: 'receive'; index: number; outcome: 'done' | 'outage' | 'ranThenOutage' }
  | { kind: 'reply'; index: number }
  | { kind: 'stop' }
  | { kind: 'erase' }
  | { kind: 'rollback' }
  | { kind: 'rollForward' };

/** The decisions a variant may swap: the key a send names its work by, and whether a try settles the cursor. */
type Rules = { key: (version: Version, tries: number) => string; settles: typeof settlesEffect };

const KEY = (version: Version): string => effectKey('theme.published', 'tenant', version);
const ENGINE: Rules = { key: KEY, settles: settlesEffect };
const VARIANTS = {
  /** An outage settles the cursor, as master's outbox set a row aside after its tries: the effect is lost. */
  settleOnOutage: { ...ENGINE, settles: (tried, version) => settlesEffect(tried.kind === 'outage' ? { kind: 'done' } : tried, version) },
  /** Each send mints its own key, so a resend after a stop is new work to the receiver: the version runs twice. */
  mintPerAttempt: { ...ENGINE, key: (version, tries) => `${KEY(version)}#${tries}` },
} satisfies Record<string, Rules>;

const label = (version: Version): string => `${version.gen}.${version.seq}`;

function owed(world: World): boolean {
  return world.live === 'this' && core.owes(world.cursor, world.version);
}

/** One send at a time per object start: production keeps one in flight. */
function sending(world: World): boolean {
  return world.sends.some((send) => send.instance === world.instance) || world.replies.length > 0;
}

function step(world: World, event: Event, rules: Rules): World {
  switch (event.kind) {
    case 'publish':
      return world.live === 'this' ? { ...world, version: core.nextVersion(world.version) } : { ...world, unsent: true };
    case 'send': {
      const tries = world.tries + 1;
      const send = { delivery: { version: world.version, life: world.cursor.life }, key: rules.key(world.version, tries), instance: world.instance };
      return { ...world, tries, sends: [...world.sends, send] };
    }
    case 'receive': {
      const send = world.sends[event.index];
      if (send === undefined) throw new Error(`no send at ${event.index}`);
      const sends = world.sends.filter((_, i) => i !== event.index);
      let { seen, ran } = world;
      let tried: EffectTry = { kind: 'outage', reason: 'unreached' };
      if (event.outcome !== 'outage') {
        if (world.erased) tried = { kind: 'gone', reason: 'erased' };
        else {
          if (!seen.includes(send.key)) {
            seen = [...seen, send.key];
            const at = label(send.delivery.version);
            ran = { ...ran, [at]: [...(ran[at] ?? []), send.key] };
          }
          tried = event.outcome === 'done' ? { kind: 'done' } : { kind: 'outage', reason: 'answer lost' };
        }
      }
      // A send whose object stopped has nobody awaiting it: its answer settles nothing.
      const replies = send.instance === world.instance ? [...world.replies, { delivery: send.delivery, tried }] : world.replies;
      return { ...world, sends, replies, seen, ran };
    }
    case 'reply': {
      const reply = world.replies[event.index];
      if (reply === undefined) throw new Error(`no reply at ${event.index}`);
      const replies = world.replies.filter((_, i) => i !== event.index);
      const settled = rules.settles(reply.tried, reply.delivery.version) === null ? world.cursor : core.settledCursor(world.cursor, reply.delivery);
      return { ...world, replies, cursor: settled };
    }
    case 'stop':
      return { ...world, instance: world.instance + 1, replies: [] };
    case 'erase':
      return { ...world, erased: true };
    case 'rollback':
      return { ...world, live: 'before', instance: world.instance + 1, replies: [] };
    case 'rollForward':
      return { ...world, live: 'this', version: core.startedVersion(world.version, world.unsent), unsent: false, instance: world.instance + 1, replies: [] };
  }
}

function moves(world: World, budget: Budget): { event: Event; budget: Budget }[] {
  const next: { event: Event; budget: Budget }[] = [];
  if (budget.publishes > 0) next.push({ event: { kind: 'publish' }, budget: { ...budget, publishes: budget.publishes - 1 } });
  if (owed(world) && !sending(world)) next.push({ event: { kind: 'send' }, budget });
  world.sends.forEach((_, index) => {
    next.push({ event: { kind: 'receive', index, outcome: 'done' }, budget });
    if (budget.outages > 0) {
      const spent = { ...budget, outages: budget.outages - 1 };
      next.push({ event: { kind: 'receive', index, outcome: 'outage' }, budget: spent }, { event: { kind: 'receive', index, outcome: 'ranThenOutage' }, budget: spent });
    }
  });
  world.replies.forEach((_, index) => next.push({ event: { kind: 'reply', index }, budget }));
  if (budget.stops > 0 && world.live === 'this') next.push({ event: { kind: 'stop' }, budget: { ...budget, stops: budget.stops - 1 } });
  if (budget.erasures > 0 && !world.erased) next.push({ event: { kind: 'erase' }, budget: { ...budget, erasures: budget.erasures - 1 } });
  if (budget.rollbacks > 0 && world.live === 'this') next.push({ event: { kind: 'rollback' }, budget: { ...budget, rollbacks: budget.rollbacks - 1 } });
  if (world.live === 'before') next.push({ event: { kind: 'rollForward' }, budget });
  return next;
}

/** Delivers what is in flight and what is owed, with no more failures, until nothing moves. */
function toRest(start: World, rules: Rules): World {
  let world = start.live === 'before' ? step(start, { kind: 'rollForward' }, rules) : start;
  for (let round = 0; round < 20; round++) {
    if (world.sends.length > 0) world = step(world, { kind: 'receive', index: 0, outcome: 'done' }, rules);
    else if (world.replies.length > 0) world = step(world, { kind: 'reply', index: 0 }, rules);
    else if (owed(world)) world = step(world, { kind: 'send' }, rules);
    else return world;
  }
  throw new Error(`delivery did not come to rest: ${JSON.stringify(world)}`);
}

function brokenPromise(world: World, rules: Rules): string | null {
  const twice = Object.entries(world.ran).find(([, keys]) => keys.length > 1);
  if (twice !== undefined) return `=> version ${twice[0]} ran twice, under ${twice[1].join(' and ')}`;
  const rest = toRest(world, rules);
  const latestRan = (rest.ran[label(rest.version)] ?? []).length > 0;
  if (!rest.erased && core.newer(rest.version, core.ZERO_VERSION) && !latestRan) return `=> at rest the latest version ${label(rest.version)} never ran`;
  return null;
}

const keyOf = (world: World, budget: Budget): string => JSON.stringify([world, budget]);

/** How many states a search reached, and the trace to the first broken promise, if any. */
type Search = { states: number; broken: string | null };

function search(rules: Rules, budget: Budget): Search {
  const start: World = {
    version: core.ZERO_VERSION, cursor: core.FIRST_CURSOR, unsent: false, live: 'this', instance: 0, tries: 0,
    sends: [], replies: [], erased: false, seen: [], ran: {},
  };
  const parent = new Map<string, { from: string; label: string } | null>([[keyOf(start, budget), null]]);
  const trace = (at: string, last: string): string => {
    const lines = [last];
    for (let link = parent.get(at); link !== null && link !== undefined; link = parent.get(link.from)) lines.unshift(link.label);
    return lines.join('\n  ');
  };
  const queue: { world: World; budget: Budget }[] = [{ world: start, budget }];
  for (let i = 0; i < queue.length; i++) {
    const node = queue[i];
    if (node === undefined) continue;
    const key = keyOf(node.world, node.budget);
    const broken = brokenPromise(node.world, rules);
    if (broken !== null) return { states: parent.size, broken: trace(key, broken) };
    for (const move of moves(node.world, node.budget)) {
      const world = step(node.world, move.event, rules);
      const nextKey = keyOf(world, move.budget);
      if (parent.has(nextKey)) continue;
      parent.set(nextKey, { from: key, label: JSON.stringify(move.event) });
      queue.push({ world, budget: move.budget });
    }
  }
  return { states: parent.size, broken: null };
}

const WORLDS = {
  'two publishes, outages and a stop mid-send': { publishes: 2, outages: 2, stops: 1, erasures: 0, rollbacks: 0 },
  'the site erased with a build owed': { publishes: 2, outages: 1, stops: 1, erasures: 1, rollbacks: 0 },
  'the release before live again': { publishes: 2, outages: 1, stops: 0, erasures: 0, rollbacks: 1 },
} satisfies Record<string, Budget>;

const BREAKS_IN = [
  ['settleOnOutage', 'two publishes, outages and a stop mid-send'],
  ['mintPerAttempt', 'two publishes, outages and a stop mid-send'],
] as const satisfies readonly (readonly [keyof typeof VARIANTS, keyof typeof WORLDS])[];

describe('an effect keyed by the version that caused it, every order', () => {
  it.each(Object.entries(WORLDS))('runs the latest version once, and never one twice: %s', (name, budget) => {
    const { states, broken } = search(ENGINE, budget);
    console.log(`effect, ${name}: ${states} states`);
    expect(broken).toBeNull();
  }, 600_000);

  it.each(BREAKS_IN)('breaks when %s replaces the engine’s decision', (name, world) => {
    const { states, broken } = search(VARIANTS[name], WORLDS[world]);
    console.log(`${name}: broken in ${world} after ${states} states\n  ${broken}`);
    expect(broken).not.toBeNull();
  }, 600_000);
});
