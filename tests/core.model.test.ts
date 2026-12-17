/*
 * Explicit-state search over every order of: writes, a backup of the whole box, restores of the owner from it (as a
 * copy whose owner tables are left out, or as old tables that keep them), one restore after another, a follower rewound
 * to that backup, a follower row deleted (its workspace destroyed, or the row deleted forever) or made again from a
 * stale copy, and deliveries duplicated and reordered, with one follower or two. Asks, sends and answers are all
 * messages in flight. The owner's version and cursors live in its storage, which a restore sets back; the restore's
 * generation is handed in by its authority, whose counter lives outside that storage (no clock is read). A restore
 * into a fresh key is today's; one over the same key is step 6's archive, guarded here before it is built. A row made
 * again has taken nothing (its version null) and takes any version. The release before runs the owner again after a
 * rollback: it changes the state without numbering it, marks the change unsent, may send the Library row the value
 * with no version, and this release starts again over it (R2 → release before → R2, twice). Promises:
 *   converge: from every reachable state, delivering what is owed comes to rest (nothing owed, nothing in flight) with
 *     every follower row equal to the owner;
 *   still follows: after that, a further write reaches every row too (no row is stuck on a version from a lost line);
 *   an ask is the asker's: taking one follower's ask changes what no other follower is owed.
 * The engine is the real `../src/core` functions; each weaker variant replaces exactly one of them.
 */
import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import * as core from '../src/core';
import type { ApplyAnswer, Cursor, Delivery, Held as Holding, Restored, Version } from '../src/core';

/** The Library, and a second follower of the same key (step 2's session) whose cursor no ask of the Library's may move. */
const FOLLOWERS = ['library', 'session'] as const;
type Who = (typeof FOLLOWERS)[number];

/** A follower's row: `version` null while it has taken no versioned delivery since it was made. */
type Held = { value: string; version: Version | null };
type Rows = Record<Who, Held | null>;
type Msg =
  | { kind: 'send'; to: Who; value: string; delivery: Delivery }
  | { kind: 'answer'; from: Who; delivery: Delivery; answer: ApplyAnswer }
  | { kind: 'ask'; from: Who };
/** What the owner's storage holds: what a backup copies and a restore sets back. */
type OwnerStore = { owner: { value: string; version: Version }; cursors: Record<Who, Cursor> };
const FIRST_CURSORS = { library: core.FIRST_CURSOR, session: core.FIRST_CURSOR } satisfies Record<Who, Cursor>;
/**
 * `followers` are the ones this world files the key with; the other's row stays null and its cursor first. `issued` is
 * the last generation the key's restore authority handed in, kept in the authority's storage, which no restore of the
 * owner sets back. `live` is the release running the owner: this one, or the release before after a rollback, which
 * changes the state without numbering it and marks the change `unsent` in the owner's storage until its own send.
 */
type World = OwnerStore & {
  followers: readonly Who[]; issued: number; backup: (OwnerStore & { rows: Rows }) | null; rows: Rows; net: Msg[];
  live: 'this' | 'before'; unsent: boolean;
};
type Budget = { writes: number; backups: number; restores: number; rewinds: number; deletes: number; remakes: number; dupes: number; rollbacks: number };

const RESTORES = ['freshKey', 'copy', 'oldTables'] as const;
type Restore = (typeof RESTORES)[number];

type Event =
  | { kind: 'write'; value: string }
  | { kind: 'backup' }
  | { kind: 'restore'; into: Restore }
  | { kind: 'flush'; to: Who }
  | { kind: 'deliver'; index: number; keep: boolean }
  | { kind: 'rowDeleted'; who: Who }
  | { kind: 'rowRemade'; who: Who }
  | { kind: 'followerRewound'; who: Who }
  | { kind: 'rollback' }
  | { kind: 'beforeWrite'; value: string }
  | { kind: 'beforeSent' }
  | { kind: 'rollForward' };

/**
 * The engine's decisions, as the owner and the follower call them, and the restore authority's; a variant swaps one.
 * `asked` answers the key's version beside the cursor, so a variant can number the key as the owner takes the ask; the
 * engine leaves it. `authorityGen` is the generation the restore authority hands in after the last it issued.
 */
type Rules = {
  answerDelivery: (held: Holding, delivered: Version) => ApplyAnswer;
  settledCursor: (cursor: Cursor, delivery: Delivery, current: Version) => Cursor;
  restoredVersion: (held: Version, gen: number) => Restored;
  authorityGen: (issued: number) => number;
  asked: (cursor: Cursor, current: Version) => { cursor: Cursor; version: Version };
  owes: (cursor: Cursor, current: Version) => boolean;
  startedVersion: (current: Version, unsent: boolean) => Version;
};

const ENGINE: Rules = {
  answerDelivery: core.answerDelivery,
  settledCursor: (cursor, delivery) => core.settledCursor(cursor, delivery),
  restoredVersion: core.restoredVersion,
  authorityGen: (issued) => issued + 1,
  asked: (cursor, current) => ({ cursor: core.asked(cursor), version: current }),
  owes: core.owes,
  startedVersion: core.startedVersion,
};

/** A version answered as `held` takes, by `newer`, only what passes `passes`. */
function answeredBy(passes: (delivered: Version, held: Version) => boolean): Rules['answerDelivery'] {
  return (held, delivered) => {
    if (held === null) return { kind: 'absent' };
    if (held.version !== null && !passes(delivered, held.version)) return { kind: 'held', version: held.version };
    return { kind: 'applied', version: delivered };
  };
}

const VARIANTS = {
  seqOnly: { ...ENGINE, answerDelivery: answeredBy((delivered, held) => delivered.seq > held.seq) },
  applyAny: { ...ENGINE, answerDelivery: answeredBy(() => true) },
  unreceivedAsZero: { ...ENGINE, answerDelivery: (held, delivered) => core.answerDelivery(held === null ? null : { version: held.version ?? core.ZERO_VERSION }, delivered) },
  clearOnAnyAck: { ...ENGINE, settledCursor: (cursor, delivery, current) => delivery.life === cursor.life ? { life: cursor.life, answered: current } : cursor },
  ackWithoutLife: { ...ENGINE, settledCursor: (cursor, delivery) => core.settledCursor(cursor, { ...delivery, life: cursor.life }) },
  neverSettles: { ...ENGINE, settledCursor: (cursor) => cursor },
  genFromStorage: { ...ENGINE, restoredVersion: (held) => ({ kind: 'restored', version: { gen: held.gen + 1, seq: 0 } }) },
  // A clock in the generation: two restores within one tick, or after it stepped back, hand in the same number.
  authorityRepeats: { ...ENGINE, authorityGen: (issued) => Math.max(issued, core.FRESH_KEY_GEN) },
  askNumbersKey: { ...ENGINE, asked: (cursor, current) => ({ cursor: core.asked(cursor), version: core.newer(current, core.ZERO_VERSION) ? current : core.nextVersion(current) }) },
  owesOnlyPastZero: { ...ENGINE, owes: (cursor, current) => core.newer(current, core.ZERO_VERSION) && core.owes(cursor, current) },
  // The first deploy's rule: a change left unsent is numbered only on an owner this release never numbered.
  startsOnlyAtZero: { ...ENGINE, startedVersion: (current, unsent) => core.startedVersion(current, unsent && !core.newer(current, core.ZERO_VERSION)) },
} satisfies Record<string, Rules>;

function step(world: World, event: Event, rules: Rules): World {
  switch (event.kind) {
    case 'write':
      return { ...world, owner: { value: event.value, version: core.nextVersion(world.owner.version) } };
    case 'backup':
      return { ...world, backup: { owner: world.owner, cursors: world.cursors, rows: world.rows } };
    case 'restore':
      return restore(world, event.into, rules);
    case 'flush': {
      const cursor = world.cursors[event.to];
      if (!rules.owes(cursor, world.owner.version)) return world;
      return { ...world, net: [...world.net, { kind: 'send', to: event.to, value: world.owner.value, delivery: { version: world.owner.version, life: cursor.life } }] };
    }
    case 'deliver':
      return deliver(world, event.index, event.keep, rules);
    case 'rowDeleted':
      return withRow(world, event.who, null, []);
    case 'rowRemade':
      return withRow(world, event.who, { value: 'copy', version: null }, [{ kind: 'ask', from: event.who }]);
    case 'followerRewound':
      if (world.backup === null) return world;
      return withRow(world, event.who, world.backup.rows[event.who], [{ kind: 'ask', from: event.who }]);
    case 'rollback':
      return { ...world, live: 'before' };
    case 'beforeWrite':
      return { ...world, owner: { ...world.owner, value: event.value }, unsent: true };
    case 'beforeSent':
      // Its own send to the Library carries no version: the row takes the value as it comes and keeps its version.
      if (world.rows.library === null) return { ...world, unsent: false };
      return { ...withRow(world, 'library', { ...world.rows.library, value: world.owner.value }, []), unsent: false };
    case 'rollForward':
      return { ...world, live: 'this', unsent: false, owner: { ...world.owner, version: rules.startedVersion(world.owner.version, world.unsent) } };
  }
}

/**
 * A restore from the backup. Into a fresh key (today's keeper restore, a new document): nothing of the old key's
 * reaches it, each follower files a new row that has taken nothing, and the owner is numbered at `FRESH_KEY_GEN`, the
 * first generation the key's authority issued. Over the same key (step 6's archive, guarded here before it is built):
 * as a copy without the owner tables, or as old tables that keep them, numbered at the authority's next generation.
 */
function restore(world: World, into: Restore, rules: Rules): World {
  if (world.backup === null) return world;
  if (into === 'freshKey') {
    const restored = rules.restoredVersion(core.ZERO_VERSION, core.FRESH_KEY_GEN);
    if (restored.kind === 'refused') return world;
    const rows: Rows = { library: null, session: null };
    for (const who of world.followers) rows[who] = { value: 'new', version: null };
    return { ...world, issued: core.FRESH_KEY_GEN, backup: null, cursors: FIRST_CURSORS, rows, net: [], owner: { value: world.backup.owner.value, version: restored.version } };
  }
  const stored: OwnerStore = into === 'oldTables' ? world.backup : { owner: { ...world.backup.owner, version: core.ZERO_VERSION }, cursors: FIRST_CURSORS };
  const gen = rules.authorityGen(world.issued);
  const restored = rules.restoredVersion(stored.owner.version, gen);
  if (restored.kind === 'refused') return world;
  return { ...world, issued: gen, cursors: stored.cursors, owner: { value: stored.owner.value, version: restored.version } };
}

function withRow(world: World, who: Who, row: Held | null, sent: Msg[]): World {
  return { ...world, rows: { ...world.rows, [who]: row }, net: [...world.net, ...sent] };
}

function deliver(world: World, index: number, keep: boolean, rules: Rules): World {
  const msg = world.net[index];
  const net = keep ? world.net : world.net.filter((_, at) => at !== index);
  if (msg.kind === 'ask') {
    const next = rules.asked(world.cursors[msg.from], world.owner.version);
    return { ...world, net, owner: { ...world.owner, version: next.version }, cursors: { ...world.cursors, [msg.from]: next.cursor } };
  }
  if (msg.kind === 'answer') {
    return { ...world, net, cursors: { ...world.cursors, [msg.from]: rules.settledCursor(world.cursors[msg.from], msg.delivery, world.owner.version) } };
  }
  const row = world.rows[msg.to];
  const answer = rules.answerDelivery(row, msg.delivery.version);
  const after = answer.kind === 'applied' ? { value: msg.value, version: msg.delivery.version } : row;
  return withRow({ ...world, net }, msg.to, after, [{ kind: 'answer', from: msg.to, delivery: msg.delivery, answer }]);
}

function quiet(world: World, rules: Rules): boolean {
  return world.net.length === 0 && world.followers.every((who) => !rules.owes(world.cursors[who], world.owner.version));
}

/**
 * Delivers what is owed, a round at a time, this release live again; null when it does not come to rest, as a
 * delivery that never settles.
 */
function drain(start: World, rules: Rules): World | null {
  let world = start.live === 'before' ? step(start, { kind: 'rollForward' }, rules) : start;
  for (let round = 0; round < 8; round++) {
    for (const to of world.followers) world = step(world, { kind: 'flush', to }, rules);
    while (world.net.length > 0) world = step(world, { kind: 'deliver', index: 0, keep: false }, rules);
    if (quiet(world, rules)) return world;
  }
  return null;
}

/** A follower without a row (deleted, not made again) holds nothing to agree on; every row must. */
function agrees(world: World): boolean {
  return world.followers.every((who) => world.rows[who] === null || world.rows[who].value === world.owner.value);
}

function moves(world: World, budget: Budget, rules: Rules): { event: Event; budget: Budget }[] {
  const out: { event: Event; budget: Budget }[] = [];
  const spend = (key: keyof Budget, event: Event): void => {
    if (budget[key] > 0) out.push({ event, budget: { ...budget, [key]: budget[key] - 1 } });
  };
  const thisLive = world.live === 'this';
  if (thisLive) {
    spend('writes', { kind: 'write', value: `v${budget.writes}` });
    spend('backups', { kind: 'backup' });
    if (world.backup !== null) for (const into of RESTORES) spend('restores', { kind: 'restore', into });
    spend('rollbacks', { kind: 'rollback' });
  } else {
    spend('writes', { kind: 'beforeWrite', value: `b${budget.writes}` });
    // An assumption of timing, not of order, in both directions: the release before's send is instant here and offered
    // only before the roll forward. So neither a send this release had out landing after the release before's (sent
    // seconds later, after its index delay) nor the release before's send still out when this release starts again
    // landing after this release's delivery is driven. Either leaves the row at the older send's listing beside the
    // owner's version, with nothing owed; both are one class, an earlier call on the same path overtaken by a later one.
    if (world.unsent && !world.net.some((msg) => msg.kind === 'send')) out.push({ event: { kind: 'beforeSent' }, budget });
    out.push({ event: { kind: 'rollForward' }, budget });
  }
  for (const who of world.followers) {
    if (thisLive && world.net.length < 3 && rules.owes(world.cursors[who], world.owner.version)) out.push({ event: { kind: 'flush', to: who }, budget });
    spend('remakes', { kind: 'rowRemade', who });
    if (world.rows[who] !== null) spend('deletes', { kind: 'rowDeleted', who });
    if (world.backup !== null) spend('rewinds', { kind: 'followerRewound', who });
  }
  // While the release before runs the owner, sends already out still land; nothing reaches the owner's cursors.
  world.net.forEach((msg, index) => {
    if (!thisLive && msg.kind !== 'send') return;
    out.push({ event: { kind: 'deliver', index, keep: false }, budget });
    spend('dupes', { kind: 'deliver', index, keep: true });
  });
  return out;
}

type Node = { world: World; budget: Budget };
/** How many states the search reached, and the trace to the first broken promise. */
type Search = { states: number; broken: string | null };

/** Any message in flight may be delivered next, so their order is no part of the state: two orders are one state. */
function inFlightAsSet(world: World): World {
  const net = world.net.map((msg) => ({ msg, key: JSON.stringify(msg) })).toSorted((a, b) => a.key.localeCompare(b.key)).map(({ msg }) => msg);
  return { ...world, net };
}

function keyOf(node: Node): string {
  return createHash('sha1').update(JSON.stringify(node)).digest('base64');
}

/** The first promise `world` breaks, or null. */
function brokenPromise(world: World, rules: Rules): string | null {
  const drained = drain(world, rules);
  if (drained === null) return '=> delivery never comes to rest';
  if (!agrees(drained)) return '=> delivery comes to rest with a row apart from the owner';
  const followed = drain(step(drained, { kind: 'write', value: 'after' }, rules), rules);
  if (followed === null || !agrees(followed)) return "=> a row refuses the owner's next write";
  return null;
}

/** The follower other than the asker whose debt the owner's taking of an ask changed, or null. */
function askMovedAnother(before: World, event: Event, after: World, rules: Rules): string | null {
  if (event.kind !== 'deliver') return null;
  const msg = before.net[event.index];
  if (msg.kind !== 'ask') return null;
  const moved = before.followers.find((who) => who !== msg.from && rules.owes(before.cursors[who], before.owner.version) !== rules.owes(after.cursors[who], after.owner.version));
  return moved === undefined ? null : `=> the ask of ${msg.from} changed what ${moved} is owed`;
}

/** A row made before the listing's step has taken no versioned delivery: it holds the owner's value, at null. */
function startWorld(followers: readonly Who[]): World {
  const rows: Rows = { library: null, session: null };
  for (const who of followers) rows[who] = { value: 'start', version: null };
  return { owner: { value: 'start', version: core.ZERO_VERSION }, cursors: FIRST_CURSORS, followers, issued: 0, backup: null, rows, net: [], live: 'this', unsent: false };
}

function search(rules: Rules, { followers, budget }: Searched): Search {
  const start: Node = { world: startWorld(followers), budget };
  // Each state keeps only the step that reached it; the trace is rebuilt once, for a broken promise.
  const parent = new Map<string, { from: string; label: string } | null>([[keyOf(start), null]]);
  const trace = (at: string, last: string): string => {
    const lines = [last];
    for (let link = parent.get(at); link !== null && link !== undefined; link = parent.get(link.from)) lines.unshift(link.label);
    return lines.join('\n  ');
  };
  // A searched state is dropped from the queue: only the keys stay, for the trace.
  const queue: (Node | null)[] = [start];
  for (let i = 0; i < queue.length; i++) {
    const node = queue[i];
    if (node === null) continue;
    queue[i] = null;
    const key = keyOf(node);
    const broken = brokenPromise(node.world, rules);
    if (broken !== null) return { states: parent.size, broken: trace(key, broken) };
    for (const { event, budget: left } of moves(node.world, node.budget, rules)) {
      const next: Node = { world: inFlightAsSet(step(node.world, event, rules)), budget: left };
      const moved = askMovedAnother(node.world, event, next.world, rules);
      if (moved !== null) return { states: parent.size, broken: trace(key, `${JSON.stringify(event)}\n  ${moved}`) };
      const nextKey = keyOf(next);
      if (parent.has(nextKey)) continue;
      parent.set(nextKey, { from: key, label: JSON.stringify(event) });
      queue.push(next);
    }
    if (i > 0 && i % 500_000 === 0) console.error(`  ${i} searched, ${parent.size} found`);
  }
  return { states: parent.size, broken: null };
}

const NONE: Budget = { writes: 2, backups: 0, restores: 0, rewinds: 0, deletes: 0, remakes: 0, dupes: 1, rollbacks: 0 };

/** A world: the followers filed with the key, and how many of each event the search may spend. */
type Searched = { followers: readonly Who[]; budget: Budget };
const LIBRARY = ['library'] as const satisfies readonly Who[];

/** Each world searched whole: together they hold every event, and one world with all of them outgrows the box. */
const WORLDS = {
  'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)': { followers: LIBRARY, budget: { ...NONE, backups: 1, restores: 2 } },
  'restored, and the row made again from a copy': { followers: LIBRARY, budget: { ...NONE, backups: 1, restores: 1, remakes: 1 } },
  'follower rewound to a backup': { followers: LIBRARY, budget: { ...NONE, backups: 1, rewinds: 1 } },
  'row deleted, then made again from a copy': { followers: LIBRARY, budget: { ...NONE, deletes: 1, remakes: 1 } },
  'two followers, one row made again from a copy': { followers: FOLLOWERS, budget: { ...NONE, remakes: 1 } },
  'the release before live again, twice': { followers: LIBRARY, budget: { ...NONE, writes: 3, rollbacks: 2 } },
} satisfies Record<string, Searched>;

/** The world each variant must break in, so a variant's break is pinned to the event it guards. */
const BREAKS_IN = [
  ['seqOnly', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['applyAny', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['unreceivedAsZero', 'row deleted, then made again from a copy'],
  ['clearOnAnyAck', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['ackWithoutLife', 'follower rewound to a backup'],
  ['neverSettles', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['genFromStorage', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['authorityRepeats', 'restored twice, into a fresh key or over the same key from a copy or old tables (step 6)'],
  ['askNumbersKey', 'two followers, one row made again from a copy'],
  ['owesOnlyPastZero', 'row deleted, then made again from a copy'],
  ['startsOnlyAtZero', 'the release before live again, twice'],
] as const satisfies readonly (readonly [keyof typeof VARIANTS, keyof typeof WORLDS])[];

describe('fact engine core, every order', () => {
  it.each(Object.entries(WORLDS))('holds every promise over every reachable state: %s', (name, world) => {
    const { states, broken } = search(ENGINE, world);
    console.log(`engine, ${name}: ${states} states`);
    expect(broken).toBeNull();
  }, 1_800_000);

  it.each(BREAKS_IN)('breaks when %s replaces the engine’s decision', (name, world) => {
    const { states, broken } = search(VARIANTS[name], WORLDS[world]);
    console.log(`${name}: broken in ${world} after ${states} states\n  ${broken}`);
    expect(broken).not.toBeNull();
  }, 1_800_000);
});
