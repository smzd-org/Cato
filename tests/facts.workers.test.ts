import { env } from 'cloudflare:workers';
import { reset } from 'cloudflare:test';
import { afterEach, describe, expect, it } from 'vitest';
import { FRESH_KEY_GEN } from '../src';
import { COMMAND_KEPT_MS } from '../src/command';

afterEach(async () => {
  await reset();
});

function pair() {
  const key = crypto.randomUUID();
  const shelfName = crypto.randomUUID();
  return { key, shelfName, note: env.FACT_NOTE.getByName(key), shelf: env.FACT_SHELF.getByName(shelfName) };
}

describe('a followed fact between two real objects', () => {
  it('ends equal to the owner when its sends arrive reordered and repeated', async () => {
    const { key, shelfName, note, shelf } = pair();
    await shelf.file(key);
    await note.retitle(key, 'Herons');
    expect(await note.deliver(key, shelfName, 'hold')).toEqual({ kind: 'unreachable', reason: `held back delivery of ${key} at 0.1` });
    await note.retitle(key, 'Kingfishers');
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 2 } });
    const [late, current] = await note.envelopes();
    expect(await shelf.apply(late)).toEqual({ kind: 'held', version: { gen: 0, seq: 2 } });
    expect(await shelf.apply(current)).toEqual({ kind: 'held', version: { gen: 0, seq: 2 } });
    expect(await shelf.row(key)).toEqual({ title: 'Kingfishers', src_gen: 0, src_seq: 2 });
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'current' });
  });

  it('owes a rebuilt follower everything once it asks, and an answer from its old life settles nothing', async () => {
    const { key, shelfName, note, shelf } = pair();
    await shelf.file(key);
    await note.retitle(key, 'Herons');
    await shelf.rebuild();
    // The shelf asks while the note's send of its old life is out: the answer that comes back is that life's.
    expect(await note.deliver(key, shelfName, 'askDuringSend')).toEqual({ kind: 'applied', version: { gen: 0, seq: 1 } });
    expect(await note.owes(key, shelfName)).toBe(true);
    await shelf.rebuild();
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 1 } });
    expect(await note.owes(key, shelfName)).toBe(false);
    expect(await shelf.row(key)).toEqual({ title: 'Herons', src_gen: 0, src_seq: 1 });
  });

  it('settles an absent row, and owes the row once it is filed again and asks', async () => {
    const { key, shelfName, note, shelf } = pair();
    await note.retitle(key, 'Herons');
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'absent' });
    expect(await note.owes(key, shelfName)).toBe(false);
    await shelf.file(key);
    await note.ask(key, shelfName);
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 1 } });
    expect(await shelf.row(key)).toEqual({ title: 'Herons', src_gen: 0, src_seq: 1 });
  });

  it('delivers on ask a key its owner never numbered, at 0.0, to the asking row only', async () => {
    const { key, shelfName, note, shelf } = pair();
    const otherName = crypto.randomUUID();
    const other = env.FACT_SHELF.getByName(otherName);
    await note.writtenBefore('Herons');
    await shelf.file(key);
    await other.file(key);
    expect(await note.owes(key, shelfName)).toBe(false);
    await note.ask(key, shelfName);
    expect(await note.version(key)).toEqual({ gen: 0, seq: 0 });
    expect(await note.owes(key, otherName)).toBe(false);
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 0 } });
    expect(await shelf.row(key)).toEqual({ title: 'Herons', src_gen: 0, src_seq: 0 });
    expect(await note.owes(key, shelfName)).toBe(false);
    expect(await note.deliver(key, otherName)).toEqual({ kind: 'current' });
    expect(await other.row(key)).toEqual({ title: '', src_gen: null, src_seq: null });
  });

  it('numbers at its start the change the release before left unsent, past what the follower holds, and nothing else', async () => {
    const { key, shelfName, note, shelf } = pair();
    await shelf.file(key);
    await note.retitle(key, 'Herons');
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 1 } });
    await note.writtenBefore('Kingfishers');
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'current' });

    expect(await note.start(key, true)).toEqual({ gen: 0, seq: 2 });
    expect(await note.owes(key, shelfName)).toBe(true);
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 0, seq: 2 } });
    expect(await shelf.row(key)).toEqual({ title: 'Kingfishers', src_gen: 0, src_seq: 2 });
    expect(await note.start(key, false)).toEqual({ gen: 0, seq: 2 });
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'current' });
  });

  it('numbers a restore into a key no follower held at generation 1', async () => {
    const { key, shelfName, note, shelf } = pair();
    expect(await note.restore(key, 'Herons', null, FRESH_KEY_GEN)).toEqual({ kind: 'restored', version: { gen: 1, seq: 0 } });
    await shelf.file(key);
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 1, seq: 0 } });
    expect(await shelf.row(key)).toEqual({ title: 'Herons', src_gen: 1, src_seq: 0 });
  });

  it('numbers each restore by its authority’s rising generation, though the restored tables set its version back', async () => {
    const { key, shelfName, note, shelf } = pair();
    await shelf.file(key);
    const copied = await note.retitle(key, 'Herons');
    await note.retitle(key, 'Kingfishers');
    expect(await note.restore(key, 'Herons', copied, 1)).toEqual({ kind: 'restored', version: { gen: 1, seq: 0 } });
    await note.retitle(key, 'Terns');
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 1, seq: 1 } });
    // The same old tables again: their version names generation 0, and the follower holds 1.1.
    expect(await note.restore(key, 'Herons', copied, 2)).toEqual({ kind: 'restored', version: { gen: 2, seq: 0 } });
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 2, seq: 0 } });
    expect(await shelf.row(key)).toEqual({ title: 'Herons', src_gen: 2, src_seq: 0 });
    // A wiped object restored from a copy without its owner tables.
    expect(await note.restore(key, 'Kingfishers', null, 3)).toEqual({ kind: 'restored', version: { gen: 3, seq: 0 } });
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 3, seq: 0 } });
    expect(await shelf.row(key)).toEqual({ title: 'Kingfishers', src_gen: 3, src_seq: 0 });
  });

  it.each([0, -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1])('refuses a restore handed generation %s, and the restore writes nothing', async (gen) => {
    const { key, note } = pair();
    const before = await note.retitle(key, 'Herons');
    expect(await note.restore(key, 'Kingfishers', null, gen)).toEqual({ kind: 'refused', reason: `a restore's generation must be a safe integer of 1 or more; received ${gen}` });
    expect(await note.version(key)).toEqual(before);
    expect(await note.storedTitle()).toBe('Herons');
  });

  it('answers unreadable, without a throw, a delivery that does not decode, and writes nothing', async () => {
    const { key, shelf } = pair();
    await shelf.file(key);
    expect(await shelf.follow({ fact: 'note.title', key, version: { gen: 0, seq: -1 }, life: 0, value: { title: 'Herons' } })).toMatchObject({ answer: { kind: 'unreadable' }, written: null });
    const undecoded = await shelf.follow({ fact: 'note.title', key, version: { gen: 0, seq: 1 }, life: 0, value: { name: 'Herons' } });
    expect(undecoded.answer.kind === 'unreadable' && undecoded.answer.reason).toContain(`for ${key} carries a value that does not decode`);
    expect(await shelf.follow({ fact: 'shelf.label', key, version: { gen: 0, seq: 1 }, life: 0, value: { title: 'Herons' } })).toMatchObject({ answer: { kind: 'unreadable', reason: 'delivery of note.title carries fact shelf.label' } });
    expect(await shelf.follow(null)).toMatchObject({ answer: { kind: 'unreadable' } });
    expect(await shelf.row(key)).toEqual({ title: '', src_gen: null, src_seq: null });
  });

  it('relays at the upstream owner’s version, so its followers compare on the same line and a late upstream delivery moves nothing', async () => {
    const { key, shelfName, note, shelf } = pair();
    await shelf.file(key);
    expect(await note.relay(key, 'Kingfishers', { gen: 1, seq: 4 })).toEqual({ gen: 1, seq: 4 });
    expect(await note.relay(key, 'Herons', { gen: 0, seq: 9 })).toEqual({ gen: 1, seq: 4 });
    expect(await note.deliver(key, shelfName)).toEqual({ kind: 'applied', version: { gen: 1, seq: 4 } });
    expect(await shelf.row(key)).toEqual({ title: 'Kingfishers', src_gen: 1, src_seq: 4 });
  });
});

describe('a fact its owner object changes by command', () => {
  const herons = { commandId: 'write-herons', command: { kind: 'write', text: 'Herons' } } as const;
  const terns = { commandId: 'write-terns', command: { kind: 'write', text: 'Terns' } } as const;

  it('decides on the state it holds, and answers a repeated command as it did the first time', async () => {
    const { key, note } = pair();
    expect(await note.sign(key, herons)).toEqual({ kind: 'applied', changed: true });
    expect(await note.sign(key, terns)).toEqual({ kind: 'applied', changed: true });
    // A retry after a lost reply writes nothing again over the later command.
    expect(await note.sign(key, herons)).toEqual({ kind: 'applied', changed: true });
    expect(await note.storedSign()).toEqual({ text: 'Terns', sealed: false });
  });

  it('applies a command that leaves the value as it was without a change, so no follower is owed anything', async () => {
    const { key, note } = pair();
    await note.sign(key, herons);
    expect(await note.sign(key, { ...herons, commandId: 'write-herons-again' })).toEqual({ kind: 'applied', changed: false });
  });

  it('keeps a refusal that holds for good, and decides a passing one again', async () => {
    const { key, note } = pair();
    const blank = { commandId: 'write-blank', command: { kind: 'write', text: '' } } as const;
    expect(await note.sign(key, blank)).toEqual({ kind: 'blank' });
    await note.sign(key, { commandId: 'seal', command: { kind: 'seal' } });
    expect(await note.sign(key, blank)).toEqual({ kind: 'sealed' });
    expect(await note.sign(key, blank)).toEqual({ kind: 'sealed' });
    expect(await note.storedSign()).toEqual({ text: '', sealed: true });
  });

  it('forgets an answer older than any retry of its command, and decides that command again', async () => {
    const { key, note } = pair();
    await note.sign(key, herons, 1_000);
    await note.sign(key, terns, 1_000);
    expect(await note.sign(key, herons, 1_000 + COMMAND_KEPT_MS + 1)).toEqual({ kind: 'applied', changed: true });
    expect(await note.storedSign()).toEqual({ text: 'Herons', sealed: false });
  });

  it('decides again, without a throw, a command whose kept answer no longer reads as an answer', async () => {
    const { key, note } = pair();
    await note.sign(key, herons);
    await note.spoilKeptAnswer('write-herons', '{"kind":"lost"}');
    expect(await note.sign(key, herons)).toEqual({ kind: 'applied', changed: false });
    expect(await note.storedSign()).toEqual({ text: 'Herons', sealed: false });
  });
});
