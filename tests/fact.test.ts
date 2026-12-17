import { describe, expect, it } from 'vitest';
import { z as z3 } from 'zod';
import { z as z4 } from 'zod/v4';
import type { Version } from '../src/core';
import { defineFact, type Fact } from '../src/fact';
import { defineFollow } from '../src/follow';
import type { StandardSchemaV1 } from '../src/standard-schema';

type Title = { title: string; pinned: boolean };
type Shelf = Map<string, { value: Title; version: Version | null }>;

/** A follower whose rows live in a map: a key filed with no title yet takes any version. */
function shelfOf(fact: Fact<'note.title', Title>) {
  const follow = defineFollow(fact, {
    held: (shelf: Shelf, key) => {
      const row = shelf.get(key);
      return row === undefined ? null : { row: key, version: row.version };
    },
    write: (shelf, key, value, version) => {
      shelf.set(key, { value, version });
    },
  });
  const shelf: Shelf = new Map([['n1', { value: { title: '', pinned: false }, version: null }]]);
  return { shelf, apply: (delivered: unknown) => follow.apply(shelf, delivered) };
}

/** A shape written against the Standard Schema interface alone, with no library behind it. */
const handWritten: StandardSchemaV1<unknown, Title> = {
  '~standard': {
    version: 1,
    vendor: 'hand',
    validate: (value) => typeof value === 'object' && value !== null && 'title' in value && typeof value.title === 'string'
      ? { value: { title: value.title, pinned: 'pinned' in value && value.pinned === true } }
      : { issues: [{ message: 'expected a title', path: [{ key: 'title' }] }] },
  },
};

const shapes = {
  'zod 3': z3.object({ title: z3.string(), pinned: z3.boolean().default(false) }),
  'zod 4': z4.object({ title: z4.string(), pinned: z4.boolean().default(false) }),
  'a hand-written Standard Schema': handWritten,
};

const delivery = { fact: 'note.title', key: 'n1', version: { gen: 0, seq: 1 }, life: 0 };

describe('a fact shape', () => {
  it.each(Object.entries(shapes))('decodes with %s, and the follower writes what it decodes to', (_, shape) => {
    const { shelf, apply } = shelfOf(defineFact({ name: 'note.title', shape }));
    // The release before sends no `pinned`: the shape's default is what the follower holds.
    expect(apply({ ...delivery, value: { title: 'Herons' } }).answer).toEqual({ kind: 'applied', version: { gen: 0, seq: 1 } });
    expect(shelf.get('n1')).toEqual({ value: { title: 'Herons', pinned: false }, version: { gen: 0, seq: 1 } });
    const refused = apply({ ...delivery, version: { gen: 0, seq: 2 }, value: { name: 'Herons' } }).answer;
    expect(refused.kind === 'refused' && refused.reason).toContain('delivery of note.title for n1 carries a value that does not decode: title');
  });

  it('that answers asynchronously throws inside the follower, so the delivery stays owed rather than refused for good', () => {
    const asynchronous: StandardSchemaV1<unknown, Title> = { '~standard': { version: 1, vendor: 'async', validate: (value) => Promise.resolve(handWritten['~standard'].validate(value)) } };
    const { shelf, apply } = shelfOf(defineFact({ name: 'note.title', shape: asynchronous }));
    expect(() => apply({ ...delivery, value: { title: 'Herons' } })).toThrow(TypeError);
    expect(shelf.get('n1')?.version).toBeNull();
  });

  it('is never reached by an envelope whose own fields do not decode', () => {
    const { shelf, apply } = shelfOf(defineFact({ name: 'note.title', shape: handWritten }));
    for (const wrong of [{ version: { gen: 0, seq: 1, at: 1 } }, { version: { gen: 0, seq: 1.5 } }, { key: '' }, { life: -1 }, { fact: 3 }]) {
      expect(apply({ ...delivery, ...wrong, value: { title: 'Herons' } }).answer).toMatchObject({ kind: 'refused' });
    }
    expect(shelf.get('n1')?.version).toBeNull();
  });
});
