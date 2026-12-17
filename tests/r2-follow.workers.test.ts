import { env } from 'cloudflare:workers';
import { describe, expect, it } from 'vitest';
import { writeFollower } from '../src';

declare global {
  namespace Cloudflare {
    interface Env {
      FOLLOW_BUCKET: R2Bucket;
    }
  }
}

const entry = (seq: number) => ({ version: { gen: 0, seq }, body: JSON.stringify({ title: `entry ${seq}`, version: seq }), meta: { minutes: String(seq) } });
const tombstone = (seq: number) => ({ version: { gen: 0, seq }, body: JSON.stringify({ removed: { seq } }), meta: { removed: '1' } });

async function stored(key: string) {
  const object = await env.FOLLOW_BUCKET.get(key);
  return object === null ? null : { body: await object.text(), meta: object.customMetadata };
}

describe('an R2 object that follows its owner by version', () => {
  it('keeps the newer of two writes that land in either order, and answers the later one held with what it holds', async () => {
    const key = `follow/${crypto.randomUUID()}`;

    expect(await writeFollower(env.FOLLOW_BUCKET, key, entry(2))).toEqual({ kind: 'applied' });
    expect(await writeFollower(env.FOLLOW_BUCKET, key, entry(1))).toEqual({ kind: 'held', stored: { gen: 0, seq: 2 } });
    expect(await writeFollower(env.FOLLOW_BUCKET, key, entry(2))).toMatchObject({ kind: 'held', stored: { gen: 0, seq: 2 } });
    expect(await stored(key)).toEqual({ body: entry(2).body, meta: { minutes: '2', gen: '0', seq: '2' } });
  });

  it('never brings a withdrawn object back: a late create of the entry finds the tombstone and is held', async () => {
    const key = `follow/${crypto.randomUUID()}`;
    await writeFollower(env.FOLLOW_BUCKET, key, entry(1));

    expect(await writeFollower(env.FOLLOW_BUCKET, key, tombstone(2))).toMatchObject({ kind: 'applied' });
    expect(await writeFollower(env.FOLLOW_BUCKET, key, entry(1))).toEqual({ kind: 'held', stored: { gen: 0, seq: 2 } });
    expect((await stored(key))?.body).toBe(tombstone(2).body);
    expect(await writeFollower(env.FOLLOW_BUCKET, key, entry(3))).toMatchObject({ kind: 'applied' });
    expect((await stored(key))?.body).toBe(entry(3).body);
  });

  it('reads an object the release before wrote by its own field, so an older write loses to it and a newer one replaces it', async () => {
    const key = `follow/${crypto.randomUUID()}`;
    await env.FOLLOW_BUCKET.put(key, 'written before', { customMetadata: { operationVersion: '4' } });
    const unversioned = (meta: Record<string, string>) => ({ gen: 0, seq: Number(meta.operationVersion ?? 0) });

    expect(await writeFollower(env.FOLLOW_BUCKET, key, { ...entry(3), unversioned })).toMatchObject({ kind: 'held', stored: { gen: 0, seq: 4 } });
    expect(await writeFollower(env.FOLLOW_BUCKET, key, { ...entry(5), unversioned })).toMatchObject({ kind: 'applied' });
    expect((await stored(key))?.body).toBe(entry(5).body);
  });

  it('ends at the newest of writes that cross at the same key', async () => {
    const key = `follow/${crypto.randomUUID()}`;
    await writeFollower(env.FOLLOW_BUCKET, key, entry(1));

    const answers = await Promise.all([entry(4), entry(2), tombstone(3)].map((write) => writeFollower(env.FOLLOW_BUCKET, key, write)));
    expect(answers.map((answer) => answer.kind)).not.toContain('outage');
    expect(await stored(key)).toEqual({ body: entry(4).body, meta: { minutes: '4', gen: '0', seq: '4' } });
  });
});
