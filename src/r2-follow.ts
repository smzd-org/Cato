import { newer, ZERO_VERSION, type Version } from './core';

/*
 * An R2 object that follows an owner's fact by version (sync-engine step 5): the owner decides and numbers, and any
 * writer of the object (a press, a scheduled hour, a rerun, a second tab) lands only over an older version, by a
 * compare-and-set on the ETag it read. R2 has no conditional delete, and a create after a bare delete brings an object
 * back, so a removal is written through here as a tombstone body, never deleted. The ETag is the hash of the body, so a
 * caller puts the version in the body too: two writes of the same bytes at different versions are then two ETags.
 */

/** The version metadata a follower object carries beside the caller's own. */
type VersionMetadata = { gen: string; seq: string };

/** What the object at the key holds: its version and the ETag a write over it must match. */
export type StoredFollower = { version: Version; etag: string };

/** A write over `stored` when it is older than ours; held when it is not, so a late or repeated write changes nothing. */
export type FollowStep = { kind: 'held'; stored: Version } | { kind: 'put'; onlyIf: R2Conditional | Headers };

export function followStep(stored: StoredFollower | null, ours: Version): FollowStep {
  if (stored === null) return { kind: 'put', onlyIf: new Headers({ 'If-None-Match': '*' }) };
  if (!newer(ours, stored.version)) return { kind: 'held', stored: stored.version };
  return { kind: 'put', onlyIf: { etagMatches: stored.etag } };
}

/** Writes crossing at one key settle in a few rounds; past this the store is answering neither way, an outage. */
const FOLLOW_ATTEMPTS = 5;

export type FollowerWrite = {
  version: Version;
  body: string;
  /** The caller's own metadata, stored beside the version. */
  meta: Record<string, string>;
  /** The version of an object written with no `gen`/`seq` metadata: the release before's, by its own field. */
  unversioned?: (meta: Record<string, string>) => Version;
};

export type FollowerAnswer =
  | { kind: 'applied' }
  /** The object holds this version or a newer one. */
  | { kind: 'held'; stored: Version }
  /** Every attempt lost its compare-and-set to another write; the caller reports it and the next run writes again. */
  | { kind: 'outage'; attempts: number };

/** What a head of the key found, as `followStep` decides on it; null when nothing is stored. */
export function storedFollower(head: Pick<R2Object, 'customMetadata' | 'etag'> | null, unversioned: FollowerWrite['unversioned']): StoredFollower | null {
  if (head === null) return null;
  const meta = head.customMetadata ?? {};
  const gen = Number(meta.gen);
  const seq = Number(meta.seq);
  const version = Number.isSafeInteger(gen) && Number.isSafeInteger(seq) ? { gen, seq } : unversioned?.(meta) ?? ZERO_VERSION;
  return { version, etag: head.etag };
}

/** Writes `write.body` at `key` when the object there is older than `write.version`, and answers what the key holds. */
export async function writeFollower(bucket: R2Bucket, key: string, write: FollowerWrite): Promise<FollowerAnswer> {
  const customMetadata = { ...write.meta, gen: String(write.version.gen), seq: String(write.version.seq) } satisfies Record<string, string> & VersionMetadata;
  for (let attempt = 0; attempt < FOLLOW_ATTEMPTS; attempt += 1) {
    const head = await bucket.head(key);
    const step = followStep(storedFollower(head, write.unversioned), write.version);
    if (step.kind === 'held') return { kind: 'held', stored: step.stored };
    if (await bucket.put(key, write.body, { onlyIf: step.onlyIf, customMetadata }) !== null) return { kind: 'applied' };
  }
  return { kind: 'outage', attempts: FOLLOW_ATTEMPTS };
}
