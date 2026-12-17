import { answerDelivery, type ApplyAnswer, type Version } from './core';
import { decodeEnvelope, type Fact } from './fact';

/**
 * Where a follower keeps one fact, inside the caller's transaction `Tx`: the row it holds for a key with the version
 * that row carries (the row null when it holds none; the version null while the row has taken no versioned delivery),
 * and the write of a newer value over that row, answering `Written`. `held` sees the value delivered, for a follower
 * whose row the delivery itself makes (a version held with no row then, when the value says so).
 */
export type Projection<Tx, Row, Value, Written> = {
  held: (tx: Tx, key: string, value: Value) => { row: Row; version: Version | null } | null;
  write: (tx: Tx, row: Row, value: Value, version: Version) => Written;
};

/** What one delivery came to: the answer the owner receives, and what the write answered when there was one. */
export type Followed<Written> = { answer: ApplyAnswer; written: Written | null };

/** A follower of one fact: it never decides, it takes a newer version only and answers `unreadable` to what does not decode. */
export type Follow<Tx, Written> = {
  /** Applies what an owner delivered inside the caller's transaction, decoded here where it enters. */
  apply: (tx: Tx, delivered: unknown) => Followed<Written>;
};

export function defineFollow<Name extends string, Value, Tx, Row, Written>(fact: Fact<Name, Value>, projection: Projection<Tx, Row, Value, Written>): Follow<Tx, Written> {
  return {
    apply: (tx, delivered) => {
      const decoded = decodeEnvelope(fact, delivered);
      if (decoded.kind === 'unreadable') return { answer: decoded, written: null };
      const { key, value, version } = decoded.envelope;
      const held = projection.held(tx, key, value);
      const answer = answerDelivery(held, version);
      return { answer, written: held !== null && answer.kind === 'applied' ? projection.write(tx, held.row, value, version) : null };
    },
  };
}
