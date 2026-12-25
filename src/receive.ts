import { validateNow, type StandardSchemaV1 } from './standard-schema';

type Delivery = { key: string; fingerprint: string };
type Fresh<Outcome> = { kind: 'fresh'; outcome: Outcome };
type Held<Outcome> = { kind: 'conflict' } | { kind: 'pending'; retryAt: number } | { kind: 'replay'; outcome: Outcome };
/** Names one claim on a key. Plain data: whoever does the work keeps it while this object sleeps or restarts. */
export type Claim = { key: string; token: string };
type Receipt = { fingerprint: string; lease_until: number | null; outcome: string | null; expires_at: number };

/** The receipts' table, for a schema step written as statements. `Receiver.install` lays the same. */
export const RECEIPT_TABLE = `
CREATE TABLE IF NOT EXISTS cato_receipt (
  scope TEXT NOT NULL, key TEXT NOT NULL, fingerprint TEXT NOT NULL,
  token TEXT, lease_until INTEGER, outcome TEXT, expires_at INTEGER NOT NULL,
  PRIMARY KEY (scope, key),
  CHECK ((token IS NOT NULL AND lease_until IS NOT NULL AND lease_until <= expires_at AND outcome IS NULL)
      OR (token IS NULL AND lease_until IS NULL AND outcome IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS cato_receipt_expiry ON cato_receipt(expires_at);
`;

function deadline(now: number, ms: number): number {
  if (!Number.isSafeInteger(ms) || ms <= 0 || !Number.isSafeInteger(now + ms)) throw new RangeError('Give a positive whole duration in milliseconds within the safe integer range');
  return now + ms;
}

/**
 * One authorized operation in this object. Include the tenant and sender in scope where keys can overlap.
 * Fingerprint the canonical intent independently of the delivery key. Check access before every call, even replay.
 * Set keepMs to cover the retry window from claim and again from completion. At expiry the same key
 * can run again, even with different input. Use a deterministic synchronous schema for stored JSON.
 */
export class Receiver<Input, Outcome> {
  private readonly scope: string;
  private readonly keepMs: number;
  private readonly shape: StandardSchemaV1<Input, Outcome>;

  constructor(private readonly storage: Pick<DurableObjectStorage, 'sql' | 'transactionSync'>, options: { scope: string; keepMs: number; outcome: StandardSchemaV1<Input, Outcome> }) {
    this.scope = options.scope;
    this.keepMs = options.keepMs;
    this.shape = options.outcome;
  }

  /** Run in the receiving object's schema step. Expired rows are reclaimed in small batches on fresh work. */
  static install(sql: SqlStorage): void {
    sql.exec(RECEIPT_TABLE);
  }

  /** Commit the synchronous local write and its JSON result together. Throw to roll both back. */
  receive(request: Delivery, write: () => Input): Fresh<Outcome> | Held<Outcome> {
    return this.start<Fresh<Outcome>>(request, (key, fingerprint, now) => {
      const { json, outcome } = this.result(write);
      this.storage.sql.exec('INSERT INTO cato_receipt (scope, key, fingerprint, outcome, expires_at) VALUES (?, ?, ?, ?, ?)',
        this.scope, key, fingerprint, json, deadline(now, this.keepMs));
      return { kind: 'fresh', outcome };
    });
  }

  /**
   * Only for work across awaits. End the claim with finish or release, from any instance of this object.
   * A crash leaves the key pending. Once the lease ends the next delivery may take the key, so make the lease
   * outlast the work. Reconcile ambiguous remote results before repeating an external action.
   */
  claim(request: Delivery, leaseMs: number): { kind: 'claimed'; claim: Claim } | Held<Outcome> {
    return this.start<{ kind: 'claimed'; claim: Claim }>(request, (key, fingerprint, now) => {
      if (leaseMs > this.keepMs) throw new RangeError('Keep receipts at least as long as the lease');
      const token = crypto.randomUUID();
      this.storage.sql.exec('INSERT INTO cato_receipt (scope, key, fingerprint, token, lease_until, expires_at) VALUES (?, ?, ?, ?, ?, ?)',
        this.scope, key, fingerprint, token, deadline(now, leaseMs), deadline(now, this.keepMs));
      return { kind: 'claimed', claim: { key, token } };
    });
  }

  /**
   * Commit the synchronous local write and its answer under the claim. The claim is good for keepMs, even past its
   * lease, until the key is answered, released or taken by another delivery. After that finish is stale and skips the
   * write.
   */
  finish({ key, token }: Claim, write: () => Input): Fresh<Outcome> | { kind: 'stale' } {
    const { sql } = this.storage;
    return this.storage.transactionSync(() => {
      const now = Date.now();
      const held = sql.exec('SELECT 1 FROM cato_receipt WHERE scope = ? AND key = ? AND token = ? AND expires_at > ?', this.scope, key, token, now);
      if (held.toArray().length === 0) return { kind: 'stale' };
      const { json, outcome } = this.result(write);
      sql.exec(`UPDATE cato_receipt SET token = NULL, lease_until = NULL, outcome = ?, expires_at = ?
        WHERE scope = ? AND key = ? AND token = ? RETURNING 1`, json, deadline(now, this.keepMs), this.scope, key, token).one();
      return { kind: 'fresh', outcome };
    });
  }

  /**
   * Give the key back unanswered so the next delivery can run at once. Only when the work left nothing behind, or can
   * safely run again. An answer or a newer claim stays.
   */
  release({ key, token }: Claim): void {
    this.storage.sql.exec('DELETE FROM cato_receipt WHERE scope = ? AND key = ? AND token = ?', this.scope, key, token);
  }

  private start<T>({ key, fingerprint }: Delivery, fresh: (key: string, fingerprint: string, now: number) => T): T | Held<Outcome> {
    // Lone surrogates would collapse to the same replacement character at the UTF-8 boundary.
    for (const part of [this.scope, key, fingerprint]) {
      if (typeof part !== 'string' || !part || /[\0\uD800-\uDFFF]/u.test(part)) throw new TypeError('Supply non-empty Unicode scope, key and fingerprint without NUL');
    }
    const { sql } = this.storage;
    return this.storage.transactionSync(() => {
      const now = Date.now();
      const row = sql.exec<Receipt>('SELECT fingerprint, lease_until, outcome, expires_at FROM cato_receipt WHERE scope = ? AND key = ?', this.scope, key).toArray()[0];
      if (row && row.expires_at > now) {
        if (row.fingerprint !== fingerprint) return { kind: 'conflict' };
        if (row.outcome !== null) return { kind: 'replay', outcome: this.decode(row.outcome) };
        if (row.lease_until !== null && row.lease_until > now) return { kind: 'pending', retryAt: row.lease_until };
      }
      // Remove a spent key before the callback. A recursive receipt then collides on INSERT and rolls back both.
      if (row) sql.exec('DELETE FROM cato_receipt WHERE scope = ? AND key = ?', this.scope, key);
      sql.exec('DELETE FROM cato_receipt WHERE rowid IN (SELECT rowid FROM cato_receipt WHERE expires_at <= ? ORDER BY expires_at LIMIT 8)', now);
      return fresh(key, fingerprint, now);
    });
  }

  private result(write: () => Input) {
    const value = write();
    if (value instanceof Promise) throw new TypeError('Use claim for asynchronous work and finish with a synchronous write');
    const json = JSON.stringify(value);
    return { json, outcome: this.decode(json) };
  }

  // Decode the exact bytes on both paths, including defaults and transforms on the first answer.
  private decode(json: string): Outcome {
    const decoded = validateNow(this.scope, this.shape, JSON.parse(json));
    if (decoded.kind === 'invalid') throw new TypeError('Receipt does not match the outcome schema. Check compatibility with retained answers');
    return decoded.value;
  }
}
