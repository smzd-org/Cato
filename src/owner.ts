import { COMMAND_KEPT_MS, decideOwned, type OwnedAnswer, type OwnedCommandFact, type Refusal } from './command';
import { FIRST_CURSOR, ZERO_VERSION, asked, newer, nextVersion, owes, restoredVersion, settledCursor, startedVersion, type ApplyAnswer, type Cursor, type Restored, type Version } from './core';
import type { Envelope, Fact } from './fact';

/**
 * The owner's tables, written in the same transaction as each change: `FactOwner.install` runs them, and an object
 * whose schema steps are statements carries them as one.
 */
export const FACT_OWNER_TABLES = `
CREATE TABLE IF NOT EXISTS fact_version (fact TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (fact, key));
CREATE TABLE IF NOT EXISTS fact_cursor (fact TEXT NOT NULL, key TEXT NOT NULL, follower TEXT NOT NULL, life INTEGER NOT NULL, gen INTEGER, seq INTEGER, PRIMARY KEY (fact, key, follower));
`;

/**
 * The answers an owner that takes commands keeps, so a repeated command is answered as it was the first time. Laid by
 * its own install, since an object that only follows or only derives (a workspace) climbs past the owner tables
 * without it.
 */
const FACT_COMMAND_TABLE = 'CREATE TABLE IF NOT EXISTS fact_command (fact TEXT NOT NULL, key TEXT NOT NULL, command_id TEXT NOT NULL, answer TEXT NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (fact, key, command_id))';

/** The tables `FactOwner.install` lays, by name: an owner's manifest lists them for its facts. */
export const FACT_OWNER_TABLE_NAMES = ['fact_version', 'fact_cursor'] as const;

/** The table `FactOwner.installCommands` lays. */
export const FACT_COMMAND_TABLE_NAME = 'fact_command';

const FACT_OWNER_TABLE_SET = new Set<string>([...FACT_OWNER_TABLE_NAMES, FACT_COMMAND_TABLE_NAME]);

/**
 * True for a table `FactOwner.install` or `installCommands` lays: a copy of an object's rows that is restored as a new
 * object leaves them out, since the new object's followers and callers have heard nothing of it.
 */
export function isFactOwnerTable(name: string): boolean {
  return FACT_OWNER_TABLE_SET.has(name);
}

/** What one delivery came to: nothing owed, the follower's answer, or a failure to reach it and why. */
export type Delivered = ApplyAnswer | { kind: 'current' } | { kind: 'unreachable'; reason: string };

type CursorRow = { life: number; gen: number | null; seq: number | null };

function cursorOf(row: CursorRow): Cursor {
  return { life: row.life, answered: row.gen === null || row.seq === null ? null : { gen: row.gen, seq: row.seq } };
}

/**
 * The owner side of every fact an object owns, over its own SQLite. Each method's writes run in one synchronous turn,
 * so the object commits them together, inside the caller's transaction when it opens one.
 */
export class FactOwner {
  constructor(private readonly sql: SqlStorage) {}

  /** Writes the owner's tables; run with the object's other schema steps. */
  static install(sql: SqlStorage): void {
    sql.exec(FACT_OWNER_TABLES);
  }

  /** Writes the kept answers' table, for an owner whose facts change by command; run with its other schema steps. */
  static installCommands(sql: SqlStorage): void {
    sql.exec(FACT_COMMAND_TABLE);
  }

  /**
   * Runs a command on a fact this object owns: decided by the fact's step on what `state.held` reads, and a changed
   * value written through `state.write`, which numbers the change its followers take. Called inside the transaction
   * that holds the fact's own rows, so the read, the write and the kept answer commit together. A repeated `commandId`
   * is answered from what was kept; a kept answer that no longer decodes is decided again on the state held now.
   */
  change<Name extends string, Value, Command, R extends Refusal>(
    fact: OwnedCommandFact<Name, Value, Command, R>,
    key: string,
    request: { commandId: string; command: Command },
    state: { held: () => Value | null; write: (value: Value) => void },
    now: number,
  ): OwnedAnswer<R> {
    this.sql.exec('DELETE FROM fact_command WHERE fact = ? AND key = ? AND at < ?', fact.name, key, now - COMMAND_KEPT_MS);
    const kept = this.keptAnswer(fact, key, request.commandId);
    if (kept !== null) return kept;
    const decided = decideOwned(fact, state.held(), request.command);
    if (decided.write !== null) state.write(decided.write);
    if (decided.keep) {
      this.sql.exec('INSERT INTO fact_command (fact, key, command_id, answer, at) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING', fact.name, key, request.commandId, JSON.stringify(decided.answer), now);
    }
    return decided.answer;
  }

  version(fact: Fact<string, unknown>, key: string): Version {
    return this.sql.exec<Version>('SELECT gen, seq FROM fact_version WHERE fact = ? AND key = ?', fact.name, key).toArray()[0] ?? ZERO_VERSION;
  }

  /** The fact's change: called inside the owner's transaction that changed the state its value is read from. */
  touch(fact: Fact<string, unknown>, key: string): Version {
    const version = nextVersion(this.version(fact, key));
    this.writeVersion(fact, key, version);
    return version;
  }

  /**
   * At the owner's start, inside the transaction that clears the release before's mark of a change it did not send
   * (`unsent`): the change is numbered past every cursor (`startedVersion`).
   */
  started(fact: Fact<string, unknown>, key: string, unsent: boolean): Version {
    const current = this.version(fact, key);
    const version = startedVersion(current, unsent);
    if (version !== current) this.writeVersion(fact, key, version);
    return version;
  }

  /**
   * A follower that relays a fact it follows to followers of its own (a workspace to its members' indexes) holds the
   * owner's version as its own: called inside the follow's transaction with the version it just took, so every relayed
   * delivery carries the owner's number and a member's copy compares against the same line as the owner's. False for a
   * version not newer than the one held: the relayer keeps its state as it is.
   */
  followed(fact: Fact<string, unknown>, key: string, version: Version): boolean {
    if (!newer(version, this.version(fact, key))) return false;
    this.writeVersion(fact, key, version);
    return true;
  }

  /**
   * After the owner's state is brought back from a copy, in the restore's transaction: every follower takes it,
   * whatever it holds. `gen` is the restore authority's (`restoredVersion`); a refused one writes nothing.
   */
  restored(fact: Fact<string, unknown>, key: string, gen: number): Restored {
    const restored = restoredVersion(this.version(fact, key), gen);
    if (restored.kind === 'restored') this.writeVersion(fact, key, restored.version);
    return restored;
  }

  /** A follower that lost what it held asks again: it is owed the key's value in a new life. */
  ask(fact: Fact<string, unknown>, key: string, follower: string): Cursor {
    const cursor = asked(this.cursor(fact, key, follower));
    this.writeCursor(fact, key, follower, cursor);
    return cursor;
  }

  /** Every follower of the key, whether it is owed the current version, and what it last answered for in its life. */
  followers(fact: Fact<string, unknown>, key: string): { follower: string; owed: boolean; answered: Version | null }[] {
    const current = this.version(fact, key);
    return this.sql.exec<CursorRow & { follower: string }>('SELECT follower, life, gen, seq FROM fact_cursor WHERE fact = ? AND key = ? ORDER BY follower', fact.name, key).toArray()
      .map((row) => {
        const cursor = { life: row.life, answered: row.gen === null || row.seq === null ? null : { gen: row.gen, seq: row.seq } };
        return { follower: row.follower, owed: owes(cursor, current), answered: cursor.answered };
      });
  }

  /** True while `follower` is owed a version it has not answered for. */
  owes(fact: Fact<string, unknown>, key: string, follower: string): boolean {
    return owes(this.cursor(fact, key, follower), this.version(fact, key));
  }

  /**
   * The keys the owner numbered that `follower` is owed, the first numbered first. A key only asked for, which the
   * owner never numbered, is the business of a holder that names its key.
   */
  owedKeys(fact: Fact<string, unknown>, follower: string): string[] {
    const cursors = new Map(this.sql.exec<CursorRow & { key: string }>('SELECT key, life, gen, seq FROM fact_cursor WHERE fact = ? AND follower = ?', fact.name, follower)
      .toArray().map((row) => [row.key, cursorOf(row)]));
    return this.sql.exec<Version & { key: string }>('SELECT key, gen, seq FROM fact_version WHERE fact = ? ORDER BY rowid', fact.name).toArray()
      .filter(({ key, gen, seq }) => owes(cursors.get(key) ?? FIRST_CURSOR, { gen, seq }))
      .map(({ key }) => key);
  }

  /**
   * Drops a key's version and cursors once none of `followers` is owed it, read in the same synchronous turn as the
   * delete; false, writing nothing, while one is. Only for a key that names one-time work (an ended sign-in), whose
   * followers take a repeat as the same work: a key made again after it is forgotten is numbered from the start.
   */
  forget(fact: Fact<string, unknown>, key: string, followers: readonly string[]): boolean {
    if (followers.some((follower) => this.owes(fact, key, follower))) return false;
    this.sql.exec('DELETE FROM fact_cursor WHERE fact = ? AND key = ?', fact.name, key);
    this.sql.exec('DELETE FROM fact_version WHERE fact = ? AND key = ?', fact.name, key);
    return true;
  }

  /**
   * Sends `follower` the key's latest value, if it is owed one, and settles its cursor on the answer. `read` is called
   * in the same synchronous run that reads the version, so the value is the one that version names.
   */
  async deliver<Name extends string, Value>(fact: Fact<Name, Value>, key: string, read: () => Value, follower: { name: string; send: (envelope: Envelope<Name, Value>) => Promise<ApplyAnswer> }): Promise<Delivered> {
    const cursor = this.cursor(fact, key, follower.name);
    const version = this.version(fact, key);
    if (!owes(cursor, version)) return { kind: 'current' };
    const envelope = { fact: fact.name, key, version, life: cursor.life, value: read() };
    let answer: ApplyAnswer;
    try {
      answer = await follower.send(envelope);
    } catch (error) {
      return { kind: 'unreachable', reason: error instanceof Error ? error.message : String(error) };
    }
    // The cursor is read again: an ask that arrived during the send started a life this answer does not settle.
    this.writeCursor(fact, key, follower.name, settledCursor(this.cursor(fact, key, follower.name), envelope));
    return answer;
  }

  private keptAnswer<R extends Refusal>(fact: Pick<OwnedCommandFact<string, unknown, unknown, R>, 'name' | 'answer'>, key: string, commandId: string): OwnedAnswer<R> | null {
    const row = this.sql.exec<{ answer: string }>('SELECT answer FROM fact_command WHERE fact = ? AND key = ? AND command_id = ?', fact.name, key, commandId).toArray()[0];
    if (row === undefined) return null;
    // Only this class writes the column, by JSON.stringify; an answer of an older shape fails the schema and is decided again.
    const stored: unknown = JSON.parse(row.answer);
    const answer = fact.answer.safeParse(stored);
    return answer.success ? answer.data : null;
  }

  private cursor(fact: Fact<string, unknown>, key: string, follower: string): Cursor {
    const row = this.sql.exec<CursorRow>('SELECT life, gen, seq FROM fact_cursor WHERE fact = ? AND key = ? AND follower = ?', fact.name, key, follower).toArray()[0];
    return row === undefined ? FIRST_CURSOR : cursorOf(row);
  }

  private writeCursor(fact: Fact<string, unknown>, key: string, follower: string, cursor: Cursor): void {
    this.sql.exec(
      'INSERT INTO fact_cursor (fact, key, follower, life, gen, seq) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (fact, key, follower) DO UPDATE SET life = excluded.life, gen = excluded.gen, seq = excluded.seq',
      fact.name, key, follower, cursor.life, cursor.answered?.gen ?? null, cursor.answered?.seq ?? null,
    );
  }

  private writeVersion(fact: Fact<string, unknown>, key: string, version: Version): void {
    this.sql.exec(
      'INSERT INTO fact_version (fact, key, gen, seq) VALUES (?, ?, ?, ?) ON CONFLICT (fact, key) DO UPDATE SET gen = excluded.gen, seq = excluded.seq',
      fact.name, key, version.gen, version.seq,
    );
  }
}
