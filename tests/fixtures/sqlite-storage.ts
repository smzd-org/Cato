import { DatabaseSync, type StatementSync } from 'node:sqlite';

/*
 * A Durable Object's `SqlStorage` over an in-memory SQLite, for a test in the Node pool that drives a class reading
 * its object's tables (a model that rebuilds the object at every step). Same SQL dialect as the object's own SQLite.
 * Node's own SQLite, so a clone installs with no native build.
 */

/** Takes no constructor arguments, as `SqlStorage.Cursor` declares: `of` fills it. */
class SqliteCursor<T extends Record<string, SqlStorageValue>> {
  columnNames: string[] = [];
  rowsWritten = 0;
  private rows: T[] = [];
  private iterator: Iterator<T> = this.rows[Symbol.iterator]();

  static of<T extends Record<string, SqlStorageValue>>(rows: T[], columnNames: string[], rowsWritten: number): SqliteCursor<T> {
    const cursor = new SqliteCursor<T>();
    cursor.rows = rows;
    cursor.iterator = rows[Symbol.iterator]();
    cursor.columnNames = columnNames;
    cursor.rowsWritten = rowsWritten;
    return cursor;
  }

  get rowsRead(): number {
    return this.rows.length;
  }

  next(): { done?: false; value: T } | { done: true; value?: never } {
    const step = this.iterator.next();
    return step.done === true ? { done: true } : { value: step.value };
  }

  toArray(): T[] {
    return [...this.rows];
  }

  one(): T {
    const [row, ...more] = this.rows;
    if (row === undefined || more.length > 0) throw new Error(`expected exactly one row; received ${this.rows.length}`);
    return row;
  }

  *raw<U extends SqlStorageValue[]>(): IterableIterator<U> {
    for (const row of this.rows) yield this.columnNames.map((name) => row[name] ?? null) as U;
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this.rows[Symbol.iterator]();
  }
}

class SqliteStatement {}

/** A fresh, empty object storage. */
export function sqliteStorage(): SqlStorage {
  const db = new DatabaseSync(':memory:');
  // A model runs the same few queries at every step; SQLite re-prepares a cached statement itself after a schema change.
  const prepared = new Map<string, StatementSync>();
  return {
    exec<T extends Record<string, SqlStorageValue>>(query: string, ...bindings: SqlStorageValue[]): SqlStorageCursor<T> {
      if (bindings.length === 0 && query.split(';').filter((part) => part.trim() !== '').length > 1) {
        db.exec(query);
        return SqliteCursor.of<T>([], [], 0);
      }
      const statement = prepared.get(query) ?? db.prepare(query);
      prepared.set(query, statement);
      const columnNames = statement.columns().map(({ name }) => name);
      const values = bindings.map((value) => (value instanceof ArrayBuffer ? new Uint8Array(value) : value));
      if (columnNames.length === 0) return SqliteCursor.of<T>([], [], Number(statement.run(...values).changes));
      return SqliteCursor.of<T>(statement.all(...values) as T[], columnNames, 0);
    },
    get databaseSize() {
      return 0;
    },
    Cursor: SqliteCursor,
    Statement: SqliteStatement,
  };
}
