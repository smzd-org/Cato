import { DurableObject } from 'cloudflare:workers';
import { z } from 'zod';
import { defineCommandFact, defineFact, defineFollow, FactOwner, type ApplyAnswer, type Delivered, type Envelope, type Followed, type OwnedAnswer, type Restored, type Version } from '../../src';
import type { Stepped } from '../../src/command';

/** A note's title, owned by the note's object (read from its own row), followed by a shelf's row. */
export const noteTitle = defineFact({ name: 'note.title', shape: z.object({ title: z.string() }) });

type NoteSign = { text: string; sealed: boolean };
export type NoteSignCommand = { kind: 'write'; text: string } | { kind: 'seal' };
const NoteSignRefusalSchema = z.discriminatedUnion('kind', [z.object({ kind: z.literal('sealed') }), z.object({ kind: z.literal('blank') })]);
export type NoteSignAnswer = OwnedAnswer<z.infer<typeof NoteSignRefusalSchema>>;

/**
 * The sign on a note's door, changed only by command at the note: a sealed sign refuses every command for good, and a
 * blank text is refused only until a later command writes one.
 */
export const noteSign = defineCommandFact({
  name: 'note.sign',
  shape: z.object({ text: z.string(), sealed: z.boolean() }),
  refusal: NoteSignRefusalSchema,
  step: (state: NoteSign | null, command: NoteSignCommand): Stepped<NoteSign, z.infer<typeof NoteSignRefusalSchema>> => {
    if (state?.sealed === true) return { kind: 'sealed' };
    if (command.kind === 'seal') return { kind: 'applied', value: { text: state?.text ?? '', sealed: true } };
    return command.text === '' ? { kind: 'blank' } : { kind: 'applied', value: { text: command.text, sealed: false } };
  },
  settles: (refusal) => refusal.kind === 'sealed',
});

declare global {
  namespace Cloudflare {
    interface Env {
      FACT_NOTE: DurableObjectNamespace<NoteObject>;
      FACT_SHELF: DurableObjectNamespace<ShelfObject>;
    }
  }
}

type NoteEnvelope = Envelope<'note.title', { title: string }>;

/** A refused restore generation, thrown out of the restore's transaction so nothing it wrote stays. */
class RestoreRefused extends Error {
  constructor(readonly refused: Extract<Restored, { kind: 'refused' }>) {
    super(refused.reason);
  }
}

/** How a test has the note's send go: delivered, held back as a lost send is, or with the shelf asking during it. */
export type SendTurn = 'deliver' | 'hold' | 'askDuringSend';

export class NoteObject extends DurableObject {
  private readonly owner = new FactOwner(this.ctx.storage.sql);
  /** Every envelope sent, so a test can hand them to the shelf in any order, more than once. */
  private readonly sent: NoteEnvelope[] = [];

  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env);
    FactOwner.install(ctx.storage.sql);
    FactOwner.installCommands(ctx.storage.sql);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS note (id INTEGER PRIMARY KEY CHECK (id = 1), title TEXT NOT NULL)");
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS note_sign (id INTEGER PRIMARY KEY CHECK (id = 1), text TEXT NOT NULL, sealed INTEGER NOT NULL)");
  }

  /** Runs a command on the note's sign at `now`, in one transaction with the sign's own row. */
  sign(key: string, request: { commandId: string; command: NoteSignCommand }, now = Date.now()): NoteSignAnswer {
    const sql = this.ctx.storage.sql;
    return this.ctx.storage.transactionSync(() => this.owner.change(noteSign, key, request, {
      held: () => this.storedSign(),
      write: (value) => sql.exec('INSERT INTO note_sign (id, text, sealed) VALUES (1, ?, ?) ON CONFLICT (id) DO UPDATE SET text = excluded.text, sealed = excluded.sealed', value.text, value.sealed ? 1 : 0),
    }, now));
  }

  storedSign(): NoteSign | null {
    const row = this.ctx.storage.sql.exec<{ text: string; sealed: number }>('SELECT text, sealed FROM note_sign WHERE id = 1').toArray()[0];
    return row === undefined ? null : { text: row.text, sealed: row.sealed === 1 };
  }

  /** Overwrites a kept answer with bytes no release wrote, as a damaged row holds them. */
  spoilKeptAnswer(commandId: string, answer: string): void {
    this.ctx.storage.sql.exec('UPDATE fact_command SET answer = ? WHERE command_id = ?', answer, commandId);
  }

  retitle(key: string, title: string): Version {
    return this.ctx.storage.transactionSync(() => {
      this.writeTitle(title);
      return this.owner.touch(noteTitle, key);
    });
  }

  /** Its title as a release before the fact wrote it: changed, and never numbered. */
  writtenBefore(title: string): void {
    this.writeTitle(title);
  }

  /** Started again after a rollback, `unsent` when the release before changed its title and never sent it. */
  start(key: string, unsent: boolean): Version {
    return this.ctx.storage.transactionSync(() => this.owner.started(noteTitle, key, unsent));
  }

  /**
   * Brought back from a copy holding `title`, its owner tables as the copy kept them, as a restore writes it with the
   * generation its authority hands in; a refused generation rolls the whole restore back.
   */
  restore(key: string, title: string, copied: Version | null, gen: number): Restored {
    try {
      return this.ctx.storage.transactionSync(() => {
        this.ctx.storage.sql.exec('DELETE FROM fact_version');
        this.ctx.storage.sql.exec('DELETE FROM fact_cursor');
        if (copied !== null) this.ctx.storage.sql.exec('INSERT INTO fact_version (fact, key, gen, seq) VALUES (?, ?, ?, ?)', noteTitle.name, key, copied.gen, copied.seq);
        this.writeTitle(title);
        const restored = this.owner.restored(noteTitle, key, gen);
        if (restored.kind === 'refused') throw new RestoreRefused(restored);
        return restored;
      });
    } catch (error) {
      if (error instanceof RestoreRefused) return error.refused;
      throw error;
    }
  }

  storedTitle(): string | null {
    return this.ctx.storage.sql.exec<{ title: string }>('SELECT title FROM note WHERE id = 1').toArray()[0]?.title ?? null;
  }

  /** Takes a title from an owner upstream at that owner's `version`, as a relaying follower applies a delivery. */
  relay(key: string, title: string, version: Version): Version {
    return this.ctx.storage.transactionSync(() => {
      if (this.owner.followed(noteTitle, key, version)) {
        this.ctx.storage.sql.exec('INSERT INTO note (id, title) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET title = excluded.title', title);
      }
      return this.owner.version(noteTitle, key);
    });
  }

  ask(key: string, follower: string): number {
    return this.owner.ask(noteTitle, key, follower).life;
  }

  owes(key: string, follower: string): boolean {
    return this.owner.owes(noteTitle, key, follower);
  }

  version(key: string): Version {
    return this.owner.version(noteTitle, key);
  }

  /** Delivers to the shelf named `follower`, the send going as `turn` says. */
  async deliver(key: string, follower: string, turn: SendTurn = 'deliver'): Promise<Delivered> {
    const shelf = this.env.FACT_SHELF.getByName(follower);
    return this.owner.deliver(noteTitle, key, () => this.title(), {
      name: follower,
      send: async (envelope) => {
        this.sent.push(envelope);
        if (turn === 'hold') throw new Error(`held back delivery of ${envelope.key} at ${envelope.version.gen}.${envelope.version.seq}`);
        if (turn === 'askDuringSend') this.ask(key, follower);
        return shelf.apply(envelope);
      },
    });
  }

  envelopes(): NoteEnvelope[] {
    return this.sent;
  }

  private writeTitle(title: string): void {
    this.ctx.storage.sql.exec('INSERT INTO note (id, title) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET title = excluded.title', title);
  }

  private title() {
    return this.ctx.storage.sql.exec<{ title: string }>('SELECT title FROM note WHERE id = 1').one();
  }
}

/** A shelf row as stored: `src_gen, src_seq` null until it takes a versioned delivery. */
type ShelfRow = { note_id: string; title: string; src_gen: number | null; src_seq: number | null };

/** The shelf's follow of a note's title, over its own SQL inside the shelf's transaction. */
const shelfFollow = defineFollow(noteTitle, {
  held: (sql: SqlStorage, key) => {
    const row = sql.exec<ShelfRow>('SELECT note_id, title, src_gen, src_seq FROM shelf WHERE note_id = ?', key).toArray()[0];
    if (row === undefined) return null;
    return { row, version: row.src_gen === null || row.src_seq === null ? null : { gen: row.src_gen, seq: row.src_seq } };
  },
  write: (sql, row, value, version) => {
    sql.exec('UPDATE shelf SET title = ?, src_gen = ?, src_seq = ? WHERE note_id = ?', value.title, version.gen, version.seq, row.note_id);
    return row.title;
  },
});

/** A follower: one row per note, its version beside it. */
export class ShelfObject extends DurableObject {
  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS shelf (note_id TEXT PRIMARY KEY, title TEXT NOT NULL, src_gen INTEGER, src_seq INTEGER)');
  }

  /** Files a note with no title yet: the owner's delivery fills it. */
  file(key: string): void {
    this.ctx.storage.sql.exec("INSERT INTO shelf (note_id, title) VALUES (?, '') ON CONFLICT (note_id) DO NOTHING", key);
  }

  /** Every row lost, as a rebuilt follower holds: each is filed again empty, having taken nothing. */
  rebuild(): void {
    this.ctx.storage.sql.exec("UPDATE shelf SET title = '', src_gen = NULL, src_seq = NULL");
  }

  /** The follower's answer, and the title the row held before a write it took. */
  follow(delivered: unknown): Followed<string> {
    return this.ctx.storage.transactionSync(() => shelfFollow.apply(this.ctx.storage.sql, delivered));
  }

  apply(delivered: unknown): ApplyAnswer {
    return this.follow(delivered).answer;
  }

  row(key: string): Omit<ShelfRow, 'note_id'> | null {
    return this.ctx.storage.sql.exec<Omit<ShelfRow, 'note_id'>>('SELECT title, src_gen, src_seq FROM shelf WHERE note_id = ?', key).toArray()[0] ?? null;
  }
}
