# Cato — Monotonic sync engine for Cloudflare Durable Objects

One owner. Versioned facts. Copies that never go backwards.

## The problem

A Durable Object keeping a copy of another's data must catch up when the owner changes. A send after the write is lost
if the owner is evicted or the copy's Worker is down, leaving the copy stale with nothing to say so. If you retry, an
older send can land after a newer one and roll the copy back. When Workers deploy one after another, a copy on the
older release may refuse a newer shape and stay stale.

One object owns a fact, numbers every change, and retries what each follower is owed. Other Durable Objects, R2 objects,
and outside effects follow it by that number, and copies take newer versions only.

## Example

A note object owns its title, and a shelf object keeps a copy in its own row. `Env` is your Worker's, with the shelf
bound as `SHELF`:

```ts
import { DurableObject } from 'cloudflare:workers';
import { z } from 'zod';
import { defineFact, defineFollow, FactDelivery, FactOwner, type ApplyAnswer } from '@smzd/cato';

const noteTitle = defineFact({ name: 'note.title', shape: z.object({ title: z.string() }) });

export class Note extends DurableObject<Env> {
  private readonly sql = this.ctx.storage.sql;
  private readonly owner = new FactOwner(this.sql);
  private readonly delivery = new FactDelivery(noteTitle, {
    sql: this.sql,
    read: () => this.sql.exec<{ title: string }>('SELECT title FROM note').one(),
    followers: () => [{ name: 'shelf', send: (envelope) => this.env.SHELF.getByName('shelf').apply(envelope) }],
    scheduleAlarm: () => this.book(),
  });

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    FactOwner.install(ctx.storage.sql);
    FactOwner.installDeliveryIndex(ctx.storage.sql);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS note (id INTEGER PRIMARY KEY CHECK (id = 1), title TEXT NOT NULL)');
  }

  async retitle(key: string, title: string) {
    // The change and its number commit together.
    this.ctx.storage.transactionSync(() => {
      this.sql.exec('INSERT INTO note (id, title) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET title = excluded.title', title);
      this.owner.touch(noteTitle, key);
    });
    // Sends the latest title. A send that fails stays owed, and the alarm tries it again with backoff.
    await this.delivery.deliver();
  }

  async alarm() {
    await this.delivery.deliverDue(Date.now());
    // The object owns its alarm: the run booked only around its sends, so the alarm books what comes next.
    await this.book();
  }

  /** The note's one alarm, at the delivery's next run. An object with other work books the earliest of all. */
  private async book() {
    const at = this.delivery.nextAt(Date.now());
    if (at !== null) await this.ctx.storage.setAlarm(at);
  }
}

const shelfFollow = defineFollow(noteTitle, {
  // A note the shelf has not held yet has no version, so its first delivery makes its row.
  held: (sql: SqlStorage, key) => {
    const row = sql.exec<{ src_gen: number; src_seq: number }>('SELECT src_gen, src_seq FROM shelf WHERE note_id = ?', key).toArray()[0];
    return { row: key, version: row === undefined ? null : { gen: row.src_gen, seq: row.src_seq } };
  },
  write: (sql, key, value, version) => {
    sql.exec(
      'INSERT INTO shelf (note_id, title, src_gen, src_seq) VALUES (?, ?, ?, ?) ON CONFLICT (note_id) DO UPDATE SET title = excluded.title, src_gen = excluded.src_gen, src_seq = excluded.src_seq',
      key, value.title, version.gen, version.seq,
    );
  },
});

export class Shelf extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS shelf (note_id TEXT PRIMARY KEY, title TEXT NOT NULL, src_gen INTEGER NOT NULL, src_seq INTEGER NOT NULL)');
  }

  // Decoded here, where it enters. A late or repeated envelope answers `held` and writes nothing.
  apply(delivered: unknown): ApplyAnswer {
    return this.ctx.storage.transactionSync(() => shelfFollow.apply(this.ctx.storage.sql, delivered).answer);
  }
}
```

`tests/fixtures/fact-objects.ts` drives an owner and a follower through commands and restores, and
`tests/facts.workers.test.ts` runs them in workerd.

## What Cato guarantees

- **One owner numbers each change.** A fact has exactly one owner: the object that alone changes it. The owner gives
  every change a version `{ gen, seq }`. `seq` goes up once per owner transaction that changes the fact. `gen` goes up
  only when the owner is restored or rebuilt, so followers accept the restored state. Versions compare on `gen`
  first. No clock goes into a version, because clocks repeat and step back.
- **A copy takes a newer number only.** A follower stores the owner's version next to the value. It writes a
  delivery only when that version is newer than the one it holds. A late send, a repeated send or a reordered send
  cannot roll it back. A delivery that does not decode is answered `unreadable` and never written.
- **Delivery by push, never by poll.** The owner keeps a cursor for each follower, written in the same transaction
  as the change, so it records what that follower is owed. The owner sends the latest value and settles the cursor
  only on the answer for the version it sent. A follower that fails is retried with backoff and never dropped. A
  follower that cannot read a delivery yet, as one on an older release cannot, answers `unreadable`, is retried the
  same way, and catches up once it is deployed. A follower that refuses a delivery for a reason about its own state
  answers `refused`, which settles. A follower that was rebuilt asks again and is owed everything.
- **Side effects run at least once for the latest version.** Work for an outside service (a build, an email, a
  webhook) is an effect. It follows the owner's cursor like any other follower: it runs for the latest version,
  skipping changes made while it waited, and is retried until the receiver answers. Every try of one version carries
  the idempotency key `${fact}:${key}:${gen}.${seq}`, so the work happens once where the receiver de-duplicates on
  that key.

The cursor plays the part of a transactional outbox, so there is no outbox table to keep. The pure decisions
(`newer`, `answerDelivery`, `owes`, `settledCursor`, `decideOwned`) are in `src/core.ts` and `src/command.ts`. Model
checks drive them over every order of sends, losses, restarts, restores and rewinds, until nothing is left owed.

## What Cato doesn't do

- **Client sync.** No browser SDK, no offline mode, no live queries. Cato keeps Durable Objects in sync with each
  other.
- **Several writers.** Each value has one owner, and only the owner changes it. Nothing is merged.
- **Every change.** A copy gets the latest version, so changes made before delivery are skipped. For work that must
  run for every event, give each event its own key.
- **Exactly once.** An effect is retried under the same idempotency key until the receiver answers. It runs once only
  where the receiver de-duplicates on that key.
- **Broadcast.** The owner keeps a cursor for every copy, so sending one value to thousands of copies is a pub/sub
  job.

## API

| Export | What it does |
| --- | --- |
| `defineFact({ name, shape })` | Names a fact and gives the schema that every delivered value is decoded with: any Standard Schema v1 validator. The fact keeps the shape's own type, so you can still use it as that library's schema. |
| `FactOwner.install(sql)` | Creates the owner's tables `fact_version` and `fact_cursor`. Run it with the object's schema steps. `FACT_OWNER_TABLES` holds the same DDL as a string. |
| `FactOwner.installDeliveryIndex(sql)` | Adds the owed-lane index a delivery reads to those tables: a stamp per change, kept by triggers, and per lane the time of its next try. Run it after `install`, as a schema step of its own, or at every start (one read once it is there). A step written as SQL runs `FACT_DELIVERY_INDEX_COLUMNS` (one `ALTER TABLE` each) and then `FACT_DELIVERY_INDEX_OBJECTS`. A delivery over tables without it throws, naming it. |
| `new FactOwner(sql)` | The owner side. Call its methods inside the object's synchronous transaction. |
| `owner.touch(fact, key)` | Numbers a change. Call it in the same transaction that changed what the fact reads. |
| `owner.deliver(fact, key, read, { name, send })` | Sends one follower the value `read` returns, if the follower's cursor says it is owed, then settles the cursor on the answer. A `send` that throws is reported as `unreachable`, and the cursor is left owing. So is an `unreadable` answer, with the follower's reason after `unreadable:`. A `refused` answer settles the cursor. |
| `owner.ask(fact, key, follower)` | A follower asks for the fact again (for example after it was rebuilt). It starts a new life for that follower's cursor and is owed whatever the owner holds. |
| `owner.started(fact, key, unsent)`, `owner.restored(fact, key, gen)` | Number a change the previous release made but never sent, and a restore. `gen` comes from the restore's authority: `FRESH_KEY_GEN` for a key no follower has held. |
| `owner.followers`, `owes`, `version`, `followed` | Read cursors, and relay a fact you follow as an owner of your own. |
| `owner.forget(fact, key, followers?)` | Drops a one-time key (like an ended sign-in) once no follower of the fact in the object is owed it. Every `FactDelivery` and `EffectDelivery` built over the same storage names its own followers, including one that has not reviewed the key yet. List in `followers` only the followers you deliver to by hand with `owner.deliver`. While one is owed, it returns `false` and writes nothing. Build an object's deliveries with the object, so every follower is known before a forget. An effect's `forget(key)` goes through it: call it from each effect's `answered`, and the last effect to answer drops the key. Never reuse a forgotten key: it is numbered from the start, so followers ignore it and receivers take it as already done. |
| `defineFollow(fact, { held, write })` | The follower side. `apply(tx, delivered)` decodes the delivery, then writes it only over an older version. It answers `applied`, `held`, `absent` (there is no row for the key) or `unreadable` (the delivery did not decode; the owner sends it again), and never throws on input. A follower written by hand answers `refused` when its own state rules the delivery out, and that settles the cursor. |
| `FactDelivery`, `EffectDelivery` | Deliver every owed key to every follower from the object's alarm. Each (key, follower) lane runs on its own, so one unreachable follower holds up no other. A lane allows one send in flight, and retries back off from 2 s to 5 min, after an outage or an `unreadable` answer alike. No write and no alarm tries a lane before its retry: `deliver()` after a write is `deliverDue(Date.now())`, so it sends what is due and shares every send in flight. A new version of a lane in backoff waits for that retry too. A lane its follower asked for (`owner.ask`) is due at once. `deliverKey(key)` (on `FactDelivery`) is for a caller that waits on one key, such as a person signing in: it sends that key to each follower owed it at once, whatever the retry, one try per lane, shares a send in flight, and on an outage dates the next retry like every other send. It tries no other key. A run sends at most `DELIVERY_RUN_LANES` (32) lanes, and each change is reviewed once per follower, so clearing a backlog costs a few SQL calls per key. `delivers(key)`, if given, leaves a key owed and unsent; it is asked again when the key changes or is asked for. |
| `delivery.owed()` | Lists the lanes (`OwedLane[]`) a `FactDelivery` or `EffectDelivery` still owes, with the version owed, the last answered and the next try. It writes nothing. See [When a copy is stale](#when-a-copy-is-stale). |
| `scheduleAlarm` (the holder's) | Books the object's alarm no later than `nextAt`, keeping the object's other work. A delivery calls it only around its own sends: once before they leave, and no send leaves until it resolves; and once after they end. A call that sends nothing does not call it, in the alarm's run too, so the object's `alarm()` books its own next run, `nextAt` among it. |
| `defineEffect(fact, { name, run })` | An outside effect, delivered as follower `effect:<name>`. `run(envelope, idempotencyKey)` answers `done`, `gone` or `refused`, which all settle the cursor, or throws on an outage, which settles nothing. `refused` is the receiver's answer about the work, so it is final: the lane reports `absent`, as for `gone`, and the refusal is logged. A receiver that cannot read the request yet makes `run` throw, so it is tried again. |
| `defineCommandFact({ name, shape, refusal, step, settles })`, `owner.change(...)` | A fact the owner changes on a caller's request. `step` decides each command against the value the owner holds. A repeated `commandId` gets the answer that was kept for it. `write` stores the changed value and must number the change its followers take (`owner.touch`); `change` itself numbers nothing. `FactOwner.installCommands(sql)` creates `fact_command`. |
| `writeFollower(bucket, key, write)` | A follower stored as an R2 object. It writes only over an older version, using a compare-and-set on the ETag. A removal is written as a tombstone body, not a delete. |
| `FactsManifest` | The type of a deployable's list of the facts it owns and the columns it follows, for tooling. |

The subpaths `@smzd/cato/core`, `@smzd/cato/fact` and `@smzd/cato/command` hold no I/O and need no Workers types, so
they also load in Node: the pure decisions for model checks, and `defineFact`, `decodeEnvelope` and the `Fact` and
`Envelope` types for contracts built outside Workers.

## When a copy is stale

Ask the owner object what its delivery still owes. `delivery.owed()` (on `FactDelivery` and `EffectDelivery`) lists
each owed lane, the earliest next try first. Each lane gives the key, the follower, the version owed, the version the
follower last answered for, and when the lane is next tried. The read writes nothing, and it lists at most 100 lanes
per follower, so its cost stays the same whatever the backlog.

```ts
// In the note above, behind an operator-only route.
owed() {
  return this.delivery.owed();
}
// [{ key: 'n1', follower: 'shelf', owed: { gen: 1, seq: 4 }, answered: { gen: 1, seq: 3 }, nextAt: 1797529262000 }]
```

`nextAt` is 0 for a lane being tried now, or due at once because its key changed or its follower asked and it has not
been tried since. A later time is a retry after an outage or an `unreadable` answer. `answered: null` means the follower has
answered nothing in its current life. A listed lane is owed.

Every failed try is logged with what failed, how long the lane has been failing, and when it is next tried:

```
note.title n1 to shelf was not taken: shelf unreachable; failing for 42 s; next try at 2026-12-17T17:41:02.000Z
```

The time counts from the first try the object made since the lane was last answered. An ask starts the lane's new
life, so a lane first tried after its follower asked counts from that try. A lane the object first finds already
holding a retry has been failing since before the object was evicted, and the line says its start is not known:
`failing since before this object started, for a time not known`. An `unreadable` answer is logged the same way, with
the follower's reason after `unreadable:`. A `refused` answer settles the lane and is logged once, as
`note.title n1 to shelf was refused for good: <reason>`.

A delivery no release can read (an owner whose value breaks the fact's own shape) is tried every five minutes once its
backoff reaches the cap, listed and logged each time, until the owner's next change; until then the key cannot be
forgotten.

A follower still on Cato 0.3 or earlier answers a delivery it cannot read `refused`, which settles as it always did,
so the catch-up applies once followers run 0.4. Until then, `owner.ask` below owes a refused version again.

To resend a lane, use the calls Cato already has:

- `delivery.deliverKey(key)` (on `FactDelivery`) tries the key's owed lanes now, whatever their retry. Use it once
  the follower is back.
- `owner.ask(fact, key, follower)`, then `delivery.deliver()`, owes the follower the latest value again in a new life,
  even when it answered for that version or refused it. Use it when the follower lost its copy, or refused a version
  it can now take. A follower that still holds the latest version answers `held` and keeps its copy.

## Install

```sh
npm install @smzd/cato
```

Fact shapes and command refusals are written with the validator your Worker already uses: zod 3.25 or 4, Valibot,
ArkType, or any other [Standard Schema](https://standardschema.dev) v1 validator. Cato depends on none of them and
checks its own envelope fields by hand. A shape must answer synchronously, because a follower applies inside its
transaction: one that answers with a Promise makes `apply` throw, so the owner sees an outage and the delivery stays
owed until the shape is fixed. The package ships ES modules with type declarations,
built from this repository's TypeScript source. Its declarations name Workers types such as `SqlStorage` and
`R2Bucket`, which your project provides: a Worker made with `npm create cloudflare` has them from `wrangler types`,
or install `@cloudflare/workers-types`.

## Requirements

- Cloudflare Workers with SQLite-backed Durable Objects (`SqlStorage`, `transactionSync`). `writeFollower` also needs
  R2. Cato itself needs no compatibility flag; its workerd tests run at compatibility date `2024-12-01` with
  `nodejs_compat`.
- Workers types from `wrangler types` or `@cloudflare/workers-types` 4 (Cato's own checks use `4.20260601.1`).
- A Standard Schema v1 validator for fact shapes. Cato's checks use zod `3.25.76`, its `zod/v4` entry, and a
  hand-written schema.
- To work on Cato: Node 22.16 or newer (tested on Node 24), whose `node:sqlite` the model checks run on.

## Checks

In a clone of this repository:

```sh
npm ci
npm run typecheck
npm test
npm run build
```

`npm ci` installs exactly the tree in `package-lock.json`, the one each release is tested and published with.

`npm test` runs the model checks (`tests/*.model.test.ts`) in Node and the workerd tests
(`vitest.workers.config.ts`) in a local workerd. `npm run build` writes the npm package's `dist/` (it also runs
before every `npm pack` and `npm publish`); `dist/` is never committed.

Installing runs no dependency's install script. The two in Cato's dev tree, esbuild's and workerd's, only fetch
the platform binary when npm did not install it as an optional dependency, which npm does by default, so
`allowScripts` in `package.json` denies both and npm 12 has nothing to ask about.

## Changes

`CHANGELOG.md` lists what each release changed.

## Releases

Pushing a tag `v<version>` that matches `package.json` runs `.github/workflows/release.yml`. Its `checks` job
installs the locked tree, typechecks and tests with npm 12. Only then does its `publish` job, the one job allowed to
publish, install the same tree without running any install script and stage it on npm through
[trusted publishing](https://docs.npmjs.com/trusted-publishers) with provenance. No npm token is involved; npm
trusts that workflow in this repository to stage only. A staged version reaches no one until a maintainer approves
it on npmjs.com with 2FA ([staged publishing](https://docs.npmjs.com/staged-publishing/)). A version npm already has
is not staged again.
