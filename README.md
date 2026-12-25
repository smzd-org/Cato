# Cato - Cross-object state engine for Cloudflare Durable Objects

Keep follower Durable Objects, R2 snapshots, and external webhooks in sync directly on DO SQLite, without queues, an outbox table, or wall-clock ordering.

`Monotonic` · `Single-owner` · `0 dependencies` · `Standard Schema v1` · `Model-checked` · `Apache-2.0`

## What Cato guarantees

- **Atomic writes.** One owner commits the change and its version in the same SQLite transaction.
- **Latest state.** Repeated edits to a key coalesce into one update while delivery waits.
- **Independent retries.** Each copy has its own retry time. Pending work survives restarts.
- **Bounded batches.** Each sender starts up to 32 key and follower pairs per ordinary run.
- **No stale overwrites.** Followers ignore older versions and duplicates.

**Sharding is your responsibility.** Leave headroom on each follower for reads, writes, and overdue retries. Each sender limits its own batch. Cato cannot cap traffic at a shared receiver or make cross-object writes atomic.

## The problem

Once a Cloudflare Workers application grows past one Durable Object, the same state lives in more than one place: a document object and a workspace index, a user object and an R2 snapshot, or an order object and an external webhook.

A plain RPC after a write disappears if the owner is evicted or the receiver is down, leaving copies silently stale. Retrying on your own risks out-of-order deliveries that roll a copy backwards. Rolling out a schema change across Workers can leave an older follower unable to decode incoming updates.

```text
  Owner DO (SQLite)
  +-------------------------------------+
  | transactionSync:                    |
  |   1. write your table               |
  |   2. owner.touch() -> {gen:1,seq:4} |
  +------------------+------------------+
                     | alarm-backed push (per-lane backoff, latest state)
         +-----------+--------------+--------------------+
         v                          v                    v
   Follower DO                  R2 Object          External Effect
   writes only if               ETag CAS +         webhook / email / job
   {1,4} > held                 tombstones         key: note.title:<id>:1.4
```

## When to reach for Cato

- **Index and directory Durable Objects:** Keep a `Workspace`, `Shelf`, or `User` summary object in sync with many per-entity objects (`Document`, `Agent`, `Room`).
- **Public or edge-cached R2 snapshots:** Publish Durable Object state to R2 safely with ETag compare-and-set so late writers leave newer snapshots intact.
- **Reliable external side effects:** Trigger webhooks, emails, or build jobs out of a DO write with randomized backoff and deterministic idempotency keys.
- **Idempotent webhook and request receivers:** Deduplicate incoming deliveries on DO SQLite with the optional `Receiver` module, committing your write and replayable answer in one transaction, or holding a plain-data claim across slow external work and restarts.

## Quick start

```sh
npm install @smzd/cato
```

### 1. Replicate a fact from an Owner DO to a Follower DO

`Note` owns its title, `Shelf` keeps a SQLite copy, and `Env` binds `SHELF` to `Shelf`. In `send`, `shelfName(envelope.key)` uses the last hex digit to route each `Note` to exactly one of 16 `shelf/<hex>` shelves under follower `shelf`.

| Listing | Shelf name | Reads |
| --- | --- | --- |
| A workspace | `workspace/<id>` | 1 shelf |
| One busy workspace | `workspace/<id>/<shard>` | Workspace shelves |
| Global listing (below) | `shelf/<hex>` | All 16 shelves |

More shards add read fan-out. Keep routing stable. Hash custom keys to reduce skew. A popular `Note` can still overload its `Shelf`. Size shards by the traffic of the busiest shelf, and limit new work so retries keep room even while an import runs. When alarms catch up together, let overload errors trigger backoff.

Changing a destination alone skips acknowledged versions. Add a distinct new follower alongside `shelf`, wake idle `Note` objects in batches, and verify stored versions before switching reads.

```ts
import { DurableObject } from 'cloudflare:workers';
import { z } from 'zod';
import { defineFact, defineFollow, FactDelivery, FactOwner, type ApplyAnswer } from '@smzd/cato';

function shelfName(noteId: string) {
  return `shelf/${noteId.slice(-1)}`;
}

const noteTitle = defineFact({
  name: 'note.title',
  shape: z.object({ title: z.string() }),
});

export class Note extends DurableObject<Env> {
  private readonly sql = this.ctx.storage.sql;
  private readonly noteId = this.ctx.id.toString();
  private readonly owner = new FactOwner(this.sql);
  private readonly delivery = new FactDelivery(noteTitle, {
    sql: this.sql,
    read: () => this.sql.exec<{ title: string }>('SELECT title FROM note WHERE id = 1').one(),
    followers: () => [
      { name: 'shelf', send: (envelope) => this.env.SHELF.getByName(shelfName(envelope.key)).apply(envelope) },
    ],
    scheduleAlarm: () => this.book(),
  });

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    FactOwner.install(ctx.storage.sql);
    FactOwner.installDeliveryIndex(ctx.storage.sql);
    ctx.storage.sql.exec(
      'CREATE TABLE IF NOT EXISTS note (id INTEGER PRIMARY KEY CHECK (id = 1), title TEXT NOT NULL)',
    );
  }

  async retitle(title: string) {
    // This object's only alarm work is delivery. Cover a stop before the first send.
    await this.ctx.storage.setAlarm(Date.now());
    // The write and its monotonic version commit in one SQLite transaction.
    this.ctx.storage.transactionSync(() => {
      this.sql.exec(
        'INSERT INTO note (id, title) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET title = excluded.title',
        title,
      );
      this.owner.touch(noteTitle, this.noteId);
    });
    // Pushes the latest title. Failed sends stay owed and retry on the alarm with backoff.
    await this.delivery.deliver();
  }

  async alarm() {
    await this.delivery.deliverDue(Date.now());
    // The object keeps full ownership of its alarm, booking the earliest run across all its work.
    await this.book();
  }

  private async book() {
    const at = this.delivery.nextAt(Date.now());
    if (at !== null) await this.ctx.storage.setAlarm(at);
  }
}

const shelfFollow = defineFollow(noteTitle, {
  // Returning version: null lets the first delivery create the follower row.
  held: (sql: SqlStorage, key) => {
    const row = sql
      .exec<{ src_gen: number; src_seq: number }>('SELECT src_gen, src_seq FROM shelf WHERE note_id = ?', key)
      .toArray()[0];
    return { row: key, version: row === undefined ? null : { gen: row.src_gen, seq: row.src_seq } };
  },
  write: (sql, key, value, version) => {
    sql.exec(
      `INSERT INTO shelf (note_id, title, src_gen, src_seq) VALUES (?, ?, ?, ?)
       ON CONFLICT (note_id) DO UPDATE SET title = excluded.title, src_gen = excluded.src_gen, src_seq = excluded.src_seq`,
      key,
      value.title,
      version.gen,
      version.seq,
    );
  },
});

export class Shelf extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.storage.sql.exec(
      'CREATE TABLE IF NOT EXISTS shelf (note_id TEXT PRIMARY KEY, title TEXT NOT NULL, src_gen INTEGER NOT NULL, src_seq INTEGER NOT NULL)',
    );
  }

  // Decoded at the boundary. Late or repeated envelopes answer `held` and write nothing.
  apply(delivered: unknown): ApplyAnswer {
    return this.ctx.storage.transactionSync(() => shelfFollow.apply(this.ctx.storage.sql, delivered).answer);
  }
}
```

For a full walkthrough including idempotent commands and backup restores running in `workerd`, see `tests/fixtures/fact-objects.ts` and `tests/facts.workers.test.ts`.

### 2. Follow into R2 with ETag compare-and-set

`writeFollower` keeps a versioned copy in R2 and writes only over an older version using an ETag compare-and-set. You can call it standalone or plug it directly into `FactDelivery` as a follower. Include the version in the body so identical content at different versions produces distinct ETags, and write removals as tombstone bodies so a late create cannot resurrect a deleted object:

```ts
import { writeFollower, type DeliveryFollower } from '@smzd/cato';

const r2Follower = (bucket: R2Bucket): DeliveryFollower<'note.title', { title: string }> => ({
  name: 'r2',
  send: async (envelope) => {
    const res = await writeFollower(bucket, `notes/${envelope.key}.json`, {
      version: envelope.version,
      body: JSON.stringify({ ...envelope.value, version: envelope.version }),
      meta: { noteId: envelope.key },
    });
    if (res.kind === 'outage') throw new Error(`R2 CAS contention after ${res.attempts} attempts`);
    return res.kind === 'applied'
      ? { kind: 'applied', version: envelope.version }
      : { kind: 'held', version: res.stored };
  },
});
```

### 3. Drive external side effects with deterministic idempotency keys

`defineEffect` and `EffectDelivery` run webhooks, emails, or build triggers on the same owner cursors. Every retry for a version sends the exact same idempotency key (`${fact}:${key}:${gen}.${seq}`), escaping `%` as `%25` and `:` as `%3A` in the fact name so different `(fact, key)` pairs cannot produce the same ID. The `key` segment is untouched, so callers keep their existing IDs unless the fact name includes `%` or `:`.

```ts
import { defineEffect, EffectDelivery } from '@smzd/cato';

const notifyWebhook = defineEffect(noteTitle, {
  name: 'webhook',
  run: async (envelope, idempotencyKey) => {
    const res = await fetch(WEBHOOK_URL, {
      method: 'POST',
      headers: { 'Idempotency-Key': idempotencyKey, 'Content-Type': 'application/json' },
      body: JSON.stringify(envelope.value),
    });
    if (res.status === 410) return { kind: 'gone', reason: 'endpoint removed' };
    if (res.status === 422) return { kind: 'refused', reason: await res.text() };
    if (!res.ok) throw new Error(`HTTP ${res.status}`); // stays owed, retried with backoff
    return { kind: 'done' };
  },
});

// Construct `new EffectDelivery(notifyWebhook, { sql, read, scheduleAlarm })` alongside `FactDelivery`.
// When an object runs multiple deliveries, book its single alarm at the earliest non-null `nextAt(now)` across all of them.
```

### 4. Deduplicate incoming webhooks and retries

You shipped the webhook sender above. Your receiving Durable Object wrote the event, answered `200 OK`, and the network dropped the reply. Seconds later `EffectDelivery` retries with the exact same `Idempotency-Key`.

In this example, `Receiver` returns the same event ID on a matching retry within 24 hours without inserting a second row.

```ts
import { DurableObject } from 'cloudflare:workers';
import { z } from 'zod';
import { Receiver } from '@smzd/cato';

const outcome = z.object({ eventId: z.number().int() });
export class WebhookInbox extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    Receiver.install(ctx.storage.sql);
    ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS title_events (id INTEGER PRIMARY KEY, title TEXT NOT NULL)');
  }

  recordTitle(senderId: string, key: string, title: string) {
    const scope = JSON.stringify(['webhook', senderId, 'note.title']);
    const receiver = new Receiver(this.ctx.storage, { scope, keepMs: 24 * 60 * 60 * 1000, outcome });
    return receiver.receive({ key, fingerprint: JSON.stringify({ title }) }, () => ({
      eventId: this.ctx.storage.sql.exec<{ id: number }>('INSERT INTO title_events (title) VALUES (?) RETURNING id', title).one().id,
    }));
  }
}
```

Authorize the sender on every request, including retries. Scope the key to that sender, operation, and fact. Two fact names can produce the same header because Cato joins the fact and key with a colon.

Pass the `Idempotency-Key` header as `key`. Build the `fingerprint` from the inputs that define the operation. Here, that’s just the title. Use a stable encoding so the same request always gives you the same fingerprint.

When the work leaves the object, claim the key first. Charging a card, provisioning a server, or calling a slow API can outlive a single turn of a Durable Object. Because a claim is plain data, a Worker can hold it for minutes while the object sleeps or restarts, then finish it or give it back:

```ts
// In the receiving object
claimOrder(key: string, order: Order) { return this.orders.claim({ key, fingerprint: JSON.stringify(order) }, 15 * 60 * 1000); }
finishOrder(claim: Claim, outcome: Outcome) { return this.orders.finish(claim, () => outcome); }
releaseOrder(claim: Claim) { this.orders.release(claim); }
```

`finish` stores the answer every later retry replays (`fresh`). Your claim stays good for `keepMs`, even past its lease, until the key is answered, released, or taken by another delivery. After that, `finish` answers `stale` and skips the write. `release` hands the key back unanswered so the next delivery runs right away. Use it only when the work left nothing behind or can safely run again. If a reply drops on the wire, repeat `finish` or `release` safely. Both leave a stored answer or a newer claim intact.

## Why Cato

| | Direct DO RPC | Cloudflare Queues | Hand-rolled outbox | **Cato** |
| :--- | :---: | :---: | :---: | :---: |
| **Survives DO eviction** | No | Yes | Yes | **Yes** |
| **Prevents stale overwrites** | No | Manual | Manual | **Yes (`{ gen, seq }`)** |
| **Rolling schema deploys** | No | Manual DLQ | Manual | **Yes (retries `unreadable`)** |
| **Runtime cost & reads** | Low (drops on fail) | Queue ops + billing | Table grows / scans | **Indexed changes and retries** |
| **Self-contained on DO** | Yes | Extra infra | Yes | **Yes (2 indexed tables)** |

## How it works

- **Monotonic.** Every owner transaction that changes a fact increments its `{ gen, seq }` version (`seq` rises per write; `gen` rises only on a backup restore or rebuild, and compares first). Copies store the version beside the value and accept strictly newer versions, without relying on wall clocks.
- **Single-owner.** Each fact has one owner Durable Object that decides its state and numbers its changes. Every other DO, R2 object, and external effect follows that owner.
- **Push-driven.** Instead of a growing outbox table, the owner keeps one cursor per `(key, follower)` in SQLite, keeping storage at `O(keys x followers)`. A follower is **owed** a key whenever its cursor trails the owner's version. Each `(key, follower)` pair runs on an independent lane with backoff from 2 s to 5 min so one unreachable follower leaves every other lane moving.
- **Deploy-safe.** Followers decode every envelope synchronously with your Standard Schema v1 validator (Zod, Valibot, ArkType). When an owner deploys a new field or enum value before a follower, the older follower answers `unreadable`; Cato backs off and retries until the follower deploys and catches up automatically.
- **Idempotent.** External effects follow the same cursor as any other follower, skipping superseded intermediate writes and retrying the latest version under `${fact}:${key}:${gen}.${seq}` until the receiver answers.

### Verified by explicit-state model checking

The pure decision engine (`src/core.ts` and `src/command.ts`), the delivery engines built on it and `Receiver` are verified by explicit-state search (`tests/*.model.test.ts`) across every reachable interleaving of writes, evictions, backups, restores, follower rewinds, row deletions, duplicate or reordered RPCs, release rollbacks, and receipts claimed, finished, released and repeated in any order, in small bounded scenarios, checking convergence from every state. End-to-end storage, alarm, and R2 behavior runs in local `workerd` tests (`tests/*.workers.test.ts`).

### Delivery batches and pure Node subpaths

- **Delivery batches.** `FactDelivery` tracks changes through an indexed stamp. An ordinary run starts up to `DELIVERY_RUN_LANES` (32) lanes in parallel and shares sends already in flight. Each lane can send once more to catch up with a concurrent write. Further edits stay due. The limit applies per run, and reviewing already current keys after an upgrade can read more rows.
- **Pure Node subpaths:** `@smzd/cato/core`, `@smzd/cato/fact`, and `@smzd/cato/command` have zero I/O and work without Cloudflare Workers types, so you can share fact definitions and run model checks directly in Node.

## Observability and recovery

Ordinary failures start with a random wait of 2–4 seconds. The window grows with time since the first unanswered attempt, up to 150–300 seconds. If a sender throws an exception with `overloaded === true` (including a wrapped cause), the wait starts at 30–60 seconds or longer, measured from the failure. A slow failure that outlasts its booked retry gets a fresh wait. The same rules cover effects.

Each lane saves its retry date before sending. A restart keeps that date. If another attempt fails after the object has lost the outage start time, it uses at least the 30-second floor. Changing the value does not cancel backoff.

Book the first wake with the change, then rebook the earliest `nextAt` across your work after every alarm, even an empty run. An early alarm can wake the object without resending. A late alarm can send overdue lanes immediately. Cato adds no further wait just because the alarm was late. An overload reply delays the next attempt.

Ask any owner object what its delivery still owes with `delivery.owed()` (available on `FactDelivery` and `EffectDelivery`). The read writes nothing, returns earliest-due lanes first, and caps output at 100 lanes per follower so cost stays flat regardless of backlog size:

```ts
// Expose behind an operator-only route on the owner DO:
owed() {
  return this.delivery.owed();
}
// [{ key: 'n1', follower: 'shelf', owed: { gen: 1, seq: 4 }, answered: { gen: 1, seq: 3 }, nextAt: 1797529262000 }]
```

- `nextAt: 0` means the lane is in flight right now, or due immediately because its key changed or its follower asked for a resync.
- A timestamp in `nextAt` is the scheduled retry after an outage or an `unreadable` answer.
- `answered: null` means the follower has not yet answered in its current **life** (a per-lane resync counter incremented by `owner.ask`, ensuring an in-flight answer from before a rebuild cannot settle the new resync).

Every failed delivery attempt logs what failed, how long the lane has been failing, and when it retries next:

```text
note.title n1 to shelf was not taken: shelf unreachable; failing for 42 s; next try at 2026-12-17T17:41:02.000Z
```

If an owner was evicted while a lane was already in backoff, the failure duration is reported as `failing since before this object started, for a time not known`. An `unreadable` response logs the same way with `unreadable: <reason>`. A `refused` response settles the cursor and logs once as `<about> was refused for good: <reason>`.

If an owner emits a value that violates its own schema, the lane stays visible in `owed()` and logs, with retries spread across the capped window until the owner writes a valid version. Followers on Cato 0.3 or earlier answer undecodable envelopes with `refused`, which settles. Upgrade followers to 0.4+ for automatic `unreadable` catch-up, or call `owner.ask` once they are upgraded.

### Resending on demand

These explicit overrides can bypass even an overload wait. Keep them out of ordinary writes and automatic retry loops.

- **`delivery.deliverKey(key)`** (on `FactDelivery`): Immediately tries every owed lane for a single key, bypassing backoff (useful when a user is waiting on their own key, or right after a follower recovers).
- **`owner.ask(fact, key, follower)` followed by `delivery.deliver()`**: Starts a fresh cursor life so the follower is owed the latest value again, even if it previously answered or refused that version. Use this after a follower loses its copy or after fixing a domain refusal.

## Scope and trade-offs

Cato is intentionally focused on server-side Durable Object state replication:

- **Server-to-server DO state:** Designed for keeping Durable Objects, R2 copies, and external effects consistent. For browser offline sync or reactive client queries, pair it with a dedicated client sync layer.
- **Single-writer facts:** One owner changes each fact; there is no multi-writer conflict merging or CRDT layer.
- **State-based (latest value):** Followers converge to the latest version, coalescing intermediate writes made while a follower was unreachable. When every individual event must be processed, give each event its own key.
- **At-least-once effects:** `EffectDelivery` can retry indefinitely. `Receiver` protects local SQLite writes for `keepMs`. After expiry, the same key can run again. Remote calls need their own idempotency key or reconciliation before you retry.
- **Targeted follower sets:** Because the owner tracks a cursor per follower, Cato fits bounded follower sets (indexes, projections, R2 snapshots, webhooks) rather than high-fanout pub/sub to thousands of subscribers.

## API overview

### Define and own

- **`defineFact({ name, shape })`**: Names a fact and attaches a synchronous Standard Schema v1 validator. Preserves your schema's exact type on `fact.shape`.
- **`FactOwner.install(sql)`**: Creates the `fact_version` and `fact_cursor` tables (`FACT_OWNER_TABLES` exports the raw SQL).
- **`FactOwner.installDeliveryIndex(sql)`**: Adds the owed-lane index columns, triggers, and partial indexes required by `FactDelivery` and `EffectDelivery`. Idempotent and safe to run as a migration step or on startup (`FACT_DELIVERY_INDEX_COLUMNS` and `FACT_DELIVERY_INDEX_OBJECTS` export the raw SQL).
- **`new FactOwner(sql)`**: Owner handle whose write methods run synchronously inside your `transactionSync`.
- **`owner.touch(fact, key)`**: Increments the key's version inside the same transaction that mutates your state.
- **`owner.deliver(fact, key, read, { name, send })`**: Low-level single-lane send that settles the cursor on `applied`, `held`, `absent`, or `refused`, and leaves the lane owed on thrown errors or `unreadable` answers (reported as `unreachable`).
  An overload adds `overloaded: true` to that result. Low-level callers schedule their own retries. The two-argument `deliveryRetryAt(since, now)` returns the deterministic base time only. Read `delivery.nextAt(now)` for the actual scheduled time.
- **`owner.ask(fact, key, follower)`**: Starts a new cursor life for `follower`, making it owed the current value again.
- **`owner.started(fact, key, unsent)` / `owner.restored(fact, key, gen)`**: Numbers an unsent change from a rolled-back release, or bumps `gen` after a backup restore (`FRESH_KEY_GEN` for keys unseen by followers).
- **`owner.followed(fact, key, version)` / `owner.followers` / `owner.owes` / `owner.version`**: Inspect cursors and versions, or relay a followed fact downstream under the original owner's version line.
- **`owner.forget(fact, key, followers?)`**: Deletes version and cursor rows for a one-time key (such as an ended sign-in) once every follower registered by `FactDelivery` / `EffectDelivery` on that storage (plus any manual `followers` passed here) has settled. Returns `false` without writing while any follower is still owed. Construct deliveries with the object so every follower is registered before calling `forget`, and always use fresh keys rather than reusing a forgotten key.

### Deliver and observe

- **`FactDelivery` / `EffectDelivery`**: Alarm-backed multi-lane delivery engines. Each `(key, follower)` lane allows one send in flight, backs off from 2 s to 5 min on outages or `unreadable` answers, and runs up to `DELIVERY_RUN_LANES` (32) lanes per pass.
- **`delivery.deliver()` / `delivery.deliverDue(now)`**: Sends due lanes and shares in-flight sends. Lanes in backoff wait for their retry time even if another key or the same key changes; `owner.ask` makes a lane due immediately. Pass `delivers(key)` in the holder options to defer specific keys until their next change or ask.
- **`delivery.deliverKey(key)`** (`FactDelivery`): Sends one key's owed lanes immediately regardless of backoff, without trying other keys.
- **`delivery.owed()`**: Lists up to 100 owed lanes (`OwedLane[]`) per follower without writing to SQLite.
- **`delivery.nextAt(now)` / `scheduleAlarm`**: Integrate cleanly with your DO's single alarm. A delivery calls `scheduleAlarm` only around its own sends (once before sending, awaiting completion before any send leaves, and once after). Empty runs skip `scheduleAlarm`, so your `alarm()` handler books the earliest run across all work on the object.

### Follow

- **`defineFollow(fact, { held, write })`**: Follower projection whose `apply(tx, delivered)` decodes at the boundary and writes only over older versions. Returns `applied`, `held`, `absent`, or `unreadable` without throwing on bad input. Custom followers may also return `refused` for permanent domain rejections, which settles the cursor.
- **`writeFollower(bucket, key, write)`**: R2 follower using ETag compare-and-set. Write removals through it as tombstone bodies rather than bare deletes.
- **`defineEffect(fact, { name, run })`**: External side effect delivered as follower `effect:<name>`. `run(envelope, idempotencyKey)` returns `done`, `gone`, or `refused` (all settling), or throws on transient outages / temporary receiver decode mismatches to trigger backoff retries.

### Receive (optional)

- **`Receiver.install(sql)`**: Creates the optional `cato_receipt` table and `cato_receipt_expiry` index independently of `FactOwner`. Expired rows are pruned in small batches on fresh work.
- **`new Receiver(storage, { scope, keepMs, outcome })`**: Keeps receipts for `keepMs` milliseconds from claim and again from completion. Use a synchronous Standard Schema v1 validator that can read retained answers. Supply non-empty Unicode strings for `scope`, `key`, and `fingerprint`. NUL and lone surrogates are invalid.
- **`receiver.receive({ key, fingerprint }, write)`**: Commits the synchronous SQLite write and its JSON answer together (`fresh`). A thrown error or failed validation rolls both back. A matching retry returns `replay`. A different fingerprint returns `conflict`. A live lease returns `pending` with `retryAt`.
- **`receiver.claim({ key, fingerprint }, leaseMs)`**: Claims a key before work across an `await`, with `leaseMs <= keepMs`. Returns `claimed` with a plain-data `claim` (`{ key, token }`), or `replay`, `conflict`, or `pending`. Make the lease outlast the work. Once the lease ends, a matching retry can take the key.
- **`receiver.finish(claim, write)`**: Commits your synchronous local write and its answer (`fresh`). A claim stays good for `keepMs`, even past its lease, until the key is answered, released, or taken by another delivery. After that, `finish` answers `stale` and skips the write, so you can repeat it safely after a lost reply.
- **`receiver.release(claim)`**: Gives the key back unanswered so the next delivery runs right away. Call it only when the work left nothing behind or can safely run again. You can repeat it after a lost reply. It leaves a stored answer or a newer claim intact.
- **`RECEIPT_TABLE`**: Exports the raw SQL that `Receiver.install` runs, for migrations written as statements.

### Commands and tooling

- **`defineCommandFact({ name, shape, refusal, step, settles })` / `owner.change(...)`**: Idempotent owner-side command processing backed by `FactOwner.installCommands(sql)` (`fact_command` table). Repeated `commandId` calls return the stored answer; `write` persists the new state and calls `owner.touch` so followers receive it.
- **`FactsManifest`**: Type describing the owned tables and followed columns of a deployable Worker for static tooling.
- **Subpath exports**: `@smzd/cato/core`, `@smzd/cato/fact`, and `@smzd/cato/command` (zero I/O, Node-compatible).

## Requirements

- **Runtime:** Cloudflare Workers with SQLite-backed Durable Objects (`SqlStorage`, `transactionSync`), plus R2 if using `writeFollower`. Requires no special compatibility flag (tested at `2024-12-01` with `nodejs_compat`).
- **Validator:** Any [Standard Schema](https://standardschema.dev) v1 validator (Zod 3.25 or 4, Valibot, ArkType, or a hand-written schema). Cato has zero runtime dependencies and checks its own envelope fields directly. Validators must run synchronously because followers apply inside a SQLite transaction; returning a `Promise` throws so the transaction rolls back and delivery stays owed.
- **Types:** Ships ES modules with TypeScript declarations referencing Workers types (`SqlStorage`, `R2Bucket`) provided by `wrangler types` or `@cloudflare/workers-types` v4.

## Changelog and releases

See [CHANGELOG.md](./CHANGELOG.md) for release history. Releases are published via npm [trusted publishing](https://docs.npmjs.com/trusted-publishers) with provenance, 2FA-gated [staged publishing](https://docs.npmjs.com/staged-publishing/), and zero install scripts.

<details>
<summary>Local checks and release workflow</summary>

Requires Node 22.16 or newer (tested on Node 24) for `node:sqlite`.

```sh
npm ci
npm run typecheck
npm test
npm run build
```

- `npm ci` installs the exact dependency tree locked in `package-lock.json` with zero dependency install scripts (`allowScripts` denies both `esbuild` and `workerd`, which npm installs as optional platform binaries by default).
- `npm test` runs the explicit-state model checks (`tests/*.model.test.ts`) in Node and the runtime tests (`vitest.workers.config.ts`) in local `workerd`.
- `npm run build` outputs `dist/` (run automatically before `npm pack` and `npm publish`; never committed).
- Pushing a `v<version>` tag matching `package.json` runs `.github/workflows/release.yml`, which runs all checks on npm 12 before staging the package on npm without any npm token for 2FA maintainer approval.

</details>
