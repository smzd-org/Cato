# Changelog

Every release of Cato is listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.7.0] - 2026-12-25

### Changed

- **Breaking change.** Replace `res.finish(write)` with `receiver.finish(res.claim, write)`. `receiver.claim` now
  answers `{ kind: 'claimed', claim: { key, token } }` (exported as `Claim`) instead of returning a `finish` callback.
  Previously, that callback lived in the object's memory, so a restart left the key pending until its lease ended.
  Because a claim is plain data, a Worker can hold it while the object sleeps or restarts, then pass it to
  `receiver.finish` or `receiver.release` on any instance. Both can be repeated safely after a lost reply. The
  `cato_receipt` table is unchanged.
- **Claims stay good past their lease.** `receiver.finish(claim, write)` commits (`fresh`) for up to `keepMs` from the
  claim, even past its lease, until the key is answered, released, or taken by another delivery. After that, `finish`
  answers `stale` and skips the write. Previously, calling `finish` after the lease ended returned `stale` and
  discarded completed work.

### Added

- **`receiver.release(claim)`** gives a claimed key back unanswered so the next delivery runs right away instead of
  waiting for the lease to end. Call it only when the work left nothing behind or can safely run again. You can repeat
  it after a lost reply. It leaves a stored answer or a newer claim intact.
- **`RECEIPT_TABLE`** exports the raw SQL `Receiver.install` runs, for migrations written as statements.

## [0.6.0] - 2026-12-20

### Changed

- **Breaking change.** `effectKey` now percent-escapes `%` as `%25` and `:` as `%3A` in the fact name while
  leaving the `key` segment untouched. Previously, joining the raw fact name and key with `:` let two different
  `(fact, key)` pairs such as `("a:b", "c")` and `("a", "b:c")` produce the same idempotency key, so a receiver
  handling both facts could mistake one delivery for a duplicate of the other and skip it. Callers keep their
  existing IDs unless a fact name includes `%` or `:`. When a fact name includes either character, upgrading
  changes the emitted idempotency keys, so an in-flight retry or a receiver checking stored IDs from an earlier
  release can run that delivery again.

## [0.5.2] - 2026-12-20

### Changed

- This docs-only update routes each README `Note` to one of 16 shelves and adds routing and resharding guidance.

## [0.5.1] - 2026-12-20

### Fixed

- Fact and effect deliveries spread retries even at the five-minute cap. Cloudflare overloads leave work owed
  and delay automatic retry by at least 30 seconds. Low-level callers see `overloaded: true` on that
  `unreachable` result. Existing cursor dates and versions need no migration.
- A continuously changing key gets one catch-up send per run. Further changes stay due for the next run.

## [0.5.0] - 2026-12-20

### Added

- `Receiver.receive` commits a local SQLite write and its typed answer together. Retries replay the answer or
  report conflicting input. For work across awaits, `claim` grants a lease and only its current holder can finish.
  Install the optional receipt table and expiry index with `Receiver.install`. After retention expires a key can
  run again. Remote actions still need their own deduplication.

## [0.4.1] - 2026-12-18

### Changed

- The README is rewritten around what Cato is for, with examples for a follower Durable Object, an R2 copy and a
  webhook, a comparison with direct RPC, Queues and a hand-rolled outbox, and the local checks and release workflow.
- The package's description is "Cross-object state engine for Cloudflare Durable Objects", and it gains npm keywords.

## [0.4.0] - 2026-12-18

### Fixed

- **A copy its follower could not read catches up once it can.** You deploy an owner whose fact's value gains a field
  or an enum value, and its follower's Worker, still on the release before, cannot decode the delivery. Cato 0.3
  answered that `refused` and settled it: the copy stayed stale until the owner's next change, `owed()` did not list
  it, and the log said "refused for good" once. A follower on 0.4.0 answers a delivery it cannot decode `unreadable`,
  which settles nothing. `owner.deliver` reports it as `unreachable`, with the follower's reason after `unreadable:`,
  and a delivery retries it with backoff like an outage: `owed()` lists the lane and each try is logged. Once the
  follower's fix is deployed, its next retry, at most five minutes later, takes the version, with no one acting. A
  delivery no release can read, an owner bug, is tried every five minutes until the owner's next change. The catch-up
  needs the follower on 0.4.0: one still on 0.3.0 or earlier answers `refused`, which settles as before, and
  `owner.ask` owes that version again.

### Changed

- **`ApplyAnswer` gains `unreadable`, and `decodeEnvelope` answers it.** `defineFollow`, and a follower that returns
  `decodeEnvelope`'s failure, answer `unreadable` where they answered `refused`. A follower that checks
  `decoded.kind === 'refused'` checks `'unreadable'` instead. `refused` is still a follower's answer about its own
  state, which no resend mends: it settles and is logged as before. `Delivered` never carries `unreadable`. An owner
  still on 0.3.0 settles an `unreadable` answer, as it settles every answer.
- **An effect's `refused` stays final, and reports as `absent`.** It is the receiver's own answer about the work, so
  it still settles, as `gone` does, and is logged as `<idempotency key> was refused for good: <reason>`. A receiver
  that cannot read the request yet should make `run` throw, so it is tried again.
- The package's description is "Monotonic sync engine for Cloudflare Durable Objects".

## [0.3.0] - 2026-12-17

### Added

- **See what a delivery still owes.** `owed()` on `FactDelivery` and `EffectDelivery` lists each owed lane as an
  `OwedLane`: the key, the follower, the version owed, the version it last answered for, and when it is next tried. A
  changed key that no run has reviewed yet is listed as owed and due at once, unless its lane is in backoff. The read
  writes nothing and lists at most 100 lanes per follower. The log line of a failed try now says what failed, how long
  the lane has been failing and when it is next tried; after an eviction it says the start is not known, until an ask
  starts the lane's new life. The README's "When a copy is stale" shows both, and how to resend a lane.
- **Send one key now, for someone waiting on it.** `FactDelivery.deliverKey(key)` tries that key's owed lanes at once,
  whatever their retry, one try each, and shares a send in flight. An outage dates the next retry like every other
  send. It tries no other key. Use it where a person waits on their own key, such as a sign-in.

### Fixed

- **One effect's `forget` no longer drops another's owed work.** Two effects followed the same fact, each calling
  `forget(key)` in `answered`. When the first one answered, its forget deleted the key's version and every cursor, and
  the second effect never ran that key. `FactOwner.forget` now drops a key only when no follower of the fact in the
  object is owed it. That covers every follower named by a delivery built over the same storage, including one that has
  not reviewed the key yet. Until then it returns `false` and writes nothing, and the last effect to answer drops the
  key. Build an object's deliveries with the object, so that every follower is known before a forget runs.
- **Writes to other keys no longer bypass backoff.** When delivery of one key failed, every `deliver()` after a write
  to any other key tried the failing lane again, long before its retry, against a receiver that was down. `deliver()`
  is now `deliverDue(Date.now())`. It sends what is due, including what the write made due, and shares every send in
  flight. A lane in backoff waits for its retry, even when its own key changes again. An `ask` still makes its lane due
  at once. The alarm's `deliverDue` now also shares every send in flight, not only those due by `now`. Code that
  called `deliver()` to push one key a person waits on, inside its backoff, calls `deliverKey(key)` instead.

### Changed

- **`owner.forget(fact, key, followers?)`**: `followers` is optional. Every `FactDelivery` and `EffectDelivery` names
  its own followers; list only those you deliver to by hand with `owner.deliver`. Calls that pass it keep working.

## [0.2.0] - 2026-12-17

### Changed

- **Any Standard Schema validator.** Fact shapes and command refusals take any
  [Standard Schema](https://standardschema.dev) v1 validator (zod 3.25 or 4, Valibot, ArkType), and zod is no longer
  a peer dependency. Cato checks its envelope's own fields (fact, key, version, life) by hand, once, where a delivery
  enters. The fact `defineFact` returns keeps its shape's own type, so code that uses `fact.shape` as its library's
  schema keeps working.
- **A shape must answer synchronously.** A follower applies inside its transaction, so a shape whose validation
  returns a Promise throws a `TypeError`. The owner sees an outage and the delivery stays owed until the shape is fixed;
  it is never refused for good.
- **Delivery cost does not grow with the backlog.** A delivery reads an owed-lane index, so a run sends at most
  `DELIVERY_RUN_LANES` lanes per follower, each change is reviewed once per follower, and `nextAt` is one indexed read
  per follower. Clearing 10,000 owed keys took 3.6 million SQL calls reading 311 million rows, and now takes about
  92,000 calls reading 71,000 rows. The first run after the upgrade reviews every key the tables hold, once: about
  10,000 calls for 10,000 keys.
  A lane's next try is stored, so a restart keeps it (backoff itself starts again from 2 s).
- **When `scheduleAlarm` runs.** A delivery calls it only around its own sends: once before they leave, and none
  leaves until it resolves, and once after they end. A call that sends nothing does not book, in the alarm's run too:
  the object's `alarm()` books its own next run, `nextAt` among it.

### Added

- **`FactOwner.installDeliveryIndex(sql)`**, with `FACT_DELIVERY_INDEX_COLUMNS` and `FACT_DELIVERY_INDEX_OBJECTS`
  for a step written as SQL. It adds columns, triggers and indexes to the tables `install` laid, and is safe to run
  again. Run it as a new schema step, or at every start. A delivery over tables without it throws, naming it.
  `FactOwner.install` and `FACT_OWNER_TABLES` are unchanged. A release of 0.1 still reads and writes the upgraded
  tables: its changes and asks are indexed by trigger. A key it numbered and answered is reviewed again and found
  current, and takes no place in a run from a key that is owed.

### Removed

- **`DeliveryHolder.keys`.** A delivery finds owed keys itself. A holder that leaves keys out passes
  `delivers(key)`, which answers for the key as it is now: a key it starts to deliver is found when it changes again
  or is asked for.
- **`FactOwner.owedKeys`.** It read every version and cursor of a fact, the cost this release removes. Use
  `owner.owes(fact, key, follower)` for one lane, or a `FactDelivery` to find them all.
- **`FactVersionSchema`.** It was a zod schema. Write your own if a contract of yours carries a version; it is
  `{ gen, seq }`, whole numbers from 0, and nothing else.
- **`OwnedCommandFact.answer`.** A command fact now carries its `refusal` schema, and the owner reads a kept answer
  with it.

## [0.1.1] - 2026-12-17

### Changed

- **The README promises what the code does, and no more.** Cato is a monotonic sync engine between Cloudflare Durable
  Objects. A side effect runs at least once for the latest version, under a key that lets its receiver run it once;
  versions in between can be skipped. A new section, "What Cato doesn't do", names client sync, several writers,
  every change, exactly once and broadcast. The API table says a forgotten key is never reused, and that the `write`
  of `owner.change` numbers the change.
- **Booking the alarm reads less.** `FactDelivery.nextAt`, which every alarm booking calls, read the cursor of every
  lane. It now stops at the first lane that is due and answers `now`, never an earlier time. Clearing a backlog of
  1,024 owed keys took about 2.2 million SQL calls and now takes about 84,000. When and how often the alarm is booked
  is unchanged.

### Fixed

- **The README example works.** Its shelf never made the row that its first delivery needed, so that delivery was
  answered `absent` and the shelf never took the title. The first delivery now makes the row, and the note delivers
  through `FactDelivery` from its alarm, so a send that fails is retried.

## [0.1.0] - 2026-12-17

The first public release. Cato keeps a fact that lives in more than one place consistent on Cloudflare Durable
Objects: one object owns the fact, and every other copy follows it by number.

### Added

- **One owner numbers each change.** `FactOwner` gives every change of a fact a version `{ gen, seq }`, written in
  the same Durable Object transaction as the change itself. `seq` goes up once per change; `gen` goes up only when the
  owner is restored or rebuilt. No clock goes into a version.
- **A copy takes a newer number only.** `defineFollow` decodes each delivery with the fact's zod schema and writes it
  only over an older version. A late, repeated or reordered send answers `held` and writes nothing; a delivery that
  does not decode answers `refused` and is never written.
- **Delivery by push.** The owner keeps a cursor per follower, written with the change, and sends the latest value
  until the follower answers for it. `FactDelivery` runs this from the object's alarm, one lane per key and follower,
  retrying an unreachable follower with backoff from 2 s to 5 min, so one follower that is down holds up no other.
- **Side effects once per version.** `defineEffect` and `EffectDelivery` run work for an outside service (a build, an
  email, a webhook) as a follower, under the idempotency key `${fact}:${key}:${gen}.${seq}`.
- **Commands.** `defineCommandFact` and `owner.change` let the owner decide a caller's request against the value it
  holds. A repeated command id gets the answer kept for it.
- **The R2 follower.** `writeFollower` keeps a copy as an R2 object. It writes only over an older version, with a
  compare-and-set on the object's ETag, and writes a removal as a tombstone body rather than a delete.
- **Entries.** `@smzd/cato` has everything above. Three entries hold no I/O and need no Workers types, so they also
  load in Node: `@smzd/cato/core` (the pure decisions: `newer`, `answerDelivery`, `owes`, `settledCursor`),
  `@smzd/cato/fact` (`defineFact`, `decodeEnvelope`, `FactVersionSchema`) and `@smzd/cato/command` (`decideCommand`,
  `decideOwned`).
- The npm package `@smzd/cato` ships ES modules with type declarations; the repository holds the TypeScript source.
- zod is a peer dependency (`^3.25.76`), so Cato decodes with your Worker's own copy of zod rather than a second one.
