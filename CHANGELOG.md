# Changelog

Every release of Cato is listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
