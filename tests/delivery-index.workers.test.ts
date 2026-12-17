import { env } from 'cloudflare:workers';
import { reset, runInDurableObject } from 'cloudflare:test';
import { afterEach, describe, expect, it } from 'vitest';
import { DELIVERY_RUN_LANES, FACT_DELIVERY_INDEX_COLUMNS, FACT_DELIVERY_INDEX_OBJECTS, FactDelivery, FactOwner, type DeliveryFollower } from '../src';
import { noteTitle } from './fixtures/fact-objects';

afterEach(async () => {
  await reset();
});

/** The upgrade's statements in order: a run cut short leaves a prefix of them laid. */
const UPGRADE = [...FACT_DELIVERY_INDEX_COLUMNS, ...FACT_DELIVERY_INDEX_OBJECTS.trim().split('\n')];

const read = () => ({ title: 'Herons' });

/** An owner object's fact tables as 0.1 laid and wrote them: two keys numbered, one key only asked for. */
async function onOldTables(check: (sql: SqlStorage, owner: FactOwner) => void | Promise<void>): Promise<void> {
  // The note object lays the fact tables of 0.1 at its start, and nothing of the index.
  await runInDurableObject(env.FACT_NOTE.getByName(crypto.randomUUID()), async (_note, state) => {
    const { sql } = state.storage;
    const owner = new FactOwner(sql);
    owner.touch(noteTitle, 'a');
    owner.touch(noteTitle, 'b');
    owner.touch(noteTitle, 'a');
    owner.ask(noteTitle, 'asked', 'shelf');
    await check(sql, owner);
  });
}

function laid(sql: SqlStorage) {
  return sql.exec("SELECT type, name, sql FROM sqlite_schema WHERE tbl_name IN ('fact_version', 'fact_cursor') ORDER BY name").toArray();
}

describe('the owed-lane index over an owner object of 0.1', () => {
  it('is finished from wherever a run was cut short, with every version stamped apart and an asked lane due now', async () => {
    let whole: unknown;
    await onOldTables((sql) => {
      FactOwner.installDeliveryIndex(sql);
      whole = laid(sql);
    });
    for (let cut = 0; cut <= UPGRADE.length; cut += 1) {
      await onOldTables((sql, owner) => {
        for (const statement of UPGRADE.slice(0, cut)) sql.exec(statement);
        // A release of 0.1 writes between the cut and the next start.
        owner.touch(noteTitle, 'b');
        FactOwner.installDeliveryIndex(sql);
        FactOwner.installDeliveryIndex(sql);
        expect(laid(sql), `cut after ${cut}`).toEqual(whole);
        const stamps = sql.exec<{ stamp: number | null }>('SELECT stamp FROM fact_version').toArray().map(({ stamp }) => stamp);
        expect(stamps.every((stamp) => stamp !== null) && new Set(stamps).size === stamps.length, `cut after ${cut}: ${stamps.join()}`).toBe(true);
        expect(sql.exec('SELECT key, follower, due FROM fact_cursor').toArray(), `cut after ${cut}`).toEqual([{ key: 'asked', follower: 'shelf', due: 0 }]);
      });
    }
  });

  it('keeps itself as a release of 0.1 writes: a change stamps above every other, an ask is due now', async () => {
    await onOldTables((sql, owner) => {
      FactOwner.installDeliveryIndex(sql);
      const stampOf = (key: string) => sql.exec<{ stamp: number }>('SELECT stamp FROM fact_version WHERE key = ?', key).one().stamp;
      const dueOf = (key: string) => sql.exec<{ due: number | null }>("SELECT due FROM fact_cursor WHERE key = ? AND follower = 'shelf'", key).one().due;
      owner.touch(noteTitle, 'b');
      expect(stampOf('b')).toBeGreaterThan(stampOf('a'));
      owner.ask(noteTitle, 'a', 'shelf');
      expect(dueOf('a')).toBe(0);
    });
  });

  // The keys 0.1 answered are all unreviewed once the index is laid, and again after a stay on 0.1: a request that
  // changes one more key and delivers it (Mailupt's address move) sends it, or books the alarm for it.
  for (const history of ['upgraded', 'back from a stay on 0.1'] as const) {
    it(`a key changed over more keys answered than one run sends is sent or booked (${history})`, async () => {
      await runInDurableObject(env.FACT_NOTE.getByName(crypto.randomUUID()), async (_note, { storage: { sql } }) => {
        const owner = new FactOwner(sql);
        const applied: DeliveryFollower<'note.title', { title: string }> = { name: 'shelf', send: ({ version }) => Promise.resolve({ kind: 'applied', version }) };
        const answerAllBy01 = async () => {
          for (let index = 0; index < DELIVERY_RUN_LANES + 8; index += 1) {
            owner.touch(noteTitle, `old-${index}`);
            await owner.deliver(noteTitle, `old-${index}`, read, applied);
          }
        };
        const sent: string[] = [];
        let bookings = 0;
        const delivery = new FactDelivery(noteTitle, {
          sql, read,
          followers: () => [{ name: 'shelf', send: (envelope) => { sent.push(envelope.key); return applied.send(envelope); } }],
          scheduleAlarm: () => { bookings += 1; return Promise.resolve(); },
        });
        await answerAllBy01();
        FactOwner.installDeliveryIndex(sql);
        if (history === 'back from a stay on 0.1') {
          while (delivery.nextAt(Date.now()) !== null) await delivery.deliver();
          await answerAllBy01();
        }
        sent.length = 0;
        bookings = 0;

        owner.touch(noteTitle, 'moved');
        await delivery.deliver();

        expect(!owner.owes(noteTitle, 'moved', 'shelf') || bookings > 0, `sent [${sent.join()}], ${bookings} bookings`).toBe(true);
      });
    });
  }

  it('refuses a delivery over tables without it, naming the upgrade', async () => {
    await onOldTables(async (sql) => {
      const delivery = new FactDelivery(noteTitle, { sql, read, followers: () => [], scheduleAlarm: () => Promise.resolve() });
      expect(() => delivery.nextAt(0)).toThrow('note.title delivery needs FactOwner.installDeliveryIndex(sql) in this object\'s schema steps');
      await expect(delivery.deliver()).rejects.toThrow('FactOwner.installDeliveryIndex(sql)');
    });
  });
});
