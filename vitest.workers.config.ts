import { cloudflareTest } from '@cloudflare/vitest-pool-workers';
import { defineConfig } from 'vitest/config';

export default defineConfig({
  plugins: [cloudflareTest({
    main: './tests/fixtures/worker.ts',
    miniflare: {
      compatibilityDate: '2024-12-01',
      compatibilityFlags: ['nodejs_compat'],
      durableObjects: {
        FACT_NOTE: { className: 'NoteObject', useSQLite: true },
        FACT_SHELF: { className: 'ShelfObject', useSQLite: true },
      },
      r2Buckets: ['FOLLOW_BUCKET'],
    },
  })],
  test: {
    include: ['tests/*.workers.test.ts'],
  },
});
