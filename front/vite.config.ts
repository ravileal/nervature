import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';

// `base: './'` keeps every emitted URL relative, so the single-file output runs
// from `/`, from a sub-path or straight off the filesystem.
export default defineConfig({
  plugins: [react()],
  base: './',
  build: {
    outDir: 'dist',
    assetsDir: 'assets',
    // One CSS file and one JS chunk: `scripts/inline.mjs` folds both into the HTML.
    cssCodeSplit: false,
    sourcemap: false,
    target: 'es2020',
  },
  test: {
    environment: 'node',
    include: ['src/**/*.test.{ts,tsx}'],
  },
});
