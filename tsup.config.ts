import { defineConfig } from 'tsup'

export default defineConfig({
  // Core entry + the opt-in ESLint plugin (durabl/eslint) and test harness
  // (durabl/testing), emitted separately so core consumers pull neither.
  entry: ['src/index.ts', 'src/eslint/index.ts', 'src/testing/index.ts'],
  format: ['esm', 'cjs'],
  dts: true,
  // ESM splits shared modules into chunks by default; CommonJS does not. Without
  // this, each CJS entry gets its own copy of the error classes and
  // `instanceof` fails across `durabl` and `durabl/testing`.
  splitting: true,
  clean: true,
  sourcemap: true,
  target: 'node22',
  // Peer / optional-peer deps — never bundle them.
  external: ['mongodb', 'eslint', '@typescript-eslint/utils'],
})
