/**
 * Writes docs/openapi.json from the real route surface (#464).
 *
 *   npm run gen:openapi            write the document
 *   npm run gen:openapi -- --check exit 1 when the checked-in file is stale
 *
 * Needs the same environment as the app (database and Redis URLs can be
 * placeholders; nothing connects). Routes without `validate()` appear with
 * their path and security only.
 */
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { collectRouteSurface, instrumentMounts } from '../src/lib/route-surface';
import { buildOpenApi } from '../src/lib/openapi';

async function main(): Promise<void> {
  instrumentMounts(); // before the app is imported, so mount paths are recorded
  const { default: app } = await import('../src/app');
  const pkg = JSON.parse(readFileSync(resolve(__dirname, '../package.json'), 'utf8')) as { version: string };
  const doc = buildOpenApi(collectRouteSurface(app), { title: 'OracleDesk API', version: pkg.version });
  const text = `${JSON.stringify(doc, null, 2)}\n`;
  const target = resolve(__dirname, '../docs/openapi.json');

  if (process.argv.includes('--check')) {
    const current = existsSync(target) ? readFileSync(target, 'utf8') : '';
    if (current !== text) {
      console.error('docs/openapi.json is stale. Run `npm run gen:openapi` and commit the result.');
      process.exit(1);
    }
    console.log('docs/openapi.json is up to date.');
    process.exit(0);
  }
  writeFileSync(target, text);
  console.log(`Wrote ${target}`);
  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
