// A browser may keep an old script while it loads a new page, and the two then
// disagree. So every script and style sheet is linked with a version taken from
// its content. After changing one, put the version this test names in the page.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { createHash } = require('node:crypto');
const { readFileSync } = require('node:fs');
const path = require('node:path');

const site = path.join(__dirname, '..', 'site');
// Line endings differ between checkouts; the version must not.
const read = (name) => readFileSync(path.join(site, name), 'utf8').replace(/\r\n/g, '\n');

test('index.html links the current version of each script and style sheet', () => {
  const links = [...read('index.html').matchAll(/(?:src|href)="([\w-]+\.(?:js|css))(?:\?v=(\w+))?"/g)];
  assert.strictEqual(links.length, 5);
  for (const [, name, version] of links) {
    const want = createHash('sha256').update(read(name)).digest('hex').slice(0, 8);
    assert.strictEqual(version, want, `index.html must link ${name}?v=${want}`);
  }
});
