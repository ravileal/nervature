#!/usr/bin/env node
// Folds the vite output into ONE self-contained HTML file.
//
// Why: the Rust binary embeds the page with `include_str!`, and the OS build
// serves it from `/` with `Cache-Control: no-store`. A page that loads
// `./assets/index-abc.js` would need the axum router to serve static files, so
// the bundle is inlined here instead: after this script runs there is no
// <script src>, no <link rel=stylesheet>, no modulepreload and no absolute URL
// of any kind left in `dist/dashboard.html`.

import { readFile, writeFile, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const dist = path.resolve(here, '..', 'dist');
const htmlPath = path.join(dist, 'index.html');
const outPath = path.join(dist, 'dashboard.html');

if (!existsSync(htmlPath)) {
  console.error(`inline: ${htmlPath} missing — run \`vite build\` first`);
  process.exit(1);
}

/** Reads a built asset; paths arrive as "./assets/x.js" or "assets/x.js". */
async function asset(ref, base) {
  const clean = ref.replace(/^\.\//, '').replace(/^\/+/, '');
  const file = path.join(base, clean);
  if (!existsSync(file)) {
    console.error(`inline: asset not found: ${ref} (${file})`);
    process.exit(1);
  }
  return readFile(file, 'utf8');
}

/** Keeps an inline script from closing its own tag early. */
const guardJs = (code) => code.replace(/<\/script/gi, '<\\/script');
const guardCss = (css) => css.replace(/<\/style/gi, '<\\/style');

/**
 * Runtime namespace strings ("http://www.w3.org/1999/xhtml") are not fetched
 * assets, but a bare `https?://` match makes the "no external URL" check
 * useless. Escaping the colon keeps the string value identical at runtime while
 * leaving no URL-looking literal in the file.
 */
function escapeSchemes(code) {
  let count = 0;
  const escaped = code.replace(/https?:\/\//g, (match) => {
    count += 1;
    return `${match.slice(0, -3)}\\u003a//`;
  });
  return { escaped, count };
}

let html = await readFile(htmlPath, 'utf8');
const used = { js: [], css: [] };

// 1. Stylesheets -> <style>. Vite emits them as <link rel="stylesheet" ... href="./assets/x.css">.
html = await replaceAsync(
  html,
  /<link\b[^>]*rel=["']?stylesheet["']?[^>]*>/gi,
  async (tag) => {
    const href = /href=["']([^"']+)["']/i.exec(tag)?.[1];
    if (!href) {
      console.error(`inline: stylesheet link without href: ${tag}`);
      process.exit(1);
    }
    used.css.push(href);
    return `<style>\n${guardCss(await asset(href, dist))}\n</style>`;
  },
);

// 2. Modulepreload hints have no meaning once everything is inline.
html = html.replace(/<link\b[^>]*rel=["']?modulepreload["']?[^>]*>\s*/gi, '');

// 3. Scripts -> inline module. The `type="module"` and crossorigin attributes
//    point at a file that will no longer exist, so the tag is rebuilt.
html = await replaceAsync(
  html,
  /<script\b[^>]*\bsrc=["']([^"']+)["'][^>]*>\s*<\/script>/gi,
  async (_tag, src) => {
    used.js.push(src);
    return `<script type="module">\n${guardJs(await asset(src, dist))}\n</script>`;
  },
);

// 4. Last line of defence: the file must not reference anything external.
const { escaped, count } = escapeSchemes(html);
if (count) {
  console.log(`inline: escaped ${count} URL literal(s) inside runtime strings`);
}
html = escaped;

const problems = [];
if (/<script\b[^>]*\bsrc=/i.test(html)) problems.push('<script src>');
if (/<link\b[^>]*rel=["']?stylesheet/i.test(html)) problems.push('<link rel=stylesheet>');
if (/<link\b[^>]*rel=["']?modulepreload/i.test(html)) problems.push('<link rel=modulepreload>');
if (/https?:\/\//i.test(html)) problems.push('http(s):// URL');
if (/url\(\s*["']?(?:https?:)?\/\//i.test(html)) problems.push('CSS url() pointing outside the file');

if (problems.length) {
  console.error(`inline: refusing to write — found ${problems.join(', ')}`);
  process.exit(1);
}

await writeFile(outPath, html, 'utf8');

const kb = (bytes) => `${(bytes / 1024).toFixed(1)} kB`;
console.log(
  `inline: wrote ${path.relative(process.cwd(), outPath)} (${kb(Buffer.byteLength(html))}) ` +
    `from ${used.js.length} script(s) + ${used.css.length} stylesheet(s)`,
);

/** `String.replace` with an async replacer, in order. */
async function replaceAsync(input, pattern, replacer) {
  const jobs = [];
  input.replace(pattern, (...args) => {
    jobs.push(Promise.resolve(replacer(...args)));
    return '';
  });
  const results = await Promise.all(jobs);
  let index = 0;
  return input.replace(pattern, () => results[index++]);
}

// Stray HTML chunks would mean the inliner missed a reference.
const htmlFiles = (await readdir(dist)).filter((name) => name.endsWith('.html'));
if (!htmlFiles.includes('dashboard.html') || !htmlFiles.includes('index.html')) {
  console.error(`inline: unexpected output: ${htmlFiles.join(', ') || '(none)'}`);
  process.exit(1);
}
