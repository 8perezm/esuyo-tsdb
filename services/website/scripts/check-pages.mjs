// Checks the built site (npm run build first): search metadata on every page,
// and every internal link and anchor. Exits 1 if anything is wrong.
import fs from 'node:fs';
import path from 'node:path';

const root = path.resolve(import.meta.dirname, '../dist');
const origin = 'https://esuyo.com';
const base = '/tsdb';
const files = fs.readdirSync(root, { recursive: true }).map(String).filter((f) => f.endsWith('.html'));
const problems = [];
const text = (s) => s.replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(n)).replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
const sitemap = new Set([...fs.readFileSync(path.join(root, 'sitemap-0.xml'), 'utf8').matchAll(/<loc>(.*?)<\/loc>/g)].map((m) => m[1]));

const pages = new Map();
for (const file of files) {
  const html = fs.readFileSync(path.join(root, file), 'utf8');
  const address = `${base}/${file.split(path.sep).join('/').replace(/index\.html$/, '')}`;
  pages.set(address, { html, ids: new Set([...html.matchAll(/\sid="([^"]+)"/g)].map((m) => text(m[1]))) });
}

const titles = new Map(), descriptions = new Map();
let trackerPages = 0;
const umamiSrc = 'https://analytics.esuyo.com/script.js';
const umamiId = '7bac1249-763d-4d77-9e40-c4216c8fae6c';
const umamiTags = (head) => [...head.matchAll(/<script\b[^>]*\bsrc="https:\/\/analytics\.esuyo\.com\/script\.js"[^>]*>/g)].map((m) => m[0]);
const anaSrc = 'https://ana.esuyo.com/t.js';
const anaKey = 'pk_live_1xOK3WRqA6hK8TGeZ28YsorZ';
const anaTags = (head) => [...head.matchAll(/<script\b[^>]*\bsrc="https:\/\/ana\.esuyo\.com\/t\.js"[^>]*>/g)].map((m) => m[0]);
for (const [address, { html }] of pages) {
  const bad = (message) => problems.push(`${address}: ${message}`);
  const head = html.slice(0, html.indexOf('</head>'));
  const all = (re) => [...head.matchAll(re)].map((m) => text(m[1]));

  // Analytics: exactly one script per tracker per page, limited to the
  // production domain so local builds are not counted.
  const tags = umamiTags(head);
  if (tags.length !== 1) bad(`needs exactly one Umami tracker script, has ${tags.length}`);
  else {
    const tag = tags[0];
    if (!tag.includes(`src="${umamiSrc}"`)) bad(`Umami tracker has the wrong src: ${tag.slice(0, 120)}`);
    if (!tag.includes(`data-website-id="${umamiId}"`)) bad(`Umami tracker has the wrong data-website-id: ${tag.slice(0, 120)}`);
    if (!tag.includes('data-domains="esuyo.com"')) bad(`Umami tracker must carry data-domains="esuyo.com": ${tag.slice(0, 120)}`);
    if (!/\bdefer\b/.test(tag)) bad(`Umami tracker must be deferred: ${tag.slice(0, 120)}`);
  }
  const ana = anaTags(head);
  if (ana.length !== 1) bad(`needs exactly one ana tracker script, has ${ana.length}`);
  else {
    const tag = ana[0];
    if (!tag.includes(`src="${anaSrc}"`)) bad(`ana tracker has the wrong src: ${tag.slice(0, 120)}`);
    if (!tag.includes(`data-key="${anaKey}"`)) bad(`ana tracker has the wrong data-key: ${tag.slice(0, 120)}`);
    if (!tag.includes('data-domain="esuyo.com"')) bad(`ana tracker must carry data-domain="esuyo.com": ${tag.slice(0, 120)}`);
    if (!/\bdefer\b/.test(tag)) bad(`ana tracker must be deferred: ${tag.slice(0, 120)}`);
  }
  if (tags.length === 1 && ana.length === 1) trackerPages++;

  if (address.endsWith('/404.html')) {
    if (!/name="robots" content="noindex"/.test(head)) bad('must not be indexed');
    continue;
  }
  const one = (name, values) => { if (values.length !== 1 || !values[0]) bad(`needs exactly one ${name}, has ${values.length}`); return values[0] ?? ''; };
  const title = one('title', all(/<title>(.*?)<\/title>/gs));
  const description = one('description', all(/<meta name="description" content="([^"]*)"/g));
  const canonical = one('canonical', all(/<link rel="canonical" href="([^"]*)"/g));
  for (const property of ['og:title', 'og:description', 'og:url', 'og:image', 'og:type']) one(property, all(new RegExp(`<meta property="${property}" content="([^"]*)"`, 'g')));

  if (title.length > 65) bad(`title is ${title.length} characters, at most 65 are shown`);
  if (description.length < 50 || description.length > 160) bad(`description is ${description.length} characters, aim for 50 to 160: ${description}`);
  if (titles.has(title)) bad(`same title as ${titles.get(title)}: ${title}`);
  if (descriptions.has(description)) bad(`same description as ${descriptions.get(description)}`);
  titles.set(title, address); descriptions.set(description, address);
  if (canonical !== origin + address) bad(`canonical is ${canonical}`);
  if (!sitemap.delete(origin + address)) bad('is not in the sitemap');
  if (/name="robots" content="[^"]*noindex/.test(head)) bad('is blocked from search');
  if (!/<html[^>]*\slang="en"/.test(html)) bad('has no language');

  const headings = [...html.matchAll(/<h([1-6])[\s>]/g)].map((m) => Number(m[1]));
  if (headings.filter((h) => h === 1).length !== 1) bad('needs exactly one h1');
  for (const m of html.matchAll(/<img\b[^>]*>/g)) if (!/\salt=/.test(m[0])) bad(`image without alt text: ${m[0].slice(0, 80)}`);
  const data = [...html.matchAll(/<script[^>]*application\/ld\+json[^>]*>(.*?)<\/script>/gs)];
  if (!data.length) bad('has no structured data');
  for (const m of data) try { JSON.parse(m[1]); } catch { bad('structured data is not valid JSON'); }
}
for (const extra of sitemap) problems.push(`sitemap lists a page that does not exist: ${extra}`);

let links = 0;
for (const [address, { html }] of pages) {
  for (const m of html.matchAll(/<a\b[^>]*\shref="([^"]*)"/g)) {
    const url = new URL(text(m[1]), origin + address);
    if (url.origin !== origin) continue;
    links++;
    const target = pages.get(url.pathname);
    if (!target) problems.push(`${address}: broken link ${m[1]}`);
    else if (url.hash.length > 1 && url.hash !== '#_top' && !target.ids.has(decodeURIComponent(url.hash.slice(1)))) problems.push(`${address}: no such section ${m[1]}`);
  }
}
if (pages.size < 2 || !links) problems.push('found almost nothing to check: was the site built?');
if (!trackerPages) problems.push(`found no page with both trackers among the ${pages.size} pages`);
console.log(problems.join('\n'));
console.log(`${pages.size} pages, ${links} internal links, ${trackerPages} pages with both trackers, ${problems.length} problems`);
process.exit(problems.length ? 1 : 0);
