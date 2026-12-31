# Writing documentation

The site is built from the MDX files in `src/content/docs/docs/`. A file's path
is its address: `query/bars.mdx` is served at `/tsdb/docs/query/bars/`.

## Who it is for

Developers who use esuyo tsdb in their own application. They know SQL and their
own language. They do not know, or need to know, how the database is built.

## Rules

1. Say what the database does, and how to use it well. Do not write about bugs,
   limitations or missing features. Where a reader must do something to keep their
   data safe, give the instruction in one or two plain sentences ("Run your script of
   users and grants after a restore"), without describing a problem. Bugs belong in
   the issue tracker.
2. One page, one task or feature. Start with a sentence or two on what it is for,
   then a working example, then the details.
3. Every statement must be true of the current build. Run it; do not copy it from
   older text without checking.
4. Plain words and short sentences. Address the reader as "you". No marketing
   words, no speed claims, and no comparisons with other databases (except how
   PostgreSQL clients and syntax carry over).
5. No issue numbers, project history, or names of internal parts.
6. Use varied example data: sensors, requests, orders, trades. Use invented names
   (`ACME`, `boiler`), never real companies or people.
7. Headings in sentence case. `esuyo tsdb` in lower case. Commands and SQL in
   backticks or code blocks.

## Page format

```mdx
---
title: Latest values
description: One sentence for search results.
---
import { Aside } from '@astrojs/starlight/components';
```

- Do not repeat the title as a heading; start with text, then `##` headings.
- Link with full paths: `[Bars](/tsdb/docs/query/bars/)`.
- In MDX text, `{`, `}` and `<` outside backticks are code: put them in backticks.
- Tabs for languages: `<Tabs syncKey="language">` and `<TabItem label="Python">`.

## Examples are tested

`scripts/check_site_examples.py` runs every ` ```sql ` block against a server, in
page order, in one session per page. A page starts with an empty database, so it
creates the tables it uses.

- Show results with ` ```text title="Result" ` directly after the SQL block. It is
  compared with the last statement's real result, so paste real output and use
  `ORDER BY`.
- Put `-- expect-error` on the line above a statement that should fail.
- SQL that cannot run there (it needs a cluster, files or a restart) goes in a
  ` ```sql ` block only if it runs; otherwise use ` ```text ` and test it by hand.
- Programs live in `examples/<language>/` and are shown from the file, so the code
  on the page is the code that was run:

  ```mdx
  import { Code } from '@astrojs/starlight/components';
  import program from '../../../../../examples/python/quickstart.py?raw';

  <Code code={program} lang="python" title="quickstart.py" />
  ```

## Build and publish

`npm ci`, then `npm run dev` shows the site while you write. `npm run build` and
`npm run check` test the finished pages: titles, descriptions, links and anchors.

`services/website/Dockerfile` builds the site and serves it with nginx on port 8080:

```sh
docker build -t esuyo-tsdb-site services/website
docker run -d --restart unless-stopped -p 8080:8080 esuyo-tsdb-site
```
