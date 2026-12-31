// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import codeTheme from './src/styles/code-theme.mjs';
import { GITHUB_URL } from './src/site.mjs';

// Served under /tsdb: the product page at /tsdb/, the documentation at /tsdb/docs/.
// The proxy strips /tsdb/ before the request reaches the container.
export default defineConfig({
  site: 'https://esuyo.com',
  base: '/tsdb/',
  trailingSlash: 'always',
  integrations: [
    starlight({
      title: 'esuyo tsdb',
      description: 'A time-series database you query with SQL.',
      favicon: '/favicon.svg',
      social: GITHUB_URL ? [{ icon: 'github', label: 'GitHub', href: GITHUB_URL }] : [],
      sidebar: [
        { label: 'Get started', items: ['docs', 'docs/install', 'docs/quick-start'] },
        {
          label: 'Connect',
          items: [
            'docs/connect',
            'docs/connect/python',
            'docs/connect/java',
            'docs/connect/nodejs',
            'docs/connect/go',
            'docs/connect/csharp',
            'docs/connect/grafana',
          ],
        },
        {
          label: 'Model your data',
          items: [
            'docs/model/tables',
            'docs/model/data-types',
            'docs/model/symbols',
            'docs/model/keys-and-constraints',
            'docs/model/indexes',
            'docs/model/views',
            'docs/model/clustered-partitions',
          ],
        },
        {
          label: 'Load and change data',
          items: [
            'docs/write/insert',
            'docs/write/copy',
            'docs/write/update-and-delete',
            'docs/write/transactions',
          ],
        },
        {
          label: 'Query',
          items: [
            'docs/query/time-filters',
            'docs/query/bars',
            'docs/query/latest-values',
            'docs/query/as-of-joins',
            'docs/query/window-joins',
            'docs/query/window-functions',
            'docs/query/aggregates',
            'docs/query/joins-and-sets',
            'docs/query/pivot',
            'docs/query/json-and-arrays',
            'docs/query/listen-notify',
          ],
        },
        {
          label: 'Run it',
          items: [
            'docs/run/configuration',
            'docs/run/users-and-privileges',
            'docs/run/backup-and-restore',
            'docs/run/health-and-metrics',
            'docs/run/durability',
            'docs/run/memory-limits',
            'docs/run/storage-tiers',
            'docs/run/replication',
            'docs/run/automatic-failover',
            'docs/run/gateway',
            'docs/run/upgrading',
          ],
        },
        {
          label: 'Reference',
          items: [
            'docs/reference/sql-statements',
            'docs/reference/functions',
            'docs/reference/data-types',
            'docs/reference/command-line',
            'docs/reference/error-codes',
            'docs/reference/catalog-views',
            'docs/reference/postgresql-compatibility',
          ],
        },
      ],
      customCss: [
        '@fontsource-variable/inter',
        '@fontsource-variable/space-grotesk',
        '@fontsource-variable/jetbrains-mono',
        './src/styles/tokens.css',
        './src/styles/docs.css',
      ],
      components: {
        Head: './src/components/Head.astro',
        SiteTitle: './src/components/SiteTitle.astro',
        ThemeProvider: './src/components/ThemeProvider.astro',
        ThemeSelect: './src/components/ThemeSelect.astro',
      },
      // Code blocks stay dark in both themes.
      expressiveCode: {
        // No empty terminal title bar above shell commands.
        defaultProps: { overridesByLang: { 'sh,bash': { frame: 'none' } } },
        themes: [codeTheme],
        useStarlightUiThemeColors: false,
        styleOverrides: {
          borderRadius: '12px',
          borderColor: '#2E2A24',
          codeFontFamily: "'JetBrains Mono Variable', ui-monospace, monospace",
          codeBackground: '#1C1915',
          frames: {
            terminalBackground: '#1C1915',
            terminalTitlebarBackground: '#1C1915',
            terminalTitlebarBorderBottomColor: '#2E2A24',
            terminalTitlebarDotsForeground: '#6B645A',
            editorActiveTabBackground: '#1C1915',
            editorTabBarBackground: '#1C1915',
            editorActiveTabForeground: '#9A9287',
          },
        },
      },
    }),
  ],
});
