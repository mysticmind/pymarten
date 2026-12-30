import { fileURLToPath, URL } from 'node:url'
import { regionSnippetPlugin } from '@radarleaf/markdown-it-region-snippets'
import { defineConfig } from 'vitepress'

const repository = 'https://github.com/mysticmind/pymarten'

// Previews of links need whole addresses.
const site = process.env.DOCS_SITE ?? 'https://mysticmind.github.io'
// GitHub Pages serves the site of a project in a folder. With a domain of its own, set DOCS_BASE to /.
const base = process.env.DOCS_BASE ?? '/pymarten/'

export default defineConfig({
  base,
  head: [
    ['link', { rel: 'icon', href: `${base}favicon.ico`, sizes: '32x32' }],
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}favicon.svg` }],
    ['link', { rel: 'apple-touch-icon', href: `${base}apple-touch-icon.png` }],
    ['link', { rel: 'manifest', href: `${base}site.webmanifest` }],
    ['meta', { name: 'theme-color', content: '#3776ab' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:site_name', content: 'PyMarten' }],
    ['meta', { property: 'og:image', content: `${site}${base}social.png` }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
  ],
  transformPageData(page) {
    // What a preview of a link shows.
    page.frontmatter.head ??= []
    page.frontmatter.head.push(['meta', { property: 'og:title', content: page.title || 'PyMarten' }])
  },
  lang: 'en-US',
  title: 'PyMarten',
  titleTemplate: ':title | PyMarten',
  description: 'Document database and event store for Python, built on PostgreSQL JSONB',
  cleanUrls: true,
  srcExclude: ['design.md', 'progress.md'],

  markdown: {
    config(md) {
      // Every sample is part of a test in tests/samples, or of an example that has tests. A missing one fails the build.
      md.use(regionSnippetPlugin, {
        rootDir: fileURLToPath(new URL('../..', import.meta.url)),
        dirs: ['tests/samples', 'examples/orders/orders'],
        extensions: ['.py'],
        include: /^sample_\w+$/,
        urlPrefix: `${repository}/blob/main`,
      })
    },
  },

  themeConfig: {
    logo: { src: '/favicon.svg', alt: '' },
    search: { provider: 'local' },
    outline: [2, 3],
    socialLinks: [{ icon: 'github', link: repository }],
    editLink: { pattern: `${repository}/edit/main/docs/:path`, text: 'Suggest changes to this page' },

    nav: [
      { text: 'Intro', link: '/introduction' },
      { text: 'Document DB', link: '/documents/', activeMatch: '/documents/' },
      { text: 'Event Store', link: '/events/', activeMatch: '/events/' },
      { text: 'Tutorial', link: '/tutorials/', activeMatch: '/tutorials/' },
      { text: 'API', link: '/reference/', activeMatch: '/reference/' },
    ],

    sidebar: [
      {
        text: 'Introduction',
        items: [
          { text: 'What is PyMarten?', link: '/introduction' },
          { text: 'Getting Started', link: '/getting-started' },
          { text: 'A Web Service with FastAPI', link: '/tutorials/fastapi' },
          { text: 'Coming from .NET Marten', link: '/coming-from-dotnet' },
          { text: 'Coming from MongoDB', link: '/coming-from-mongodb' },
          { text: 'Sharing a Database with .NET', link: '/sharing-with-dotnet' },
          { text: 'Versions and Changes', link: '/versions' },
        ],
      },
      {
        text: 'Tutorial',
        collapsed: true,
        items: [
          { text: 'A Freight & Delivery System', link: '/tutorials/' },
          { text: '1. Modeling Documents', link: '/tutorials/modeling-documents' },
          { text: '2. Evolving to Events', link: '/tutorials/evolve-to-event-sourcing' },
          { text: '3. Deciding', link: '/tutorials/deciding' },
          { text: '4. Read Models', link: '/tutorials/read-model-projections' },
          { text: '5. Going to Production', link: '/tutorials/production' },
        ],
      },
      {
        text: 'Document Database',
        collapsed: true,
        items: [
          { text: 'PyMarten as Document DB', link: '/documents/' },
          { text: 'Built on JSONB', link: '/documents/jsonb' },
          { text: 'Document Identity', link: '/documents/identity' },
          { text: 'Opening Sessions', link: '/documents/sessions' },
          { text: 'Storing Documents', link: '/documents/storing' },
          { text: 'Deleting Documents', link: '/documents/deletes' },
          { text: 'Partial Updates', link: '/documents/partial-updates-patching' },
          { text: 'Optimistic Concurrency', link: '/documents/concurrency' },
          { text: 'Metadata', link: '/documents/metadata' },
          { text: 'Type Hierarchies', link: '/documents/hierarchies' },
          { text: 'Binary Data', link: '/documents/binary-documents' },
          { text: 'Bulk Insert', link: '/documents/bulk-insert' },
          { text: 'Initial Data', link: '/documents/initial-data' },
          { text: 'Sequences', link: '/documents/sequences' },
          { text: 'Your Own SQL in a Session', link: '/documents/execute-custom-sql' },
          { text: 'Web Applications', link: '/documents/web' },
          { text: 'Database Storage', link: '/documents/storage' },
          {
            text: 'Querying Documents',
            collapsed: true,
            items: [
              { text: 'Overview', link: '/documents/querying/' },
              { text: 'Loading by Id', link: '/documents/querying/byid' },
              { text: 'Conditions', link: '/documents/querying/operators' },
              { text: 'Lists and Dictionaries', link: '/documents/querying/child-collections' },
              { text: 'Selecting and Grouping', link: '/documents/querying/projections' },
              { text: 'Joins', link: '/documents/querying/joins' },
              { text: 'Including Related Documents', link: '/documents/querying/include' },
              { text: 'Paging and Streaming', link: '/documents/querying/paging' },
              { text: 'Union Types', link: '/documents/querying/unions' },
              { text: 'Raw JSON', link: '/documents/querying/query-json' },
              { text: 'SQL', link: '/documents/querying/sql' },
              { text: 'Batched Queries', link: '/documents/querying/batched-queries' },
              { text: 'Reusable Queries', link: '/documents/querying/reusable' },
            ],
          },
          {
            text: 'Searching',
            collapsed: true,
            items: [
              { text: 'Full Text', link: '/documents/full-text' },
              { text: 'Vectors (pgvector)', link: '/documents/pgvector' },
              { text: 'Places (PostGIS)', link: '/documents/postgis' },
            ],
          },
          {
            text: 'Indexing Documents',
            collapsed: true,
            items: [
              { text: 'Indexes', link: '/documents/indexing/' },
              { text: 'Duplicated Fields', link: '/documents/indexing/duplicated-fields' },
              { text: 'Foreign Keys', link: '/documents/indexing/foreign-keys' },
            ],
          },
          {
            text: 'Large Tables',
            collapsed: true,
            items: [
              { text: 'Partitions', link: '/documents/partitions' },
              { text: 'TimescaleDB', link: '/documents/timescaledb' },
            ],
          },
        ],
      },
      {
        text: 'Event Store',
        collapsed: true,
        items: [
          { text: 'Understanding Event Sourcing', link: '/events/learning' },
          { text: 'PyMarten as Event Store', link: '/events/' },
          { text: 'Quick Start', link: '/events/quickstart' },
          { text: 'Deciders', link: '/events/deciders' },
          { text: 'Appending Events', link: '/events/appending' },
          { text: 'Reading Aggregates', link: '/events/read-aggregates' },
          { text: 'Querying Events', link: '/events/querying' },
          { text: 'Metadata', link: '/events/metadata' },
          { text: 'Natural Keys', link: '/events/natural-keys' },
          { text: 'Dynamic Consistency Boundary', link: '/events/dcb' },
          { text: 'Event Versioning', link: '/events/versioning' },
          { text: 'Bulk Appending and Importing', link: '/events/bulk-appending' },
          { text: 'Binary Serialization', link: '/events/binary-serialization' },
          {
            text: 'Looking after Events',
            collapsed: true,
            items: [
              { text: 'Archiving Streams', link: '/events/archiving' },
              { text: 'Stream Compacting', link: '/events/compacting' },
              { text: 'Removing Protected Information', link: '/events/protection' },
              { text: 'Rewriting Stored Events', link: '/events/rewriting' },
              { text: 'Skipping Events', link: '/events/skipping' },
            ],
          },
          { text: 'Configuration', link: '/events/configuration' },
          { text: 'Optimizing Performance', link: '/events/optimizing' },
          { text: 'Storage', link: '/events/storage' },
        ],
      },
      {
        text: 'Projections',
        collapsed: true,
        items: [
          { text: 'Overview', link: '/events/projections/' },
          { text: 'Aggregates', link: '/events/projections/aggregate-projections' },
          { text: 'Single Stream Projections', link: '/events/projections/single-stream-projections' },
          { text: 'Multi Stream Projections', link: '/events/projections/multi-stream-projections' },
          { text: 'Event Projections', link: '/events/projections/event-projections' },
          { text: 'Flat Tables', link: '/events/projections/flat' },
          { text: 'Vector Projections', link: '/events/projections/vectors' },
          { text: 'Enriching Events', link: '/events/projections/enrichment' },
          { text: 'Side Effects', link: '/events/projections/side-effects' },
          { text: 'Composite Projections', link: '/events/projections/composite' },
          { text: 'The Async Daemon', link: '/events/projections/async-daemon' },
          { text: 'Reading Your Own Writes', link: '/events/projections/waiting' },
          { text: 'Failures and Parking', link: '/events/projections/failures' },
          { text: 'Rebuilding', link: '/events/projections/rebuilding' },
          { text: 'New Versions', link: '/events/projections/versioning' },
          { text: 'Noticing Changes', link: '/events/projections/definitions' },
          { text: 'Event Subscriptions', link: '/events/subscriptions' },
        ],
      },
      {
        text: 'Multi-Tenancy',
        collapsed: true,
        items: [
          { text: 'Overview', link: '/configuration/multitenancy' },
          { text: 'Tenants in Shared Tables', link: '/documents/multi-tenancy' },
          { text: 'Events of Tenants', link: '/events/multitenancy' },
          { text: 'Database per Tenant', link: '/configuration/database-per-tenant' },
          { text: 'A Pool of Databases', link: '/configuration/database-pool' },
        ],
      },
      {
        text: 'Configuration',
        collapsed: true,
        items: [
          { text: 'Store Options', link: '/configuration/storeoptions' },
          { text: 'JSON', link: '/configuration/json' },
          { text: 'Connections and Resiliency', link: '/configuration/connections' },
          { text: 'Command Line', link: '/configuration/cli' },
        ],
      },
      {
        text: 'Schema',
        collapsed: true,
        items: [
          { text: 'Database Management', link: '/schema/' },
          { text: 'Schema Migrations', link: '/schema/migrations' },
          { text: 'Your Own Database Objects', link: '/schema/extensions' },
          { text: 'Tearing Down', link: '/schema/cleaning' },
        ],
      },
      {
        text: 'Testing and Operations',
        collapsed: true,
        items: [
          { text: 'Testing', link: '/testing' },
          { text: 'Listeners', link: '/listeners' },
          { text: 'Performance', link: '/performance' },
          { text: 'Diagnostics', link: '/diagnostics' },
          { text: 'OpenTelemetry', link: '/otel' },
          { text: 'Health Checks', link: '/health' },
          { text: 'FAQ & Troubleshooting', link: '/troubleshoot' },
        ],
      },
      {
        text: 'API Reference',
        collapsed: true,
        items: [
          { text: 'Overview', link: '/reference/' },
          { text: 'Store and Sessions', link: '/reference/store' },
          { text: 'Documents', link: '/reference/documents' },
          { text: 'Queries', link: '/reference/queries' },
          { text: 'Searches and Indexes', link: '/reference/search' },
          { text: 'Events', link: '/reference/events' },
          { text: 'Tags', link: '/reference/tags' },
          { text: 'Projections', link: '/reference/projections' },
          { text: 'Daemon and Subscriptions', link: '/reference/daemon' },
          { text: 'Tenants and Databases', link: '/reference/tenancy' },
          { text: 'Schema', link: '/reference/schema' },
          { text: 'Operations and Testing', link: '/reference/operations' },
          { text: 'Errors', link: '/reference/errors' },
        ],
      },
    ],
  },
})
