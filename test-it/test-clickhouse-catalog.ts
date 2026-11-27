import type { ClickHouseConfig } from '#types'
import type { CatalogPlugin } from '@data-fair/types-catalogs'
import type { ClickHouseCapabilities } from '../lib/capabilities.ts'

import { strict as assert } from 'node:assert'
import { Readable } from 'node:stream'
import { describe, it, before, after, beforeEach, mock } from 'node:test'
import fs from 'fs-extra'
import { capabilities } from '../lib/capabilities.ts'
import { logFunctions } from './test-utils.ts'

type QueryParams = {
  query: string
  format?: string
  query_params?: Record<string, any>
  clickhouse_settings?: Record<string, any>
}
type CommandParams = { query: string }
type InsertParams = { table: string, values: Record<string, any>[], format?: string, clickhouse_settings?: Record<string, any> }

let queryImpl: (params: QueryParams) => any
let commandImpl: (params: CommandParams) => any
let insertImpl: (params: InsertParams) => any
let queries: QueryParams[] = []
let commands: CommandParams[] = []
let inserts: InsertParams[] = []
let closeCount = 0
let fetchImpl: (url: string, init?: RequestInit) => Promise<Response>

const resultSet = (rows: any[]) => ({
  json: async () => rows,
  text: async () => '1',
  stream: () => Readable.from([rows.map(row => ({ json: () => row }))])
})

const fakeClient = {
  query: async (params: QueryParams) => {
    queries.push(params)
    return queryImpl(params)
  },
  command: async (params: CommandParams) => {
    commands.push(params)
    return commandImpl(params)
  },
  insert: async (params: InsertParams) => {
    inserts.push(params)
    return insertImpl(params)
  },
  close: async () => {
    closeCount++
  }
}

// Must be registered before the plugin (and its connection module) is imported.
mock.module('@clickhouse/client', { exports: { createClient: () => fakeClient } })

const catalogConfig: ClickHouseConfig = {
  url: 'http://localhost:8123',
  username: 'default',
  password: '********'
}

const secrets = { password: 's3cr3t' }

const importColumns = [
  { name: 'ID', type: 'UInt64' },
  { name: 'PRICE', type: 'Nullable(Decimal(10,2))' },
  { name: 'ACTIVE', type: 'Bool' },
  { name: 'CREATED', type: 'Date' },
  { name: 'UPDATED', type: 'DateTime64(3)' },
  { name: 'NAME', type: 'LowCardinality(Nullable(String))' },
  { name: 'TAGS', type: 'Array(String)' }
]

const importRows = [
  {
    ID: '1',
    PRICE: '1.50',
    ACTIVE: true,
    CREATED: '2024-01-01',
    UPDATED: '2024-01-02T03:04:05.000Z',
    NAME: 'a',
    TAGS: ['x', 'y']
  }
]

const defaultQuery = (params: QueryParams) => {
  const sql = params.query
  if (sql.trim() === 'SELECT 1') return resultSet([])
  if (sql.includes('system.databases')) {
    return resultSet([{ name: 'db1' }, { name: 'system' }, { name: 'INFORMATION_SCHEMA' }, { name: '_temporary_and_external_tables' }])
  }
  if (sql.includes('system.tables')) {
    if (sql.includes('name = {table: String}')) return resultSet([])
    return resultSet([
      { name: 'table1', comment: 'Table 1', metadata_modification_time: '2024-01-02T03:04:05Z' },
      { name: 'view1', comment: null, metadata_modification_time: null }
    ])
  }
  if (sql.includes('system.columns')) return resultSet(importColumns)
  if (sql.startsWith('SELECT `ID`')) return resultSet(importRows)
  return resultSet([])
}

const catalogDataset = {
  id: 'ds1',
  slug: 'my-dataset',
  title: 'My dataset',
  href: 'https://datafair.example/api/v1/datasets/ds1',
  schema: [
    { key: 'label', type: 'string' },
    { key: 'price', type: 'number' },
    { key: 'active', type: 'boolean' },
    { key: 'created', type: 'string', format: 'date' },
    { key: 'updated', type: 'string', format: 'date-time' },
    { key: 'tags', type: 'array' },
    { key: 'weird key', type: 'string' },
    { key: '_geoshape', type: 'string', 'x-calculated': true }
  ]
}

const datasetRow = {
  label: 'A',
  price: 1.5,
  active: true,
  created: '2024-01-01',
  updated: '2024-01-02T03:04:05Z',
  tags: ['x'],
  'weird key': 'v'
}

const originalFetch = globalThis.fetch

describe('clickhouse catalog', () => {
  before(() => {
    if (!fs.existsSync('./test-it/test-dl')) fs.mkdirSync('./test-it/test-dl', { recursive: true })
    fetchImpl = async () => new Response('not found', { status: 404 })
    globalThis.fetch = (async (input: any, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.url
      return fetchImpl(url, init)
    }) as typeof fetch
  })

  after(() => {
    globalThis.fetch = originalFetch
    fs.removeSync('./test-it/test-dl')
  })

  beforeEach(() => {
    queryImpl = defaultQuery
    commandImpl = async () => {}
    insertImpl = async () => {}
    queries = []
    commands = []
    inserts = []
    closeCount = 0
    fetchImpl = async () => new Response('not found', { status: 404 })
  })

  const getPlugin = async (): Promise<CatalogPlugin<ClickHouseConfig, ClickHouseCapabilities>> => {
    const mod = await import('../index.ts')
    return mod.default
  }

  describe('connection options', () => {
    it('should use the secret password when the config one is masked', async () => {
      const { clickHouseClientOptions } = await import('../lib/connection.ts')
      const options = clickHouseClientOptions(catalogConfig, secrets)
      assert.equal(options.url, 'http://localhost:8123')
      assert.equal(options.username, 'default')
      assert.equal(options.password, 's3cr3t')
    })

    it('should default to the default user and use the plain password', async () => {
      const { clickHouseClientOptions } = await import('../lib/connection.ts')
      const options = clickHouseClientOptions({ url: 'https://ch.example:8443', password: 'plain' }, {})
      assert.equal(options.username, 'default')
      assert.equal(options.password, 'plain')
    })
  })

  describe('prepare', () => {
    it('should mask the password and the Data Fair API key', async () => {
      const plugin = await getPlugin()
      const config = { ...catalogConfig, password: '12345', dataFairApiKey: 'df-secret' }
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({
        catalogConfig: config,
        secrets: {},
        capabilities
      })
      assert.equal((newConfig as ClickHouseConfig).password, '********')
      assert.equal((newConfig as ClickHouseConfig).dataFairApiKey, '********')
      assert.equal(newSecrets?.password, '12345')
      assert.equal(newSecrets?.dataFairApiKey, 'df-secret')
    })

    it('should remove empty secrets', async () => {
      const plugin = await getPlugin()
      const { secrets: newSecrets } = await plugin.prepare({
        catalogConfig: { ...catalogConfig, password: '', dataFairApiKey: '' },
        secrets: { password: 'old', dataFairApiKey: 'old' },
        capabilities
      })
      assert.equal(newSecrets?.password, undefined)
      assert.equal(newSecrets?.dataFairApiKey, undefined)
    })

    it('should keep an existing secret when the field is omitted', async () => {
      const plugin = await getPlugin()
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({
        catalogConfig: { url: 'http://localhost:8123' },
        secrets: { password: 'kept' },
        capabilities
      })
      assert.equal((newConfig as ClickHouseConfig).password, '********')
      assert.equal(newSecrets?.password, 'kept')
    })

    it('should reject credentials embedded in the URL', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({
          catalogConfig: { url: 'http://user:pass@localhost:8123', password: '' },
          secrets: {},
          capabilities
        }),
        /credentials must not be embedded/
      )
    })

    it('should throw Connection test failed on a query error', async () => {
      const plugin = await getPlugin()
      queryImpl = () => { throw new Error('Authentication failed') }
      await assert.rejects(
        plugin.prepare({ catalogConfig, secrets, capabilities }),
        /Connection test failed/
      )
    })

    it('should check that the configured database exists', async () => {
      const plugin = await getPlugin()
      queryImpl = (params) => {
        if (params.query.includes('system.databases')) return resultSet([])
        return resultSet([])
      }
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig, database: 'missing' }, secrets, capabilities }),
        /Connection test failed/
      )
    })
  })

  describe('list', () => {
    it('should list databases and filter system databases', async () => {
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: {} })
      assert.equal(res.count, 1)
      assert.deepEqual(res.results.map(r => r.title), ['db1'])
      assert.ok(res.results.every(r => r.type === 'folder'))
      assert.equal(res.path.length, 0)
    })

    it('should list the tables of the configured database directly for imports', async () => {
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig: { ...catalogConfig, database: 'db1' }, secrets, params: {} })
      assert.deepEqual(res.results.map(r => r.title), ['table1', 'view1'])
      const table = res.results[0]
      assert.equal(table.type, 'resource')
      assert.equal(table.id, 'db1/table1')
      assert.equal((table as any).format, 'csv')
      assert.equal((table as any).description, 'Table 1')
      assert.equal((table as any).updatedAt, '2024-01-02T03:04:05.000Z')
      const tablesQuery = queries.find(q => q.query.includes('FROM system.tables'))!
      assert.match(tablesQuery.query, /NOT startsWith\(name, '\.inner'\)/)
      assert.deepEqual(
        [tablesQuery.query_params?.tempPrefix, tablesQuery.query_params?.oldPrefix],
        ['__df_tmp_', '__df_old_']
      )
      assert.ok(queries.some(q => q.clickhouse_settings?.date_time_output_format === 'iso'))
    })

    it('should expose the configured database as a folder when selecting a publication destination', async () => {
      const plugin = await getPlugin()
      const res = await plugin.list!({
        catalogConfig: { ...catalogConfig, database: 'db1' },
        secrets,
        params: { action: 'createResource' }
      })
      assert.equal(res.count, 1)
      assert.equal(res.results[0].type, 'folder')
      assert.equal(res.results[0].id, 'db1')
    })

    it('should list the tables of a selected database', async () => {
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'db1' } })
      assert.deepEqual(res.results.map(r => r.id), ['db1/table1', 'db1/view1'])
      assert.equal(res.path.length, 1)
      assert.equal(res.path[0].id, 'db1')
    })

    it('should filter results with the search param', async () => {
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'db1', q: 'view' } })
      assert.equal(res.count, 1)
      assert.equal(res.results[0].title, 'view1')
    })

    it('should refuse a database other than the configured one', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.list!({ catalogConfig: { ...catalogConfig, database: 'db1' }, secrets, params: { currentFolderId: 'other' } }),
        /not exposed by this catalog/
      )
    })

    it('should reject an invalid folder id', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'db1/table1' } }),
        /Invalid ClickHouse folder id/
      )
    })
  })

  describe('getResource', () => {
    it('should export the table to a csv file with a mapped schema', async () => {
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'db1/table1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: true, schema: true }
      })
      assert.equal(res.title, 'table1')
      assert.equal(res.format, 'csv')
      assert.equal(res.filePath, './test-it/test-dl/table1.csv')
      assert.ok(await fs.pathExists(res.filePath))
      const content = await fs.readFile(res.filePath, 'utf-8')
      const lines = content.trim().split('\n')
      assert.equal(lines[0], 'ID,PRICE,ACTIVE,CREATED,UPDATED,NAME,TAGS')
      assert.equal(lines[1], '1,1.50,true,2024-01-01,2024-01-02T03:04:05.000Z,a,"[""x"",""y""]"')
      // data-fair matches the CSV columns with the schema by their escaped (lower case) key
      assert.deepEqual(res.schema, [
        { key: 'id', type: 'integer', 'x-originalName': 'ID' },
        { key: 'price', type: 'number', 'x-originalName': 'PRICE' },
        { key: 'active', type: 'boolean', 'x-originalName': 'ACTIVE' },
        { key: 'created', type: 'string', format: 'date', 'x-originalName': 'CREATED' },
        { key: 'updated', type: 'string', format: 'date-time', 'x-originalName': 'UPDATED' },
        { key: 'name', type: 'string', 'x-originalName': 'NAME' },
        { key: 'tags', type: 'string', 'x-originalName': 'TAGS' }
      ])
      const columnsQuery = queries.find(q => q.query.includes('system.columns'))!
      assert.match(columnsQuery.query, /default_kind != 'EPHEMERAL'/)
      assert.equal(closeCount, 1)
    })

    it('should rename the columns whose key is empty or already used', async () => {
      const { exportColumns } = await import('../lib/download.ts')
      const columns = exportColumns([
        { name: 'ID', type: 'UInt8' },
        { name: 'id', type: 'String' },
        { name: '日本', type: 'String' },
        { name: 'A B', type: 'String' },
        { name: 'a_b', type: 'String' },
        { name: 'n.a', type: 'Array(String)' }
      ])
      assert.deepEqual(columns.map(c => c.header), ['ID', 'id_2', 'column_3', 'A B', 'a_b_2', 'n.a'])
      assert.deepEqual(columns.map(c => c.field.key), ['id', 'id_2', 'column_3', 'a_b', 'a_b_2', 'na'])
      assert.deepEqual(columns.map(c => c.field['x-originalName']), ['ID', 'id', '日本', 'A B', 'a_b', 'n.a'])
    })

    it('should fail when ClickHouse writes an error row in the middle of the export', async () => {
      const plugin = await getPlugin()
      queryImpl = (params) => {
        if (params.query.startsWith('SELECT `ID`')) {
          return resultSet([importRows[0], { exception: 'Code: 395. DB::Exception: boom' }])
        }
        return defaultQuery(params)
      }
      await assert.rejects(
        plugin.getResource!({
          catalogConfig,
          secrets,
          importConfig: {},
          resourceId: 'db1/table1',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /ClickHouse failed while exporting db1\.table1: Code: 395\. DB::Exception: boom/
      )
    })

    it('should refuse a database other than the configured one', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.getResource!({
          catalogConfig: { ...catalogConfig, database: 'db1' },
          secrets,
          importConfig: {},
          resourceId: 'other/table1',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /not exposed by this catalog/
      )
    })

    it('should omit the schema when schema update is disabled', async () => {
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'db1/table1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: false, schema: false }
      })
      assert.equal(res.schema, undefined)
    })

    it('should reject an invalid resource id', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.getResource!({
          catalogConfig,
          secrets,
          importConfig: {},
          resourceId: 'db1',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /Invalid ClickHouse resource id/
      )
    })
  })

  describe('type mapping', () => {
    it('should map ClickHouse types to data-fair fields', async () => {
      const { clickHouseTypeToSchema } = await import('../lib/download.ts')
      assert.deepEqual(clickHouseTypeToSchema('Nullable(UInt64)'), { type: 'integer' })
      assert.deepEqual(clickHouseTypeToSchema('Int128'), { type: 'string' })
      assert.deepEqual(clickHouseTypeToSchema('LowCardinality(String)'), { type: 'string' })
      assert.deepEqual(clickHouseTypeToSchema('Decimal(10,2)'), { type: 'number' })
      assert.deepEqual(clickHouseTypeToSchema('Bool'), { type: 'boolean' })
      assert.deepEqual(clickHouseTypeToSchema('Date32'), { type: 'string', format: 'date' })
      assert.deepEqual(clickHouseTypeToSchema("DateTime64(3, 'UTC')"), { type: 'string', format: 'date-time' })
      assert.deepEqual(clickHouseTypeToSchema('Array(Tuple(String, Int8))'), { type: 'string' })
    })
  })

  describe('publishDataset', () => {
    const publish = async (
      publication: any,
      dataset: any = catalogDataset,
      config: ClickHouseConfig = catalogConfig,
      publishSecrets: Record<string, string> = secrets
    ) => {
      const plugin = await getPlugin()
      return plugin.publishDataset!({
        catalogConfig: config,
        secrets: publishSecrets,
        dataset,
        publication,
        log: logFunctions
      })
    }

    it('should create a table from the dataset lines', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [datasetRow], total: 1 }), {
        status: 200,
        headers: { 'content-type': 'application/json' }
      })
      const publication = { action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } }
      const res = await publish(publication)

      assert.equal(res.remoteResource?.id, 'db1/my_dataset')
      assert.equal(res.remoteResource?.title, 'my_dataset')
      const create = commands.find(c => c.query.startsWith('CREATE TABLE `db1`.`__df_tmp_'))
      assert.ok(create)
      assert.match(create!.query, /`label` Nullable\(String\)/)
      assert.match(create!.query, /`price` Nullable\(Float64\)/)
      assert.match(create!.query, /`active` Nullable\(Bool\)/)
      assert.match(create!.query, /`created` Nullable\(Date32\)/)
      assert.match(create!.query, /`updated` Nullable\(DateTime64\(3, 'UTC'\)\)/)
      assert.match(create!.query, /`tags` Nullable\(String\)/)
      assert.match(create!.query, /`weird_key` Nullable\(String\)/)
      assert.doesNotMatch(create!.query, /_geoshape/)
      assert.ok(commands.some(c => c.query.includes('RENAME TABLE') && c.query.includes('`my_dataset`')))
      assert.deepEqual(inserts[0].values, [{
        label: 'A',
        price: 1.5,
        active: true,
        created: '2024-01-01',
        updated: '2024-01-02T03:04:05Z',
        tags: '["x"]',
        weird_key: 'v'
      }])
    })

    it('should follow the next page and send the API key', async () => {
      let call = 0
      const seenHeaders: Array<Record<string, string>> = []
      fetchImpl = async (url, init) => {
        call++
        seenHeaders.push(init?.headers as Record<string, string>)
        if (call === 1) {
          return new Response(JSON.stringify({
            results: [datasetRow],
            next: 'https://datafair.example/api/v1/datasets/ds1/lines?size=10000&format=json&select=label&after=abc'
          }), { status: 200 })
        }
        return new Response(JSON.stringify({ results: [{ ...datasetRow, label: 'B' }] }), { status: 200 })
      }
      const res = await publish(
        { action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } },
        catalogDataset,
        { ...catalogConfig, dataFairApiKey: '********' },
        { ...secrets, dataFairApiKey: 'df-key' }
      )
      assert.equal(res.remoteResource?.id, 'db1/my_dataset')
      // both pages fit in one batch, so one INSERT
      assert.equal(inserts.length, 1)
      assert.deepEqual(inserts[0].values.map(v => v.label), ['A', 'B'])
      assert.equal(seenHeaders[0]['x-apiKey'], 'df-key')
      assert.equal(seenHeaders[1]['x-apiKey'], 'df-key')
    })

    it('should refuse a next link to another origin', async () => {
      fetchImpl = async () => new Response(JSON.stringify({
        results: [datasetRow],
        next: 'https://evil.example/lines?after=abc'
      }), { status: 200 })
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } }),
        /Refusing to follow a next link outside of https:\/\/datafair\.example/
      )
      assert.ok(commands.some(c => c.query.startsWith('DROP TABLE IF EXISTS `db1`.`__df_tmp_')))
    })

    it('should retry a page after a server error or a truncated body', async () => {
      const { timing } = await import('../lib/publications.ts')
      timing.retryDelay = 1
      const answers = [
        () => new Response('busy', { status: 503 }),
        () => new Response('{"results": [', { status: 200 }),
        () => new Response(JSON.stringify({ results: [datasetRow], total: 1 }), { status: 200 })
      ]
      let call = 0
      fetchImpl = async () => answers[call++]()
      await publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } })
      assert.equal(call, 3)
      assert.equal(inserts.length, 1)
    })

    it('should store a multi-valued field as a string', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [{ years: '2021; 2022' }] }), { status: 200 })
      await publish(
        { action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } },
        { ...catalogDataset, schema: [{ key: 'years', type: 'integer', separator: '; ' }] }
      )
      const create = commands.find(c => c.query.startsWith('CREATE TABLE'))!
      assert.match(create.query, /`years` Nullable\(String\)/)
      assert.deepEqual(inserts[0].values, [{ years: '2021; 2022' }])
    })

    it('should reject a dataset with metadata only', async () => {
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } }, { ...catalogDataset, isMetaOnly: true }),
        /metadata only/
      )
    })

    it('should refuse a database other than the configured one', async () => {
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'other', title: 'other' } }, catalogDataset, { ...catalogConfig, database: 'db1' }),
        /not exposed by this catalog/
      )
    })

    it('should replace an existing table atomically', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [datasetRow] }), { status: 200 })
      queryImpl = (params) => {
        if (params.query.includes('system.tables') && params.query.includes('name = {table: String}')) {
          return resultSet([{ name: params.query_params!.table }])
        }
        return defaultQuery(params)
      }
      const res = await publish({ action: 'replaceResource', remoteResource: { id: 'db1/target' } })
      assert.equal(res.remoteResource?.id, 'db1/target')
      const exchange = commands.find(c => c.query.startsWith('EXCHANGE TABLES'))
      assert.ok(exchange)
      assert.match(exchange!.query, /^EXCHANGE TABLES `db1`\.`__df_tmp_\w+` AND `db1`\.`target`$/)
      // after the exchange, the temporary name holds the replaced table
      const tempName = /`(__df_tmp_\w+)`/.exec(exchange!.query)![1]
      assert.ok(commands.some(c => c.query === `DROP TABLE IF EXISTS \`db1\`.\`${tempName}\``))
      assert.ok(!commands.some(c => c.query.startsWith('RENAME TABLE')))
      assert.ok(inserts.length === 1)
    })

    it('should fall back on a double rename when the database does not support EXCHANGE', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [datasetRow] }), { status: 200 })
      queryImpl = (params) => {
        if (params.query.includes('system.tables') && params.query.includes('name = {table: String}')) {
          return resultSet([{ name: params.query_params!.table }])
        }
        return defaultQuery(params)
      }
      commandImpl = async (params) => {
        if (params.query.startsWith('EXCHANGE')) throw Object.assign(new Error('EXCHANGE is not supported'), { code: '48' })
      }
      await publish({ action: 'replaceResource', remoteResource: { id: 'db1/target' } })
      const rename = commands.find(c => c.query.startsWith('RENAME TABLE') && c.query.includes('`target`'))
      assert.ok(rename)
      assert.match(rename!.query, /`db1`\.`target` TO `db1`\.`__df_old_/)
      assert.ok(commands.some(c => c.query.includes('DROP TABLE IF EXISTS `db1`.`__df_old_')))
    })

    it('should use a unique table name when the slug is already taken', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [] }), { status: 200 })
      queryImpl = (params) => {
        if (params.query.includes('system.tables') && params.query.includes('name = {table: String}')) {
          if (params.query_params!.table === 'my_dataset') return resultSet([{ name: 'my_dataset' }])
          return resultSet([])
        }
        return defaultQuery(params)
      }
      const res = await publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } })
      assert.equal(res.remoteResource?.id, 'db1/my_dataset_2')
    })

    it('should drop the temporary table when the copy fails', async () => {
      fetchImpl = async () => new Response(JSON.stringify({ results: [datasetRow] }), { status: 200 })
      insertImpl = async () => { throw new Error('insert failed') }
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } }),
        /insert failed/
      )
      assert.ok(commands.some(c => c.query.startsWith('DROP TABLE IF EXISTS `db1`.`__df_tmp_')))
      assert.ok(!commands.some(c => c.query.includes('RENAME TABLE')))
    })

    it('should explain how to publish a private dataset', async () => {
      fetchImpl = async () => new Response('forbidden', { status: 403 })
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } }),
        /not publicly readable/
      )
    })

    it('should reject a dataset without publishable fields', async () => {
      await assert.rejects(
        publish(
          { action: 'createResource', remoteFolder: { id: 'db1', title: 'db1' } },
          { ...catalogDataset, schema: [{ key: '_geoshape', type: 'string', 'x-calculated': true }] }
        ),
        /no fields to publish/
      )
    })

    it('should reject a missing destination database', async () => {
      queryImpl = (params) => params.query.includes('system.databases') ? resultSet([]) : defaultQuery(params)
      await assert.rejects(
        publish({ action: 'createResource', remoteFolder: { id: 'missing', title: 'missing' } }),
        /Database not found/
      )
    })
  })

  describe('deletePublication', () => {
    it('should drop the table created by the publication', async () => {
      const plugin = await getPlugin()
      await plugin.deletePublication!({
        catalogConfig,
        secrets,
        resourceId: 'db1/my_dataset',
        log: logFunctions
      })
      assert.ok(commands.some(c => c.query === 'DROP TABLE IF EXISTS `db1`.`my_dataset`'))
    })

    it('should reject a folder-only publication', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.deletePublication!({
          catalogConfig,
          secrets,
          folderId: 'db1',
          log: logFunctions
        }),
        /do not create databases/
      )
    })
  })
})
