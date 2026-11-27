import type { ClickHouseConfig } from '#types'
import type { AddressInfo } from 'node:net'

import { strict as assert } from 'node:assert'
import { execFile } from 'node:child_process'
import http from 'node:http'
import { promisify } from 'node:util'
import { describe, it, before, after } from 'node:test'
import fs from 'fs-extra'
import { createClient, type ClickHouseClient } from '@clickhouse/client'
import plugin from '../index.ts'
import { capabilities } from '../lib/capabilities.ts'
import { logFunctions } from './test-utils.ts'

/**
 * Integration tests against real ClickHouse servers (test-it/docker-compose.yml).
 * They are skipped when Docker is not available, so they never block a push on
 * a machine without Docker. The tests start the containers and stop them at the end.
 */

const exec = promisify(execFile)
const composeArgs = ['compose', '-p', 'catalog-clickhouse-test', '-f', 'test-it/docker-compose.yml']

const dockerAvailable = await exec('docker', ['info'], { timeout: 15_000 }).then(() => true, () => false)

const servers = [
  { version: '24.8', port: 31823 },
  { version: '26.8', port: 31826 }
]

const password = 's3cr3t'
const tmpDir = './test-it/test-dl-integration'

const runQueries = async (client: ClickHouseClient, queries: string[]) => {
  for (const query of queries) await client.command({ query })
}

// the default of this setting changed in 25.x, the tests compare the 24.8 output
const queryJson = async <T = any>(client: ClickHouseClient, query: string): Promise<T[]> =>
  (await client.query({ query, format: 'JSONEachRow', clickhouse_settings: { output_format_json_quote_64bit_integers: 1 } })).json<T>()

/** A minimal data-fair lines API, paginated with next links like the real one. */
const startDataFair = async (pages: Record<string, unknown>[][]) => {
  const server = http.createServer((req, res) => {
    const url = new URL(req.url!, 'http://localhost')
    const page = Number(url.searchParams.get('after') ?? 0)
    const body: Record<string, unknown> = {
      total: pages.reduce((total, p) => total + p.length, 0),
      results: pages[page] ?? []
    }
    if (page + 1 < pages.length) {
      url.searchParams.set('after', String(page + 1))
      body.next = `http://${req.headers.host}${url.pathname}?${url.searchParams}`
    }
    res.setHeader('content-type', 'application/json')
    res.end(JSON.stringify(body))
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const port = (server.address() as AddressInfo).port
  return { href: `http://127.0.0.1:${port}/data-fair/api/v1/datasets/ds1`, close: () => server.close() }
}

describe('clickhouse integration', { skip: !dockerAvailable && 'Docker is not available' }, () => {
  before(async () => {
    await exec('docker', [...composeArgs, 'up', '-d', '--wait'], { timeout: 300_000 })
    await fs.ensureDir(tmpDir)
  })

  after(async () => {
    await fs.remove(tmpDir)
    await exec('docker', [...composeArgs, 'down', '-v'], { timeout: 120_000 }).catch(err => console.error('docker compose down failed', err))
  })

  for (const { version, port } of servers) {
    describe(`ClickHouse ${version}`, () => {
      const url = `http://localhost:${port}`
      const catalogConfig: ClickHouseConfig = { url, username: 'default', password: '********' }
      const secrets = { password }
      let client: ClickHouseClient

      const getResource = (resourceId: string, config: ClickHouseConfig = catalogConfig) => plugin.getResource({
        catalogConfig: config,
        secrets,
        importConfig: {},
        resourceId,
        tmpDir,
        log: logFunctions,
        update: { metadata: true, schema: true }
      })

      before(async () => {
        client = createClient({ url, username: 'default', password })
        await runQueries(client, [
          'DROP DATABASE IF EXISTS df_it',
          'CREATE DATABASE df_it',
          `CREATE TABLE df_it.mixed (
            ID UInt64, \`Prix €\` Nullable(Decimal(10, 2)), \`n.a\` Array(String), \`_id\` String, \`日本\` String,
            \`A B\` String, a_b String, eph UInt8 EPHEMERAL, d Date, dt DateTime64(3, 'Europe/Paris'), b Bool,
            big Int128, t Tuple(String, UInt8), m Map(String, UInt8), nothing Nullable(String)
          ) ENGINE = MergeTree ORDER BY ID COMMENT 'Mixed types'`,
          `INSERT INTO df_it.mixed (ID, \`Prix €\`, \`n.a\`, \`_id\`, \`日本\`, \`A B\`, a_b, d, dt, b, big, t, m, nothing) VALUES
            (1, 1.5, ['x', 'y'], 'i', 'j', 'k "quoted", comma', 'l', '2024-01-01', '2024-07-02 03:04:05.123', true,
             170141183460469231731687303715884105727, ('a', 1), {'k': 2}, NULL)`,
          'CREATE TABLE df_it.source (n UInt32) ENGINE = MergeTree ORDER BY n',
          'CREATE MATERIALIZED VIEW df_it.mv ENGINE = MergeTree ORDER BY n AS SELECT n FROM df_it.source',
          'CREATE VIEW df_it.boom AS SELECT number AS n, throwIf(number = 900000, \'boom mid stream\') AS x FROM numbers(1000000)',
          'CREATE TABLE df_it.__df_tmp_leftover (n UInt32) ENGINE = MergeTree ORDER BY n',
          'CREATE TABLE df_it.__df_old_leftover (n UInt32) ENGINE = MergeTree ORDER BY n'
        ])
      })

      after(async () => {
        await client.command({ query: 'DROP DATABASE IF EXISTS df_it' })
        await client.command({ query: 'DROP DATABASE IF EXISTS df_it_ordinary' }).catch(() => {})
        await client.close()
      })

      describe('prepare', () => {
        it('should accept valid credentials and an existing database', async () => {
          const res = await plugin.prepare({ catalogConfig: { url, password, database: 'df_it' }, secrets: {}, capabilities })
          assert.equal((res.catalogConfig as ClickHouseConfig).password, '********')
          assert.equal(res.secrets?.password, password)
        })

        it('should explain a wrong password', async () => {
          await assert.rejects(
            plugin.prepare({ catalogConfig: { url, password: 'wrong' }, secrets: {}, capabilities }),
            /Connection test failed: .*(Authentication failed|password is incorrect)/
          )
        })

        it('should refuse a private address that is not allowed', async () => {
          const allowed = process.env.SSRF_PUBLIC_IPS
          delete process.env.SSRF_PUBLIC_IPS
          try {
            await assert.rejects(
              plugin.prepare({ catalogConfig: { url, password }, secrets: {}, capabilities }),
              /Connection test failed: ClickHouse connection failed for localhost:\d+: connection to localhost .* refused, it is not a public address/
            )
          } finally {
            process.env.SSRF_PUBLIC_IPS = allowed
          }
        })
      })

      describe('list', () => {
        it('should list the databases without the system ones', async () => {
          const res = await plugin.list({ catalogConfig, secrets, params: {} })
          const ids = res.results.map(r => r.id)
          assert.ok(ids.includes('df_it'))
          assert.ok(!ids.some(id => ['system', 'information_schema', 'INFORMATION_SCHEMA'].includes(id)))
        })

        it('should list tables, views and materialized views, without the technical tables', async () => {
          const res = await plugin.list({ catalogConfig, secrets, params: { currentFolderId: 'df_it' } })
          assert.deepEqual(res.results.map(r => r.id).sort(), ['df_it/boom', 'df_it/mixed', 'df_it/mv', 'df_it/source'])
          const mixed = res.results.find(r => r.id === 'df_it/mixed') as any
          assert.equal(mixed.description, 'Mixed types')
          assert.match(mixed.updatedAt, /^\d{4}-\d{2}-\d{2}T/)
        })
      })

      describe('getResource', () => {
        it('should export the table with the keys data-fair expects', async () => {
          const res = await getResource('df_it/mixed')
          const lines = (await fs.readFile(res.filePath, 'utf-8')).trim().split('\n')
          assert.equal(lines.length, 2)
          assert.equal(lines[0], 'ID,Prix €,n.a,id_2,column_5,A B,a_b_2,d,dt,b,big,t,m,nothing')
          assert.equal(lines[1], '1,1.5,"[""x"",""y""]",i,j,"k ""quoted"", comma",l,2024-01-01,2024-07-02T01:04:05.123Z,true,170141183460469231731687303715884105727,"[""a"",1]","{""k"":2}",')
          assert.deepEqual(res.schema?.map((f: any) => f.key), ['id', 'prix_euro', 'na', 'id_2', 'column_5', 'a_b', 'a_b_2', 'd', 'dt', 'b', 'big', 't', 'm', 'nothing'])
          assert.deepEqual(res.schema?.map((f: any) => f.type), ['integer', 'number', 'string', 'string', 'string', 'string', 'string', 'string', 'string', 'boolean', 'string', 'string', 'string', 'string'])
          assert.deepEqual(res.schema?.map((f: any) => f.format).filter(Boolean), ['date', 'date-time'])
        })

        it('should fail when the query fails in the middle of the export', async () => {
          await assert.rejects(
            getResource('df_it/boom'),
            /(ClickHouse failed while exporting df_it\.boom: .*boom mid stream)|(ClickHouse closed the connection while exporting df_it\.boom)/
          )
        })

        it('should export a materialized view', async () => {
          await client.command({ query: 'INSERT INTO df_it.source VALUES (1), (2)' })
          const res = await getResource('df_it/mv')
          assert.equal((await fs.readFile(res.filePath, 'utf-8')).trim(), 'n\n1\n2')
        })

        it('should refuse a database other than the configured one', async () => {
          await assert.rejects(getResource('system/tables', { ...catalogConfig, database: 'df_it' }), /not exposed by this catalog/)
        })
      })

      describe('publication', () => {
        const fields = [
          { key: 'label', type: 'string' },
          { key: 'count', type: 'integer' },
          { key: 'price', type: 'number' },
          { key: 'active', type: 'boolean' },
          { key: 'day', type: 'string', format: 'date' },
          { key: 'at', type: 'string', format: 'date-time' },
          { key: 'years', type: 'integer', separator: '; ' },
          { key: 'Clé accentuée', type: 'string' },
          { key: '_geopoint', type: 'string', 'x-calculated': true }
        ]
        const line = (i: number) => ({
          label: `line ${i}`,
          count: i,
          price: i + 0.5,
          active: i % 2 === 0,
          day: '2024-02-29',
          at: '2024-07-02T03:04:05.123+02:00',
          years: '2021; 2022',
          'Clé accentuée': i === 0 ? '' : 'é',
          _geopoint: '1,2'
        })
        const dataset = (href: string) => ({ id: 'ds1', slug: 'my-dataset', title: 'My dataset', href, schema: fields })
        const publish = (href: string, publication: any) => plugin.publishDataset({
          catalogConfig,
          secrets,
          dataset: dataset(href),
          publication,
          log: logFunctions
        })
        const technicalTables = (database: string) => queryJson(client, `SELECT name FROM system.tables WHERE database = '${database}' AND startsWith(name, '__df_') AND name NOT LIKE '%leftover'`)

        it('should create, replace and delete a table', async () => {
          const first = await startDataFair([[line(0), line(1)], [line(2)]])
          let remoteResource: { id: string, title: string } | undefined
          try {
            const created = await publish(first.href, { action: 'createResource', remoteFolder: { id: 'df_it', title: 'df_it' } })
            remoteResource = created.remoteResource as { id: string, title: string }
            assert.deepEqual(remoteResource, { id: 'df_it/my_dataset', title: 'my_dataset' })
          } finally {
            first.close()
          }

          const columns = await queryJson(client, "SELECT name, type FROM system.columns WHERE database = 'df_it' AND table = 'my_dataset' ORDER BY position")
          assert.deepEqual(columns.map(c => `${c.name} ${c.type}`), [
            'label Nullable(String)',
            'count Nullable(Int64)',
            'price Nullable(Float64)',
            'active Nullable(Bool)',
            'day Nullable(Date32)',
            "at Nullable(DateTime64(3, 'UTC'))",
            'years Nullable(String)',
            'Cle_accentuee Nullable(String)'
          ])
          const rows = await queryJson(client, 'SELECT * FROM df_it.my_dataset ORDER BY count')
          assert.equal(rows.length, 3)
          assert.deepEqual(rows[0], {
            label: 'line 0',
            count: '0',
            price: 0.5,
            active: true,
            day: '2024-02-29',
            at: '2024-07-02 01:04:05.123',
            years: '2021; 2022',
            Cle_accentuee: ''
          })

          // a second creation gets a free name
          const again = await startDataFair([[line(0)]])
          try {
            const created = await publish(again.href, { action: 'createResource', remoteFolder: { id: 'df_it', title: 'df_it' } })
            assert.equal(created.remoteResource?.id, 'df_it/my_dataset_2')
          } finally {
            again.close()
          }

          const replacement = await startDataFair([[line(10)]])
          try {
            const replaced = await publish(replacement.href, { action: 'replaceResource', remoteResource })
            assert.deepEqual(replaced.remoteResource, remoteResource)
          } finally {
            replacement.close()
          }
          const replacedRows = await queryJson(client, 'SELECT label FROM df_it.my_dataset')
          assert.deepEqual(replacedRows, [{ label: 'line 10' }])
          assert.deepEqual(await technicalTables('df_it'), [])

          await plugin.deletePublication({ catalogConfig, secrets, resourceId: remoteResource!.id, log: logFunctions })
          assert.deepEqual(await queryJson(client, "SELECT name FROM system.tables WHERE database = 'df_it' AND name = 'my_dataset'"), [])
        })

        it('should keep the previous table when the copy fails', async () => {
          await runQueries(client, [
            'CREATE TABLE df_it.kept (label Nullable(String)) ENGINE = MergeTree ORDER BY tuple()',
            "INSERT INTO df_it.kept VALUES ('previous')"
          ])
          // an integer that ClickHouse cannot parse makes the INSERT fail
          const broken = await startDataFair([[{ ...line(0), count: 'not a number' }]])
          try {
            await assert.rejects(publish(broken.href, { action: 'replaceResource', remoteResource: { id: 'df_it/kept', title: 'kept' } }))
          } finally {
            broken.close()
          }
          assert.deepEqual(await queryJson(client, 'SELECT label FROM df_it.kept'), [{ label: 'previous' }])
          assert.deepEqual(await technicalTables('df_it'), [])
        })

        it('should replace a table in a database without EXCHANGE support', async () => {
          await client.command({
            query: 'CREATE DATABASE df_it_ordinary ENGINE = Ordinary',
            clickhouse_settings: { allow_deprecated_database_ordinary: 1 }
          })
          await runQueries(client, [
            'CREATE TABLE df_it_ordinary.target (label Nullable(String)) ENGINE = MergeTree ORDER BY tuple()',
            "INSERT INTO df_it_ordinary.target VALUES ('previous')"
          ])
          const replacement = await startDataFair([[line(1)]])
          try {
            await publish(replacement.href, { action: 'replaceResource', remoteResource: { id: 'df_it_ordinary/target', title: 'target' } })
          } finally {
            replacement.close()
          }
          assert.deepEqual(await queryJson(client, 'SELECT label FROM df_it_ordinary.target'), [{ label: 'line 1' }])
          assert.deepEqual(await technicalTables('df_it_ordinary'), [])
        })
      })
    })
  }
})
