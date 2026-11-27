import type { ClickHouseClient } from '@clickhouse/client'
import type { ClickHouseConfig } from '#types'
import type {
  CatalogPlugin,
  DeletePublicationContext,
  Publication,
  PublishDatasetContext
} from '@data-fair/types-catalogs'
import type { ClickHouseCapabilities } from './capabilities.ts'
import { queryRows, withClickHouseClient } from './connection.ts'
import { quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type?: string, format?: string, 'x-calculated'?: boolean }
type DataFairDataset = {
  id: string
  slug?: string
  title: string
  href?: string
  schema?: DataFairField[]
  isMetaOnly?: boolean
}
type LinesPage = { results?: Record<string, unknown>[], next?: string, total?: number }
type Column = { source: string, key: string, type: string, isString: boolean }

const MASK = '********'
const PAGE_SIZE = 10_000
const LOG_EVERY = 100_000

const dataFairApiKey = (catalogConfig: ClickHouseConfig, secrets: Record<string, string>): string | undefined => {
  if (catalogConfig.dataFairApiKey === MASK) return secrets.dataFairApiKey
  return catalogConfig.dataFairApiKey || undefined
}

/**
 * A dataset field key must become a valid ClickHouse column name. Dots are
 * avoided on purpose: ClickHouse interprets them as nested columns.
 */
const sanitizeKey = (key: string, used: Set<string>): string => {
  const base = key
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-zA-Z0-9_]/g, '_')
    .replace(/^([0-9])/, '_$1')
    .replace(/_+/g, '_')
    .replace(/^_+|_+$/g, '')
    .slice(0, 120) || 'field'
  let candidate = base
  let i = 2
  while (used.has(candidate)) candidate = `${base}_${i++}`
  used.add(candidate)
  return candidate
}

const clickHouseColumnType = (field: DataFairField): string => {
  if (field.format === 'date') return 'Nullable(Date32)'
  if (field.format === 'date-time') return 'Nullable(DateTime64(3))'
  if (field.type === 'integer') return 'Nullable(Int64)'
  if (field.type === 'number') return 'Nullable(Float64)'
  if (field.type === 'boolean') return 'Nullable(Bool)'
  return 'Nullable(String)'
}

const buildColumns = (fields: DataFairField[]): Column[] => {
  const used = new Set<string>()
  return fields.map(field => {
    const type = clickHouseColumnType(field)
    return { source: field.key, key: sanitizeKey(field.key, used), type, isString: type === 'Nullable(String)' }
  })
}

const tableNameFromDataset = (dataset: DataFairDataset): string => {
  const source = dataset.slug || dataset.title || dataset.id
  const name = source
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9_]+/g, '_')
    .replace(/^([0-9])/, '_$1')
    .replace(/_+/g, '_')
    .replace(/^_+|_+$/g, '')
    .slice(0, 120)
  return name || 'dataset'
}

const datasetLinesUrl = (dataset: DataFairDataset, fields: DataFairField[]): string => {
  if (!dataset.href) throw new Error(`Dataset ${dataset.id} has no API URL`)
  const url = new URL(`${dataset.href.replace(/\/+$/, '')}/lines`)
  url.searchParams.set('size', String(PAGE_SIZE))
  url.searchParams.set('format', 'json')
  url.searchParams.set('select', fields.map(field => field.key).join(','))
  return url.href
}

const fetchLines = async (catalogConfig: ClickHouseConfig, secrets: Record<string, string>, url: string): Promise<LinesPage> => {
  const headers: Record<string, string> = { accept: 'application/json' }
  const apiKey = dataFairApiKey(catalogConfig, secrets)
  if (apiKey) headers['x-apiKey'] = apiKey

  let response: Response
  try {
    response = await fetch(url, { headers, signal: AbortSignal.timeout(300_000) })
  } catch (err) {
    throw new Error(`Failed to read the dataset from Data Fair: ${(err as Error).message}`, { cause: err })
  }
  if (!response.ok) {
    const body = await response.text().catch(() => '')
    const hint = response.status === 401 || response.status === 403
      ? ' The dataset is not publicly readable: set a Data Fair API key in the catalog configuration to publish private datasets.'
      : ''
    throw new Error(`Data Fair returned HTTP ${response.status} for ${url}: ${body.slice(0, 500)}${hint}`)
  }
  try {
    return await response.json() as LinesPage
  } catch (err) {
    throw new Error(`Invalid JSON response from Data Fair for ${url}`, { cause: err })
  }
}

const databaseExists = async (client: ClickHouseClient, database: string): Promise<boolean> => {
  const rows = await queryRows<{ name: string }>(client,
    'SELECT name FROM system.databases WHERE name = {database: String}',
    { database }
  )
  return rows.length > 0
}

const tableExists = async (client: ClickHouseClient, database: string, table: string): Promise<boolean> => {
  const rows = await queryRows<{ name: string }>(client,
    'SELECT name FROM system.tables WHERE database = {database: String} AND name = {table: String}',
    { database, table }
  )
  return rows.length > 0
}

const uniqueTableName = async (client: ClickHouseClient, database: string, base: string): Promise<string> => {
  let name = base
  for (let i = 2; await tableExists(client, database, name); i++) {
    if (i > 1000) throw new Error(`Could not find a free table name in ${database}`)
    name = `${base}_${i}`
  }
  return name
}

const tempTableName = () => `__df_tmp_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`

const createTable = async (client: ClickHouseClient, database: string, table: string, columns: Column[]) => {
  const ddl = columns.map(column => `${quoteIdentifier(column.key)} ${column.type}`).join(', ')
  await client.command({
    query: `CREATE TABLE ${quoteIdentifier(database)}.${quoteIdentifier(table)} (${ddl}) ENGINE = MergeTree ORDER BY tuple()`
  })
}

const insertRows = async (
  client: ClickHouseClient,
  database: string,
  table: string,
  columns: Column[],
  rows: Record<string, unknown>[]
) => {
  if (rows.length === 0) return
  const values = rows.map(row => {
    const value: Record<string, string | number | boolean | null> = {}
    for (const column of columns) {
      const cell = row[column.source]
      if (cell === null || cell === undefined) {
        value[column.key] = null
      } else if (cell === '' && !column.isString) {
        // Data Fair may serialize an empty date or number as an empty string.
        value[column.key] = null
      } else if (typeof cell === 'object') {
        value[column.key] = JSON.stringify(cell)
      } else if (column.isString) {
        value[column.key] = String(cell)
      } else {
        value[column.key] = cell as string | number | boolean
      }
    }
    return value
  })
  await client.insert({
    table: `${quoteIdentifier(database)}.${quoteIdentifier(table)}`,
    values,
    format: 'JSONEachRow',
    clickhouse_settings: { date_time_input_format: 'best_effort' }
  })
}

/**
 * Page through the Data Fair lines API and insert each page in the temporary
 * table. A failure at any point leaves the previous table untouched.
 */
const copyDataset = async (
  client: ClickHouseClient,
  catalogConfig: ClickHouseConfig,
  secrets: Record<string, string>,
  url: string,
  columns: Column[],
  database: string,
  tempTable: string,
  log: { info: (msg: string) => Promise<void> }
): Promise<number> => {
  let next: string | undefined = url
  let total = 0
  let lastLogged = 0
  while (next) {
    const page = await fetchLines(catalogConfig, secrets, next)
    if (!Array.isArray(page.results)) throw new Error(`Unexpected Data Fair lines response for ${next}`)
    await insertRows(client, database, tempTable, columns, page.results)
    total += page.results.length
    if (total - lastLogged >= LOG_EVERY) {
      await log.info(`Copied ${total} rows from Data Fair`)
      lastLogged = total
    }
    next = page.next ? new URL(page.next, next).href : undefined
  }
  return total
}

const finalizeTable = async (
  client: ClickHouseClient,
  database: string,
  temp: string,
  table: string,
  replace: boolean,
  log: { warning: (msg: string) => Promise<void> }
) => {
  const exists = await tableExists(client, database, table)
  if (!exists) {
    await client.command({
      query: `RENAME TABLE ${quoteIdentifier(database)}.${quoteIdentifier(temp)} TO ${quoteIdentifier(database)}.${quoteIdentifier(table)}`
    })
    return
  }
  if (!replace) throw new Error(`Table already exists: ${database}.${table}`)

  const backup = `__df_old_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`
  await client.command({
    query: `RENAME TABLE ${quoteIdentifier(database)}.${quoteIdentifier(table)} TO ${quoteIdentifier(database)}.${quoteIdentifier(backup)}, ${quoteIdentifier(database)}.${quoteIdentifier(temp)} TO ${quoteIdentifier(database)}.${quoteIdentifier(table)}`
  })
  try {
    await client.command({ query: `DROP TABLE IF EXISTS ${quoteIdentifier(database)}.${quoteIdentifier(backup)}` })
  } catch (err) {
    await log.warning(`Could not drop the replaced table ${database}.${backup}: ${(err as Error).message}`)
  }
}

/**
 * Publish a Data Fair dataset as a ClickHouse table.
 *
 * - createResource: create a new table in the selected database, with a name
 *   derived from the dataset slug
 * - replaceResource: replace the selected table
 *
 * Rows are read from the Data Fair lines API. The dataset is copied into a
 * temporary MergeTree table and renamed into place only when every page has
 * been inserted, so a failed publication never truncates the previous table.
 */
export const publishDataset = async (context: PublishDatasetContext<ClickHouseConfig, ClickHouseCapabilities>): ReturnType<CatalogPlugin['publishDataset']> => {
  const { catalogConfig, secrets, dataset, publication, log } = context
  const dataFairDataset = dataset as DataFairDataset
  const fields = (dataFairDataset.schema ?? []).filter(field => field.key && !field['x-calculated'])
  if (fields.length === 0) throw new Error('The dataset has no fields to publish')
  const columns = buildColumns(fields)

  const replace = publication.action === 'replaceResource'
  let database: string
  let table: string
  if (replace) {
    if (!publication.remoteResource?.id) throw new Error('No remote resource to replace')
    ;[database, table] = resourceParts(publication.remoteResource.id)
  } else if (publication.action === 'createResource') {
    database = publication.remoteFolder?.id ?? ''
    if (!database) throw new Error('No destination database selected')
    table = tableNameFromDataset(dataFairDataset)
  } else {
    throw new Error(`Unsupported publication action: ${publication.action}`)
  }

  const url = datasetLinesUrl(dataFairDataset, fields)
  await log.step(`Publishing ${dataFairDataset.title} to ClickHouse`)

  return await withClickHouseClient(catalogConfig, secrets, async (client) => {
    if (!await databaseExists(client, database)) throw new Error(`Database not found: ${database}`)
    if (!replace) table = await uniqueTableName(client, database, table)

    const temp = tempTableName()
    let tempCreated = false
    let finalized = false
    try {
      await createTable(client, database, temp, columns)
      tempCreated = true
      const rowCount = await copyDataset(client, catalogConfig, secrets, url, columns, database, temp, log)
      await finalizeTable(client, database, temp, table, replace, log)
      finalized = true
      await log.info(`Published ${rowCount} rows to ${database}.${table}`)
    } finally {
      if (tempCreated && !finalized) {
        await client.command({
          query: `DROP TABLE IF EXISTS ${quoteIdentifier(database)}.${quoteIdentifier(temp)}`
        }).catch((err) => console.error(`Could not drop the temporary table ${database}.${temp}`, err))
      }
    }

    return {
      ...publication,
      remoteResource: { id: `${database}/${table}`, title: table }
    } satisfies Publication
  }, { timeout: 0 })
}

/** Drop the table created by a publication. */
export const deletePublication = async ({ catalogConfig, secrets, folderId, resourceId }: DeletePublicationContext<ClickHouseConfig>): ReturnType<CatalogPlugin['deletePublication']> => {
  if (!resourceId) {
    if (folderId) throw new Error('ClickHouse publications do not create databases')
    throw new Error('No remote resource to delete')
  }
  const [database, table] = resourceParts(resourceId)
  await withClickHouseClient(catalogConfig, secrets, async (client) => {
    await client.command({
      query: `DROP TABLE IF EXISTS ${quoteIdentifier(database)}.${quoteIdentifier(table)}`
    })
  })
}
