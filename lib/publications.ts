import type { ClickHouseClient } from '@clickhouse/client'
import type { ClickHouseConfig } from '#types'
import type {
  CatalogPlugin,
  DeletePublicationContext,
  LogFunctions,
  Publication,
  PublishDatasetContext
} from '@data-fair/types-catalogs'
import type { ClickHouseCapabilities } from './capabilities.ts'
import { assertDatabaseAllowed, queryRows, withClickHouseClient } from './connection.ts'
import { MASK, OLD_TABLE_PREFIX, TEMP_TABLE_PREFIX, qualifiedName, quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type?: string, format?: string, separator?: string, 'x-calculated'?: boolean }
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
type InsertValue = Record<string, string | number | boolean | null>

// data-fair accepts up to 10 000 lines per page, but a page of wide lines can weigh
// tens of MB: smaller pages are cheaper to retry
const PAGE_SIZE = 5_000
const PAGE_TIMEOUT = 300_000
const PAGE_ATTEMPTS = 4
// one INSERT per batch: ClickHouse writes one part per INSERT, it prefers few large ones
const BATCH_MAX_ROWS = 100_000
const BATCH_MAX_BYTES = 16 * 1024 * 1024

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

/**
 * Date-times are stored as UTC instants, data-fair gives them with their offset.
 * A multi-valued field (with a separator) is read as the joined string ("2021; 2022").
 */
const clickHouseColumnType = (field: DataFairField): string => {
  if (field.separator) return 'Nullable(String)'
  if (field.format === 'date') return 'Nullable(Date32)'
  if (field.format === 'date-time') return "Nullable(DateTime64(3, 'UTC'))"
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

const datasetLinesUrl = (dataset: DataFairDataset, fields: DataFairField[]): URL => {
  if (!dataset.href) throw new Error(`Dataset ${dataset.id} has no API URL`)
  const url = new URL(`${dataset.href.replace(/\/+$/, '')}/lines`)
  url.searchParams.set('size', String(PAGE_SIZE))
  url.searchParams.set('format', 'json')
  url.searchParams.set('select', fields.map(field => field.key).join(','))
  return url
}

class HttpStatusError extends Error {
  status: number
  constructor (message: string, status: number) {
    super(message)
    this.status = status
  }
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** Delays of the publication, shortened by the tests. */
export const timing = { retryDelay: 2_000 }

const fetchLinesOnce = async (apiKey: string | undefined, url: string): Promise<{ page: LinesPage, bytes: number }> => {
  const headers: Record<string, string> = { accept: 'application/json' }
  if (apiKey) headers['x-apiKey'] = apiKey
  // a redirection could send the API key to another host
  const response = await fetch(url, { headers, redirect: apiKey ? 'error' : 'follow', signal: AbortSignal.timeout(PAGE_TIMEOUT) })
  if (!response.ok) {
    const body = await response.text().catch(() => '')
    const hint = response.status === 401 || response.status === 403
      ? ' The dataset is not publicly readable: set a Data Fair API key in the catalog configuration to publish private datasets.'
      : ''
    throw new HttpStatusError(`Data Fair returned HTTP ${response.status} for ${url}: ${body.slice(0, 500)}${hint}`, response.status)
  }
  const text = await response.text()
  try {
    return { page: JSON.parse(text) as LinesPage, bytes: text.length }
  } catch (err) {
    // a connection cut in the middle of the body can still end as a "complete" response
    throw new Error(`Invalid or truncated JSON response from Data Fair for ${url} (${text.length} characters)`, { cause: err })
  }
}

/**
 * Read one page of lines. Network errors, timeouts, truncated bodies, 429 and
 * 5xx answers are retried: a next link of the lines API reads the same page again.
 */
const fetchLines = async (apiKey: string | undefined, url: string, log: LogFunctions): Promise<{ page: LinesPage, bytes: number }> => {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fetchLinesOnce(apiKey, url)
    } catch (err: any) {
      const retryable = !(err instanceof HttpStatusError) || err.status === 429 || err.status >= 500
      if (!retryable || attempt >= PAGE_ATTEMPTS) {
        if (err instanceof HttpStatusError || err.message?.startsWith('Invalid or truncated')) throw err
        throw new Error(`Failed to read the dataset from Data Fair: ${err.message}`, { cause: err })
      }
      await log.warning(`Reading a page of the dataset failed (attempt ${attempt}/${PAGE_ATTEMPTS}), retrying: ${err.message}`)
      await sleep(timing.retryDelay * attempt)
    }
  }
}

/** Convert a data-fair line into the JSONEachRow value of the table. */
const toInsertValue = (row: Record<string, unknown>, columns: Column[]): InsertValue => {
  const value: InsertValue = {}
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
}

/**
 * Page through the Data Fair lines API. The API key is only sent to the origin
 * of the dataset, and the next links must stay on it.
 */
async function * datasetPages (
  apiKey: string | undefined,
  firstUrl: URL,
  log: LogFunctions
): AsyncGenerator<{ page: LinesPage, bytes: number }> {
  let next: string | undefined = firstUrl.href
  while (next) {
    const { page, bytes } = await fetchLines(apiKey, next, log)
    if (!Array.isArray(page.results)) throw new Error(`Unexpected Data Fair lines response for ${next}`)
    yield { page, bytes }
    if (!page.next || page.results.length === 0) break
    const nextUrl: URL = new URL(page.next, next)
    if (nextUrl.origin !== firstUrl.origin) throw new Error(`Refusing to follow a next link outside of ${firstUrl.origin}: ${nextUrl.origin}`)
    next = nextUrl.href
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

const randomSuffix = () => `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`

const createTable = async (client: ClickHouseClient, database: string, table: string, columns: Column[]) => {
  const ddl = columns.map(column => `${quoteIdentifier(column.key)} ${column.type}`).join(', ')
  await client.command({
    query: `CREATE TABLE ${qualifiedName(database, table)} (${ddl}) ENGINE = MergeTree ORDER BY tuple()`
  })
}

const insertBatch = async (client: ClickHouseClient, database: string, table: string, values: InsertValue[]) => {
  await client.insert({
    table: qualifiedName(database, table),
    values,
    format: 'JSONEachRow',
    clickhouse_settings: { date_time_input_format: 'best_effort' }
  })
}

/**
 * Copy the dataset into the temporary table, in batches of pages.
 *
 * Each batch is a complete INSERT request: a single INSERT streamed while the
 * pages are read would stay silent while data-fair answers a slow page, and
 * ClickHouse closes a silent connection after its receive timeout (30 s).
 * The next pages are read while the previous batch is inserted.
 */
const copyDataset = async (
  client: ClickHouseClient,
  apiKey: string | undefined,
  url: URL,
  columns: Column[],
  database: string,
  tempTable: string,
  log: LogFunctions
): Promise<number> => {
  let copied = 0
  let read = 0
  let total: number | undefined
  let batch: InsertValue[] = []
  let batchBytes = 0
  let inserting: Promise<void> = Promise.resolve()
  let insertError: unknown

  const flush = async () => {
    await inserting
    if (insertError) throw insertError
    if (batch.length === 0) return
    const values = batch
    batch = []
    batchBytes = 0
    inserting = insertBatch(client, database, tempTable, values)
      .then(async () => {
        copied += values.length
        if (total !== undefined) await log.progress('copy', copied, total)
      })
      .catch((err) => { insertError = err })
  }

  for await (const { page, bytes } of datasetPages(apiKey, url, log)) {
    if (total === undefined) {
      total = page.total ?? 0
      await log.task('copy', 'Copying the dataset lines', total)
    }
    for (const row of page.results!) batch.push(toInsertValue(row, columns))
    read += page.results!.length
    batchBytes += bytes
    if (batch.length >= BATCH_MAX_ROWS || batchBytes >= BATCH_MAX_BYTES) await flush()
  }
  await flush()
  await inserting
  if (insertError) throw insertError
  if (copied !== read) throw new Error(`Only ${copied} of ${read} lines were inserted`)
  return copied
}

/**
 * Swap the copied table into place.
 * EXCHANGE TABLES is atomic (Atomic and Replicated databases, the default ones,
 * and ClickHouse Cloud). The other database engines fall back on a RENAME of
 * both tables, which leaves a short window without the table.
 */
const finalizeTable = async (
  client: ClickHouseClient,
  database: string,
  temp: string,
  table: string,
  replace: boolean,
  log: LogFunctions
) => {
  if (!await tableExists(client, database, table)) {
    await client.command({ query: `RENAME TABLE ${qualifiedName(database, temp)} TO ${qualifiedName(database, table)}` })
    return
  }
  if (!replace) throw new Error(`Table already exists: ${database}.${table}`)

  // after the swap, the temporary name holds the replaced table
  let old = temp
  try {
    await client.command({ query: `EXCHANGE TABLES ${qualifiedName(database, temp)} AND ${qualifiedName(database, table)}` })
  } catch (err: any) {
    // NOT_IMPLEMENTED: the database engine does not support EXCHANGE
    if (err?.code !== '48') throw err
    old = `${OLD_TABLE_PREFIX}${randomSuffix()}`
    await client.command({
      query: `RENAME TABLE ${qualifiedName(database, table)} TO ${qualifiedName(database, old)}, ${qualifiedName(database, temp)} TO ${qualifiedName(database, table)}`
    })
  }
  try {
    await client.command({ query: `DROP TABLE IF EXISTS ${qualifiedName(database, old)}` })
  } catch (err) {
    await log.warning(`Could not drop the replaced table ${database}.${old}: ${(err as Error).message}`)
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
 * temporary MergeTree table and swapped into place only when every page has
 * been inserted, so a failed publication never truncates the previous table.
 */
export const publishDataset = async (context: PublishDatasetContext<ClickHouseConfig, ClickHouseCapabilities>): ReturnType<CatalogPlugin['publishDataset']> => {
  const { catalogConfig, secrets, dataset, publication, log } = context
  const dataFairDataset = dataset as DataFairDataset
  if (dataFairDataset.isMetaOnly) throw new Error('The dataset has metadata only, it has no data to publish')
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
  assertDatabaseAllowed(catalogConfig, database)

  const url = datasetLinesUrl(dataFairDataset, fields)
  await log.step(`Publishing ${dataFairDataset.title} to ClickHouse`)

  return await withClickHouseClient(catalogConfig, secrets, async (client) => {
    if (!await databaseExists(client, database)) throw new Error(`Database not found: ${database}`)
    if (!replace) table = await uniqueTableName(client, database, table)

    const temp = `${TEMP_TABLE_PREFIX}${randomSuffix()}`
    let tempCreated = false
    let finalized = false
    try {
      await createTable(client, database, temp, columns)
      tempCreated = true
      const rowCount = await copyDataset(client, dataFairApiKey(catalogConfig, secrets), url, columns, database, temp, log)
      await finalizeTable(client, database, temp, table, replace, log)
      finalized = true
      await log.info(`Published ${rowCount} rows to ${database}.${table}`)
    } finally {
      if (tempCreated && !finalized) {
        await client.command({ query: `DROP TABLE IF EXISTS ${qualifiedName(database, temp)}` })
          .catch((err) => log.warning(`Could not drop the temporary table ${database}.${temp}: ${err.message}`))
      }
    }

    return {
      ...publication,
      remoteResource: { id: `${database}/${table}`, title: table }
    } satisfies Publication
  }, { timeout: 0 })
}

/**
 * Drop the table of the publication. After its first run, a publication always
 * targets its table (the catalogs service turns createResource into
 * replaceResource), so deleting it drops the table, also a table that existed
 * before and was replaced by the publication.
 */
export const deletePublication = async ({ catalogConfig, secrets, folderId, resourceId, log }: DeletePublicationContext<ClickHouseConfig>): ReturnType<CatalogPlugin['deletePublication']> => {
  if (!resourceId) {
    if (folderId) throw new Error('ClickHouse publications do not create databases')
    throw new Error('No remote resource to delete')
  }
  const [database, table] = resourceParts(resourceId)
  assertDatabaseAllowed(catalogConfig, database)
  await withClickHouseClient(catalogConfig, secrets, async (client) => {
    await client.command({ query: `DROP TABLE IF EXISTS ${qualifiedName(database, table)}` })
  })
  await log.info(`Dropped the table ${database}.${table}`)
}
