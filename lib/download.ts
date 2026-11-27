import fs from 'node:fs'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { stringify } from 'csv-stringify'
import type { ClickHouseConfig } from '#types'
import type { CatalogPlugin, GetResourceContext, Resource } from '@data-fair/types-catalogs'
import { queryRows, withClickHouseClient } from './connection.ts'
import { csvFileName, quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type: string, format?: string, 'x-originalName': string }
type ColumnRow = { name: string, type: string }
type NormalizedRow = Record<string, string | number | boolean | null>

/** Remove the wrappers that do not change the value domain. */
const unwrapType = (type: string): string => {
  let base = type
  while (true) {
    const match = /^(Nullable|LowCardinality)\((.*)\)$/.exec(base)
    if (!match) return base
    base = match[2]
  }
}

/**
 * Map ClickHouse columns to data-fair schema fields, so the imported dataset
 * keeps accurate types instead of relying on CSV value sniffing.
 */
export const clickHouseTypeToSchema = (type: string): Pick<DataFairField, 'type' | 'format'> => {
  const base = unwrapType(type)
  if (/^U?Int(8|16|32|64|128|256)$/.test(base)) return { type: 'integer' }
  if (/^(Float32|Float64)$/.test(base) || /^Decimal/.test(base)) return { type: 'number' }
  if (base === 'Bool' || base === 'Boolean') return { type: 'boolean' }
  if (/^Date(32)?$/.test(base)) return { type: 'string', format: 'date' }
  if (/^DateTime(64)?(\(.*\))?$/.test(base)) return { type: 'string', format: 'date-time' }
  return { type: 'string' }
}

/**
 * JSONEachRow gives nulls, booleans and strings that csv-stringify can write
 * directly. Arrays, maps and tuples become JSON strings.
 */
const normalizeValue = (value: unknown): string | number | boolean | null => {
  if (value === null || value === undefined) return null
  if (typeof value === 'object') return JSON.stringify(value)
  return value as string | number | boolean
}

/**
 * Export a table (or view) to a CSV file and return the data-fair resource.
 * Rows are streamed from ClickHouse to the file to avoid buffering large tables.
 *
 * The export uses JSONEachRow rather than the native CSV format: ClickHouse
 * CSV splits Tuple columns into several columns, writes NULL as \N and does
 * not guarantee ISO date-times, and a server error mid-stream can leave a
 * silently truncated CSV. JSONEachRow preserves one value per column, keeps
 * nulls, and makes a mid-stream error fail the JSON parsing.
 */
export const getResource = async (context: GetResourceContext<ClickHouseConfig>): ReturnType<CatalogPlugin['getResource']> => {
  const { catalogConfig, secrets, resourceId, tmpDir, update, log } = context
  const [database, table] = resourceParts(resourceId)
  const filePath = `${tmpDir}/${csvFileName(table)}`

  let columns: ColumnRow[] = []
  let rowCount = 0

  await withClickHouseClient(catalogConfig, secrets, async (client) => {
    columns = await queryRows<ColumnRow>(client, `
      SELECT name, type
      FROM system.columns
      WHERE database = {database: String} AND table = {table: String}
      ORDER BY position
    `, { database, table })
    if (columns.length === 0) throw new Error(`Table has no columns: ${database}.${table}`)

    const select = columns.map(column => quoteIdentifier(column.name)).join(', ')
    const result = await client.query({
      query: `SELECT ${select} FROM ${quoteIdentifier(database)}.${quoteIdentifier(table)}`,
      format: 'JSONEachRow',
      clickhouse_settings: {
        date_time_output_format: 'iso',
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_decimals: 1
      }
    })

    const rows = Readable.from((async function * () {
      for await (const chunk of result.stream()) {
        for (const row of chunk) {
          const parsed = row.json() as Record<string, unknown>
          const normalized: NormalizedRow = {}
          for (const column of columns) {
            normalized[column.name] = normalizeValue(parsed[column.name])
          }
          rowCount++
          yield normalized
        }
      }
    })())

    const csv = stringify({
      header: true,
      columns: columns.map(column => column.name),
      cast: { boolean: (value: boolean) => value ? 'true' : 'false' }
    })
    await pipeline(rows, csv, fs.createWriteStream(filePath))
  }, { timeout: 0 })

  await log.info(`Downloaded ${rowCount} rows from ${database}.${table}`)

  const resource: Resource = {
    id: resourceId,
    title: table,
    format: 'csv',
    filePath,
    ...(update.schema
      ? { schema: columns.map(column => ({ key: column.name, ...clickHouseTypeToSchema(column.type), 'x-originalName': column.name })) }
      : {})
  }
  return resource
}
