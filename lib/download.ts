import fs from 'node:fs'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { stringify } from 'csv-stringify'
import type { ClickHouseConfig } from '#types'
import type { CatalogPlugin, GetResourceContext, Resource } from '@data-fair/types-catalogs'
import { assertDatabaseAllowed, queryRows, withClickHouseClient } from './connection.ts'
import { csvFileName, escapeKey, qualifiedName, quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type: string, format?: string, 'x-originalName': string }
type ColumnRow = { name: string, type: string }
type ExportColumn = { name: string, header: string, field: DataFairField }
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
 * 128 and 256 bits integers do not fit the 64 bits integers of data-fair: they
 * are imported as strings.
 */
export const clickHouseTypeToSchema = (type: string): Pick<DataFairField, 'type' | 'format'> => {
  const base = unwrapType(type)
  if (/^U?Int(8|16|32|64)$/.test(base)) return { type: 'integer' }
  if (/^(Float32|Float64|BFloat16)$/.test(base) || /^Decimal/.test(base)) return { type: 'number' }
  if (base === 'Bool' || base === 'Boolean') return { type: 'boolean' }
  if (/^Date(32)?$/.test(base)) return { type: 'string', format: 'date' }
  if (/^DateTime(64)?(\(.*\))?$/.test(base)) return { type: 'string', format: 'date-time' }
  return { type: 'string' }
}

/**
 * Build the CSV header and the data-fair field of each column.
 *
 * data-fair matches the CSV columns with the schema by their escaped key, ignores
 * a column whose name escapes to an empty key, and rejects a file in which two
 * columns escape to the same key ("ID" and "id", "a b" and "a_b"). The column
 * keeps its name as CSV header when its key is free; otherwise the header is a
 * unique key ("id_2", "column_3"), and the original name stays in x-originalName.
 */
export const exportColumns = (columns: ColumnRow[]): ExportColumn[] => {
  const used = new Set<string>()
  return columns.map((column, i) => {
    let key = escapeKey(column.name)
    let header = column.name
    if (!key || used.has(key)) {
      const base = key || `column_${i + 1}`
      key = base
      for (let n = 2; used.has(key); n++) key = `${base}_${n}`
      header = key
    }
    used.add(key)
    return {
      name: column.name,
      header,
      field: { key, ...clickHouseTypeToSchema(column.type), 'x-originalName': column.name }
    }
  })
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
 * When a query fails after the first rows were sent, ClickHouse 24.8 to 25.10
 * (with http_write_exception_in_output_format, enabled by default) writes the
 * error as one more JSONEachRow row: {"exception": "Code: 395. DB::Exception: ..."}.
 * The client only detects these errors itself from 25.11, with an exception tag.
 * A real row always has every selected column, so a lone "exception" key is the
 * error, unless the table has the single column "exception".
 */
const streamedException = (row: Record<string, unknown>, columns: ExportColumn[]): string | undefined => {
  const keys = Object.keys(row)
  if (keys.length !== 1 || keys[0] !== 'exception' || typeof row.exception !== 'string') return
  if (columns.length === 1 && columns[0].name === 'exception' && !/^Code: \d+\./.test(row.exception)) return
  return row.exception
}

/**
 * Export a table (or view) to a CSV file and return the data-fair resource.
 * Rows are streamed from ClickHouse to the file to avoid buffering large tables.
 *
 * The export uses JSONEachRow rather than the native CSV format: ClickHouse
 * CSV splits Tuple columns into several columns, writes NULL as \N and does
 * not guarantee ISO date-times. With JSONEachRow, a server error raised while
 * streaming is detected on every supported version (see streamedException),
 * instead of leaving a silently truncated file.
 */
export const getResource = async (context: GetResourceContext<ClickHouseConfig>): ReturnType<CatalogPlugin['getResource']> => {
  const { catalogConfig, secrets, resourceId, tmpDir, update, log } = context
  const [database, table] = resourceParts(resourceId)
  assertDatabaseAllowed(catalogConfig, database)
  const filePath = `${tmpDir}/${csvFileName(table)}`

  let columns: ExportColumn[] = []
  let rowCount = 0

  await withClickHouseClient(catalogConfig, secrets, async (client) => {
    // EPHEMERAL columns only exist in INSERT queries, they cannot be selected
    const columnRows = await queryRows<ColumnRow>(client, `
      SELECT name, type
      FROM system.columns
      WHERE database = {database: String} AND table = {table: String}
        AND default_kind != 'EPHEMERAL'
      ORDER BY position
    `, { database, table })
    if (columnRows.length === 0) throw new Error(`Table not found or without readable columns: ${database}.${table}`)
    columns = exportColumns(columnRows)

    await log.step(`Export of ${database}.${table}`)
    const select = columns.map(column => quoteIdentifier(column.name)).join(', ')
    const result = await client.query({
      query: `SELECT ${select} FROM ${qualifiedName(database, table)}`,
      format: 'JSONEachRow',
      clickhouse_settings: {
        date_time_output_format: 'iso',
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_decimals: 1
      }
    })

    // keep the first error: destroying the pipeline afterwards reports a less useful "aborted"
    let streamError: unknown
    const rows = Readable.from((async function * () {
      try {
        for await (const chunk of result.stream()) {
          for (const row of chunk) {
            let parsed: Record<string, unknown>
            try {
              parsed = row.json() as Record<string, unknown>
            } catch (err) {
              throw new Error(`ClickHouse sent an invalid row while exporting ${database}.${table}: ${row.text.slice(0, 500)}`, { cause: err })
            }
            const exception = streamedException(parsed, columns)
            if (exception) throw new Error(`ClickHouse failed while exporting ${database}.${table}: ${exception}`)
            const normalized: NormalizedRow = {}
            for (const column of columns) {
              normalized[column.header] = normalizeValue(parsed[column.name])
            }
            rowCount++
            yield normalized
          }
        }
      } catch (err: any) {
        // From 25.11 the server aborts the connection after the error: a slow reader
        // (writing the file) can get the reset before the error message.
        streamError ??= err?.code === 'ECONNRESET'
          ? new Error(`ClickHouse closed the connection while exporting ${database}.${table} after ${rowCount} rows: the query probably failed on the server, see system.query_log for the query ${result.query_id}`, { cause: err })
          : err
        throw err
      }
    })())

    const csv = stringify({
      header: true,
      columns: columns.map(column => column.header),
      cast: { boolean: (value: boolean) => value ? 'true' : 'false' }
    })
    try {
      await pipeline(rows, csv, fs.createWriteStream(filePath))
    } catch (err) {
      throw streamError ?? err
    }
  }, { timeout: 0 })

  await log.info(`Downloaded ${rowCount} rows from ${database}.${table}`)

  const resource: Resource = {
    id: resourceId,
    title: table,
    format: 'csv',
    filePath,
    ...(update.schema ? { schema: columns.map(column => column.field) } : {})
  }
  return resource
}
