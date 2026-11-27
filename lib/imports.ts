import type { ClickHouseClient } from '@clickhouse/client'
import type { ClickHouseConfig } from '#types'
import type { ListContext, Folder, CatalogPlugin } from '@data-fair/types-catalogs'
import type { ClickHouseCapabilities } from './capabilities.ts'
import { assertDatabaseAllowed, queryRows, withClickHouseClient } from './connection.ts'
import { OLD_TABLE_PREFIX, TEMP_TABLE_PREFIX, folderSegments } from './ids.ts'

type ResourceList = Awaited<ReturnType<CatalogPlugin['list']>>['results']
type ResourceItem = Extract<ResourceList[number], { type: 'resource' }>

type DatabaseRow = { name: string }
type TableRow = { name: string, comment: string | null, metadata_modification_time: string | null }

const SYSTEM_DATABASES = new Set(['system', 'information_schema', '_temporary_and_external_tables'])

const folder = (id: string, title: string): Folder => ({ id, title, type: 'folder' })

const isSystemDatabase = (name: string) => SYSTEM_DATABASES.has(name.toLowerCase())

const resource = (database: string, row: TableRow): ResourceItem => {
  const updatedAt = row.metadata_modification_time ? new Date(row.metadata_modification_time) : undefined
  return {
    id: `${database}/${row.name}`,
    title: row.name,
    type: 'resource',
    description: row.comment ?? '',
    format: 'csv',
    mimeType: 'text/csv',
    ...(updatedAt && !isNaN(updatedAt.getTime()) ? { updatedAt: updatedAt.toISOString() } : {})
  }
}

const listDatabases = async (client: ClickHouseClient): Promise<Folder[]> => {
  const rows = await queryRows<DatabaseRow>(client, 'SELECT name FROM system.databases ORDER BY name')
  return rows
    .filter(row => !isSystemDatabase(row.name))
    .map(row => folder(row.name, row.name))
}

/**
 * The inner tables of materialized views (".inner.", ".inner_id.") and the
 * tables a publication creates while it runs (see TEMP_TABLE_PREFIX) are hidden.
 */
const listTables = async (client: ClickHouseClient, database: string): Promise<ResourceItem[]> => {
  const rows = await queryRows<TableRow>(client, `
    SELECT name, comment, metadata_modification_time
    FROM system.tables
    WHERE database = {database: String}
      AND is_temporary = 0
      AND NOT startsWith(name, '.inner')
      AND NOT startsWith(name, {tempPrefix: String})
      AND NOT startsWith(name, {oldPrefix: String})
    ORDER BY name
  `, { database, tempPrefix: TEMP_TABLE_PREFIX, oldPrefix: OLD_TABLE_PREFIX }, { date_time_output_format: 'iso' })
  return rows.map(row => resource(database, row))
}

/**
 * Lists databases, or tables of the current database.
 *
 * ClickHouse has no schema level: a database is a folder, a table is an
 * importable CSV resource.
 *
 * - no current folder, no `database` config: lists the accessible databases
 * - no current folder, `database` config: lists its tables directly, except
 *   when a publication needs to select the database as its destination
 * - a database selected: lists its tables and views
 */
export const list = async ({ catalogConfig, secrets, params }: ListContext<ClickHouseConfig, ClickHouseCapabilities>): ReturnType<CatalogPlugin['list']> => {
  const segments = folderSegments(params.currentFolderId)
  let folders: Folder[] = []
  let resources: ResourceItem[] = []

  await withClickHouseClient(catalogConfig, secrets, async (client) => {
    if (segments.length === 0) {
      if (catalogConfig.database && params.action !== 'createResource') {
        resources = await listTables(client, catalogConfig.database)
      } else if (catalogConfig.database) {
        // The folder selection UI needs a folder to select as the destination.
        folders = [folder(catalogConfig.database, catalogConfig.database)]
      } else {
        folders = await listDatabases(client)
      }
      return
    }

    if (segments.length === 1) {
      assertDatabaseAllowed(catalogConfig, segments[0])
      resources = await listTables(client, segments[0])
      return
    }

    throw new Error(`Invalid ClickHouse folder id: ${params.currentFolderId}`)
  })

  let results: ResourceList = [...folders, ...resources]
  if (params.q) {
    const q = params.q.toLowerCase()
    results = results.filter(item => item.title.toLowerCase().includes(q))
  }

  const path = segments.map((segment, i) => folder(segments.slice(0, i + 1).join('/'), segment))

  return {
    count: results.length,
    results,
    path
  }
}
