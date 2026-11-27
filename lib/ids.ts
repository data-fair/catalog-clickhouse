import slugify from 'slugify'

/** The value that replaces a secret in the stored catalog config. */
export const MASK = '********'

/**
 * Prefixes of the tables the publication creates while it runs: the new table
 * before it is swapped in, and the replaced table before it is dropped. A crash
 * of the worker can leave them behind, so they are never listed.
 */
export const TEMP_TABLE_PREFIX = '__df_tmp_'
export const OLD_TABLE_PREFIX = '__df_old_'

/**
 * ClickHouse identifiers can contain almost any character when quoted, so
 * every identifier interpolated in SQL must be wrapped in backticks with the
 * embedded backslashes and backticks escaped.
 */
export const quoteIdentifier = (name: string) => `\`${name.replace(/\\/g, '\\\\').replace(/`/g, '\\`')}\``

/** The quoted `database`.`table` name. */
export const qualifiedName = (database: string, table: string) => `${quoteIdentifier(database)}.${quoteIdentifier(table)}`

/** Split a folder id (a database name) into its non empty segments. */
export const folderSegments = (currentFolderId?: string): string[] =>
  (currentFolderId ?? '').replace(/^\.\//, '').split('/').filter(Boolean)

/** Split a resource id (e.g. "database/table") into its two identifiers. */
export const resourceParts = (resourceId: string): [string, string] => {
  const parts = folderSegments(resourceId)
  if (parts.length !== 2) throw new Error(`Invalid ClickHouse resource id: ${resourceId}`)
  return parts as [string, string]
}

/** Build a safe file name from a table name, which may contain path separators. */
export const csvFileName = (table: string) => `${table.replace(/[^\w.-]+/g, '_')}.csv`

/**
 * Same key escaping as data-fair, which matches the schema given with the
 * imported file to the CSV columns by this key.
 * Source: https://github.com/data-fair/data-fair/blob/master/api/src/datasets/utils/operations.ts (escapeKey)
 */
export const escapeKey = (name: string) => slugify(name, { lower: true, strict: true, replacement: '_' })
