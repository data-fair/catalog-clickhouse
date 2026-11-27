/**
 * ClickHouse identifiers can contain almost any character when quoted, so
 * every identifier interpolated in SQL must be wrapped in backticks with the
 * embedded backslashes and backticks escaped.
 */
export const quoteIdentifier = (name: string) => `\`${name.replace(/\\/g, '\\\\').replace(/`/g, '\\`')}\``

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
