import type { Capability } from '@data-fair/types-catalogs'

/**
 * The list of capabilities of the plugin.
 * 'import' lets the plugin list ClickHouse tables and import them.
 * 'search' lets the plugin filter the list results with the search param 'q'.
 * 'createResource' and 'replaceResource' let the plugin publish a dataset as a
 * ClickHouse table. Folder actions are not supported: databases are not
 * created or replaced by a publication.
 *
 * The type is an explicit tuple so the conditional publication types know
 * that 'requiresPublicationSite' is not part of it.
 */
const capabilitiesTuple = [
  'import',
  'search',
  'createResource',
  'replaceResource'
] as const satisfies Capability[]

export type ClickHouseCapabilities = [...typeof capabilitiesTuple]

export const capabilities: ClickHouseCapabilities = [...capabilitiesTuple]

export default capabilities
