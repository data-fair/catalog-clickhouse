import type CatalogPlugin from '@data-fair/types-catalogs'
import { type ClickHouseConfig, configSchema, assertConfigValid } from '#types'
import { type ClickHouseCapabilities, capabilities } from './lib/capabilities.ts'
import i18n from './lib/i18n.ts'

// Since the plugin is very frequently imported, each function is imported on demand,
// instead of loading the entire plugin.
// This file should not contain any code, but only constants and dynamic imports of functions.

const plugin: CatalogPlugin<ClickHouseConfig, ClickHouseCapabilities> = {
  async prepare (context) {
    const prepare = (await import('./lib/prepare.ts')).default
    return prepare(context)
  },

  async list (context) {
    const { list } = await import('./lib/imports.ts')
    return list(context)
  },

  async getResource (context) {
    const { getResource } = await import('./lib/download.ts')
    return getResource(context)
  },

  async publishDataset (context) {
    const { publishDataset } = await import('./lib/publications.ts')
    return publishDataset(context)
  },

  async deletePublication (context) {
    const { deletePublication } = await import('./lib/publications.ts')
    return deletePublication(context)
  },

  metadata: {
    title: 'ClickHouse',
    i18n,
    capabilities
  },
  configSchema,
  assertConfigValid
}
export default plugin
