import type { ClickHouseConfig } from '#types'
import type { PrepareContext } from '@data-fair/types-catalogs'
import type { ClickHouseCapabilities } from './capabilities.ts'
import { queryRows, withClickHouseClient } from './connection.ts'
import { MASK } from './ids.ts'

/**
 * Move a secret out of the catalog config: store the plain value in secrets
 * and replace it with the mask. An empty value removes the secret, and an
 * already masked value keeps the existing secret.
 */
const extractSecret = (value: string | undefined, key: string, secrets: Record<string, string>): string | undefined => {
  if (value === undefined) {
    // A partial config update may omit the field: keep the existing secret.
    return secrets[key] ? MASK : undefined
  }
  if (value === '') {
    delete secrets[key]
    return undefined
  }
  if (value !== MASK) {
    secrets[key] = value
    return MASK
  }
  return value
}

export default async ({ catalogConfig, secrets }: PrepareContext<ClickHouseConfig, ClickHouseCapabilities>) => {
  catalogConfig.password = extractSecret(catalogConfig.password, 'password', secrets)
  catalogConfig.dataFairApiKey = extractSecret(catalogConfig.dataFairApiKey, 'dataFairApiKey', secrets)

  // Credentials in the URL would be stored in clear in the catalog config.
  let url: URL
  try {
    url = new URL(catalogConfig.url)
  } catch {
    throw new Error(`Invalid ClickHouse URL: ${catalogConfig.url}`)
  }
  if (url.username || url.password) {
    throw new Error('ClickHouse credentials must not be embedded in the URL')
  }

  try {
    await withClickHouseClient(catalogConfig, secrets, async (client) => {
      const check = await client.query({ query: 'SELECT 1' })
      await check.text()
      if (catalogConfig.database) {
        const rows = await queryRows<{ name: string }>(client,
          'SELECT name FROM system.databases WHERE name = {database: String}',
          { database: catalogConfig.database }
        )
        if (rows.length === 0) throw new Error(`Database not found: ${catalogConfig.database}`)
      }
    })
  } catch (error) {
    // the message is shown in the catalog form: keep the reason (refused address, wrong password...)
    throw new Error(`Connection test failed: ${(error as Error)?.message ?? error}`, { cause: error })
  }

  return {
    catalogConfig,
    secrets
  }
}
