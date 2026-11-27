import { createClient, type ClickHouseClient, type ClickHouseSettings } from '@clickhouse/client'
import type { ClickHouseConfig } from '#types'

const MASK = '********'

/**
 * Resolve the connection options for the ClickHouse driver.
 * The masked password ("********") is replaced by the deciphered secret.
 */
export const clickHouseClientOptions = (
  catalogConfig: ClickHouseConfig,
  secrets: Record<string, string>
) => ({
  url: catalogConfig.url,
  username: catalogConfig.username || 'default',
  password: catalogConfig.password === MASK ? secrets.password ?? '' : catalogConfig.password ?? '',
  application: 'data-fair-catalogs'
})

/**
 * Network failures are hard to diagnose from the config alone.
 * Enrich the error with the host actually targeted, never with the password.
 */
export const clickHouseConnectionError = (err: any, catalogConfig: ClickHouseConfig) => {
  let target = catalogConfig.url
  try {
    target = new URL(catalogConfig.url).host
  } catch {}
  console.error(`ClickHouse connection failed for ${target}`, err)
  return new Error(`ClickHouse connection failed for ${target}: ${err?.message ?? err}`, { cause: err })
}

/**
 * Open a single ClickHouse client, run the callback, and always close it.
 * The plugin runs inside long lived processes: an undisposed client keeps
 * sockets in its pool until the process restarts.
 */
export const withClickHouseClient = async <T> (
  catalogConfig: ClickHouseConfig,
  secrets: Record<string, string>,
  fn: (client: ClickHouseClient) => Promise<T>,
  options: { timeout?: number } = {}
): Promise<T> => {
  let client: ClickHouseClient
  try {
    client = createClient({
      ...clickHouseClientOptions(catalogConfig, secrets),
      request_timeout: options.timeout ?? 30_000
    })
  } catch (err) {
    throw clickHouseConnectionError(err, catalogConfig)
  }
  try {
    return await fn(client)
  } finally {
    await client.close().catch(() => {})
  }
}

/** Run a JSONEachRow query and return its rows. */
export const queryRows = async <T> (
  client: ClickHouseClient,
  query: string,
  queryParams?: Record<string, unknown>,
  settings?: ClickHouseSettings
): Promise<T[]> => {
  const result = await client.query({
    query,
    format: 'JSONEachRow',
    ...(queryParams ? { query_params: queryParams } : {}),
    ...(settings ? { clickhouse_settings: settings } : {})
  })
  return result.json<T>()
}
