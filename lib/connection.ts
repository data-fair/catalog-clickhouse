import { createClient, type ClickHouseClient, type ClickHouseSettings } from '@clickhouse/client'
import { SsrfHttpAgent, SsrfHttpsAgent, getSsrfRules } from '@data-fair/lib-node/ssrf.js'
import type { ClickHouseConfig } from '#types'
import { MASK } from './ids.ts'

/** Error codes of a request that never reached ClickHouse (DNS, TCP, TLS, SSRF guard). */
const NETWORK_ERROR_CODES = new Set([
  'ECONNREFUSED', 'ECONNRESET', 'ENOTFOUND', 'EAI_AGAIN', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH',
  'EPROTO', 'CERT_HAS_EXPIRED', 'DEPTH_ZERO_SELF_SIGNED_CERT', 'SELF_SIGNED_CERT_IN_CHAIN',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'ERR_TLS_CERT_ALTNAME_INVALID', 'ERR_SSRF_BLOCKED'
])

const targetHost = (catalogConfig: ClickHouseConfig) => {
  try {
    return new URL(catalogConfig.url).host
  } catch {
    return catalogConfig.url
  }
}

/**
 * Resolve the connection options for the ClickHouse driver.
 * The masked password ("********") is replaced by the deciphered secret.
 *
 * The URL is chosen by the user: the dedicated SSRF agent refuses to connect to
 * non public addresses (add a legitimate private server to SSRF_PUBLIC_IPS).
 * The client destroys its agent when it is closed.
 */
export const clickHouseClientOptions = (
  catalogConfig: ClickHouseConfig,
  secrets: Record<string, string>
) => {
  const isHttps = new URL(catalogConfig.url).protocol === 'https:'
  return {
    url: catalogConfig.url,
    username: catalogConfig.username || 'default',
    password: catalogConfig.password === MASK ? secrets.password ?? '' : catalogConfig.password ?? '',
    application: 'data-fair-catalogs',
    http_agent: isHttps
      ? new SsrfHttpsAgent({ keepAlive: true }, getSsrfRules())
      : new SsrfHttpAgent({ keepAlive: true }, getSsrfRules()),
    set_basic_auth_header: true
  }
}

/**
 * Network failures are hard to diagnose from the config alone.
 * Enrich them with the host actually targeted, never with the password.
 * Errors answered by ClickHouse itself, and the plugin's own errors, are kept as is.
 */
export const clickHouseConnectionError = (err: any, catalogConfig: ClickHouseConfig) => {
  const isNetworkError = NETWORK_ERROR_CODES.has(err?.code) || err?.message === 'Timeout error.'
  if (!isNetworkError) return err
  return new Error(`ClickHouse connection failed for ${targetHost(catalogConfig)}: ${err?.message ?? err}`, { cause: err })
}

/**
 * Open a single ClickHouse client, run the callback, and always close it.
 * The plugin runs inside long lived processes: an undisposed client keeps
 * sockets in its pool until the process restarts.
 * `timeout: 0` disables the request timeout, for the long exports and inserts.
 */
export const withClickHouseClient = async <T> (
  catalogConfig: ClickHouseConfig,
  secrets: Record<string, string>,
  fn: (client: ClickHouseClient) => Promise<T>,
  options: { timeout?: number } = {}
): Promise<T> => {
  const client = createClient({
    ...clickHouseClientOptions(catalogConfig, secrets),
    request_timeout: options.timeout ?? 30_000
  })
  try {
    return await fn(client)
  } catch (err) {
    throw clickHouseConnectionError(err, catalogConfig)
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

/**
 * The `database` config restricts the catalog to one database. The folder and
 * resource ids come back from the client, so every entry point checks them.
 */
export const assertDatabaseAllowed = (catalogConfig: ClickHouseConfig, database: string) => {
  if (catalogConfig.database && database !== catalogConfig.database) {
    throw new Error(`Database ${database} is not exposed by this catalog, which is restricted to ${catalogConfig.database}`)
  }
}
