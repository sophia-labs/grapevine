export interface GrapevineWebEnvironment {
  readonly VITE_GATEWAY_BASE_URL?: string
  readonly VITE_COGNITO_REGION?: string
  readonly VITE_COGNITO_CLIENT_ID?: string
  readonly VITE_COGNITO_USER_POOL_ID?: string
  readonly VITE_GRAPEVINE_GRAPH_OWNER?: string
  readonly VITE_GRAPEVINE_GRAPH_ID?: string
}

export interface GrapevineWebConfig {
  readonly gatewayBaseUrl: string
  readonly graphOwner: string
  readonly graphId: string
  readonly cognito: {
    readonly region: string
    readonly clientId: string
    readonly userPoolId?: string
  }
}

export function resolveConfig(environment: GrapevineWebEnvironment): GrapevineWebConfig {
  const gatewayBaseUrl = required(environment.VITE_GATEWAY_BASE_URL, 'VITE_GATEWAY_BASE_URL')
    .replace(/\/+$/, '')
  if (!/^https:\/\//.test(gatewayBaseUrl) && !/^http:\/\/127\.0\.0\.1(?::\d+)?$/.test(gatewayBaseUrl)) {
    throw new Error('VITE_GATEWAY_BASE_URL must use HTTPS outside loopback')
  }
  const graphOwner = required(environment.VITE_GRAPEVINE_GRAPH_OWNER, 'VITE_GRAPEVINE_GRAPH_OWNER')
  if (!/^(user|agent|service|organization):[A-Za-z0-9_.@:-]{1,192}$/.test(graphOwner)) {
    throw new Error('VITE_GRAPEVINE_GRAPH_OWNER must be a typed principal')
  }
  const graphId = environment.VITE_GRAPEVINE_GRAPH_ID?.trim() || 'grapevine'
  if (!/^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/.test(graphId) || graphId.length > 40) {
    throw new Error('VITE_GRAPEVINE_GRAPH_ID is invalid')
  }
  const userPoolId = environment.VITE_COGNITO_USER_POOL_ID?.trim()
  return {
    gatewayBaseUrl,
    graphOwner,
    graphId,
    cognito: {
      region: environment.VITE_COGNITO_REGION?.trim() || 'us-west-1',
      clientId: required(environment.VITE_COGNITO_CLIENT_ID, 'VITE_COGNITO_CLIENT_ID'),
      ...(userPoolId ? { userPoolId } : {}),
    },
  }
}

export function grapevineApiBase(config: GrapevineWebConfig): string {
  return `${config.gatewayBaseUrl}/o/${encodeURIComponent(config.graphOwner)}/g/${encodeURIComponent(config.graphId)}/grapevine/api/v1`
}

function required(value: string | undefined, name: string): string {
  const trimmed = value?.trim() ?? ''
  if (!trimmed) throw new Error(`${name} is required`)
  return trimmed
}
