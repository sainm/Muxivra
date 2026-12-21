// Standalone client sample for a VS Code extension host (Node.js 18+).
// Generate a random 32-byte token per launched process; pass it in the child
// process environment as MUXIVRA_ADMIN_TOKEN instead of putting it in settings.
export type Exposure = {
  mode: 'direct' | 'search' | 'hybrid';
  max_visible_tools: number;
  pinned_tools: string[];
};
export type Connection =
  | { transport: 'stdio'; command: string; args?: string[]; cwd?: string; env?: Record<string, string>; inherit_env?: string[] }
  | { transport: 'http'; url: string; bearer_token_env?: string };
export type Server = {
  name: string;
  enabled: boolean;
  allow_all_tools?: boolean;
  allowed_tools?: string[];
  connection: Connection;
};
export type ServerStatus = {
  name: string;
  enabled: boolean;
  transport: 'stdio' | 'http';
  status: 'disabled' | 'unchecked' | 'checking' | 'available' | 'unavailable';
  checked_at_ms: number | null;
  latency_ms: number | null;
  total_tools: number | null;
  permitted_tools: number | null;
  error_code: string | null;
  source: 'probe' | 'session' | null;
};
export class MuxivraClient {
  constructor(private readonly base: string, private readonly adminToken: string) {}
  private async request<T>(path: string, method = 'GET', body?: unknown, revision?: string): Promise<T> {
    const headers: Record<string, string> = { Authorization: `Bearer ${this.adminToken}` };
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    if (revision) headers['If-Match'] = `"${revision}"`;
    const response = await fetch(this.base + path, {
      method, headers, body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(method === 'POST' ? 150_000 : 15_000),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error?.code ?? `HTTP ${response.status}`);
    return result as T;
  }
  getConfig() { return this.request<{ revision: string; config: {servers: Server[]; exposure: Exposure} }>('/api/v1/config'); }
  statuses() { return this.request<{ revision: string; servers: ServerStatus[] }>('/api/v1/servers'); }
  check(name: string) {
    return this.request<{ revision: string; server: ServerStatus }>(`/api/v1/servers/${encodeURIComponent(name)}/check`, 'POST');
  }
  putServer(server: Server, revision: string) {
    return this.request<{ revision: string; reconnect_required: boolean }>(`/api/v1/servers/${encodeURIComponent(server.name)}`, 'PUT', server, revision);
  }
  deleteServer(name: string, revision: string) {
    return this.request<{ revision: string; reconnect_required: boolean }>(`/api/v1/servers/${encodeURIComponent(name)}`, 'DELETE', undefined, revision);
  }
  putExposure(exposure: Exposure, revision: string) {
    return this.request<{ revision: string; reconnect_required: boolean }>('/api/v1/exposure', 'PUT', exposure, revision);
  }
}
