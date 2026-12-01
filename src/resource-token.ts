// The run token a node shows to xaas-resource-broker: `xrt_<payload>.<signature>`. The payload says which attempt of
// which node run it is for and what the node may use (`data.resources` of the node, `resources` of its version); the
// signature is HMAC-SHA256 with RESOURCE_TOKEN_SECRET, which the runner and the broker share. Nothing is stored: the
// runner makes a new token for each call to the node, and the broker checks the signature, the expiry and that the
// attempt is still the running one. Copy of the format: resource-broker/src/token.ts (change both together).
// Architecture: xaas-workflows/docs/kien-truc-upstash-cloudflare-hono.md §5.2.

/** Time a token outlives the call it was made for, for the node's last calls and clock drift. */
export const RESOURCE_TOKEN_GRACE_MS = 60_000;

/** What a token gives access to. Short names keep the header small. */
export type ResourceClaims = {
  /** Format version. */
  v: 1;
  /** Workspace, environment, run and workflow of the run. */
  ws: string;
  env: string;
  run: string;
  wf: string;
  /** Node id in the graph, node run, and the attempt the token is for. */
  node: string;
  nr: string;
  at: number;
  /** `data.resources` of the node: what the workflow chose for each resource name. */
  res: unknown;
  /** `resources` of the node version: the names it declares, with their kinds. */
  dec: unknown;
  /** Expiry, ms since the epoch. */
  exp: number;
};

const toBase64Url = (bytes: Uint8Array) => {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};

async function sign(secret: string, text: string): Promise<string> {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return toBase64Url(new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(text))));
}

/** A token for one call to a node: valid for `ttlMs` (+ grace), for attempt `claims.at` of node run `claims.nr`. */
export async function resourceToken(secret: string, claims: Omit<ResourceClaims, "v" | "exp">, ttlMs: number, now = Date.now()): Promise<string> {
  const payload = toBase64Url(new TextEncoder().encode(JSON.stringify({ v: 1, ...claims, exp: now + ttlMs + RESOURCE_TOKEN_GRACE_MS })));
  return `xrt_${payload}.${await sign(secret, `xrt_${payload}`)}`;
}
