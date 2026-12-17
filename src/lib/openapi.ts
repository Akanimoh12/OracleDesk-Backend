// OpenAPI 3.1 document built from the route surface (#464).
//
// Pure: takes the walked routes (`collectRouteSurface`) and returns a document
// with deterministic key and path order, so a regenerated file diffs cleanly.
// Request schemas come from `validate()`; security and permissions come from
// middleware names (`requireAuth`, `requireServiceAuth`, `requirePermission(x)`).
import { z } from 'zod';
import type { RouteEntry } from './route-surface';

type Json = Record<string, unknown>;

const API_PREFIX = '/api/v1';

export function securityFor(middlewares: string[]): Json[] | undefined {
  if (middlewares.includes('requireServiceAuth')) return [{ serviceHmac: [] }];
  if (middlewares.some((m) => m === 'requireAuth' || m === 'requireSigner')) return [{ bearer: [] }];
  if (middlewares.includes('optionalAuth')) return [{}, { bearer: [] }];
  return undefined;
}

export function permissionFor(middlewares: string[]): string | undefined {
  for (const m of middlewares) {
    const hit = /^requirePermission\((.+)\)$/.exec(m);
    if (hit) return hit[1];
  }
  return undefined;
}

function jsonSchema(schema: unknown): unknown {
  // io: 'input' emits the wire shape; unrepresentable transforms become `any`.
  return z.toJSONSchema(schema as z.ZodType, { io: 'input', unrepresentable: 'any' });
}

function sortKeys<T>(value: T): T {
  if (Array.isArray(value)) return value.map(sortKeys) as unknown as T;
  if (value && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value as Json)
        .filter(([, v]) => v !== undefined)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([k, v]) => [k, sortKeys(v)]),
    ) as T;
  }
  return value;
}

export function buildOpenApi(surface: RouteEntry[], info: { title: string; version: string }): Json {
  const paths: Record<string, Json> = {};
  for (const entry of surface) {
    if (!entry.path.startsWith(`${API_PREFIX}/`)) continue;
    const path = entry.path.slice(API_PREFIX.length).replace(/:(\w+)/g, '{$1}');
    const op: Json = {
      operationId: `${entry.method.toLowerCase()}:${entry.handler}:${path}`,
      security: securityFor(entry.middlewares),
      'x-permission': permissionFor(entry.middlewares),
      parameters: [...path.matchAll(/\{(\w+)\}/g)].map((m) => ({
        name: m[1],
        in: 'path',
        required: true,
        schema: { type: 'string' },
      })),
      requestBody: entry.schemas?.body
        ? { required: true, content: { 'application/json': { schema: jsonSchema(entry.schemas.body) } } }
        : undefined,
      responses: { '200': { description: 'OK' } },
    };
    (paths[path] ??= {})[entry.method.toLowerCase()] = op;
  }
  return sortKeys({
    openapi: '3.1.0',
    info,
    paths,
    components: {
      securitySchemes: {
        bearer: { type: 'http', scheme: 'bearer' },
        serviceHmac: { type: 'apiKey', in: 'header', name: 'X-OracleDesk-Signature' },
      },
    },
  });
}
