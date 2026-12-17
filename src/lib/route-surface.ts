// Route surface walker (#460).
//
// Enumerates every method, full path and middleware chain registered on an
// Express 5 app. Router internals (`stack`, `layer.route`, `layer.handle.stack`)
// are touched only in this file, so a router upgrade breaks here, loudly.
//
// Router 2.x does not keep the mount path string on a layer, so `instrumentMounts()`
// records it at registration time. It is opt-in and test/script-only: call it
// before importing the app, never from app.ts.
import { createRequire } from 'node:module';
import type { Express } from 'express';

const MOUNT = Symbol('mountPath');

export interface RouteEntry {
  method: string;
  path: string;
  middlewares: string[];
  handler: string;
  /** Request schemas attached by validate() (#464); absent when the route has none. */
  schemas?: { body?: unknown; query?: unknown; params?: unknown };
}

export function instrumentMounts(): void {
  const req = createRequire(require.resolve('express'));
  const Router = req('router');
  const proto = Router.prototype ?? Router;
  if (proto.__routeSurfaceInstrumented) return;
  const originalUse = proto.use;
  proto.use = function use(this: any, ...args: any[]) {
    const path = typeof args[0] === 'string' ? args[0] : '/';
    const before = this.stack.length;
    const result = originalUse.apply(this, args);
    for (let i = before; i < this.stack.length; i++) this.stack[i][MOUNT] = path;
    return result;
  };
  proto.__routeSurfaceInstrumented = true;
}

function nameOf(fn: unknown): string {
  if (typeof fn !== 'function') return '<undefined>';
  return fn.name || '<anonymous>';
}

function join(prefix: string, path: string): string {
  const joined = `${prefix}/${path}`.replace(/\/+/g, '/');
  return joined.length > 1 && joined.endsWith('/') ? joined.slice(0, -1) : joined;
}

function walk(stack: any[], prefix: string, inherited: string[], out: RouteEntry[]): void {
  // Router-level middleware applies to routes declared after it, like Express.
  const chain = [...inherited];
  for (const layer of stack) {
    if (layer.route) {
      const route = layer.route;
      if (typeof route.path !== 'string') {
        throw new Error('route-surface: non-string route path is not supported; decide how to snapshot it');
      }
      const names: string[] = route.stack.map((l: any) => nameOf(l.handle));
      const schemaLayer = route.stack.find((l: any) => l.handle?.[Symbol.for('oracledesk.routeSchemas')]);
      const schemas = schemaLayer?.handle[Symbol.for('oracledesk.routeSchemas')];
      for (const method of Object.keys(route.methods).filter((m) => route.methods[m])) {
        out.push({
          method: method === '_all' ? 'ALL' : method.toUpperCase(),
          path: join(prefix, route.path),
          middlewares: [...chain, ...names.slice(0, -1)],
          handler: names.at(-1) ?? '<none>',
          ...(schemas ? { schemas } : {}),
        });
      }
    } else if (layer.handle?.stack) {
      walk(layer.handle.stack, join(prefix, layer[MOUNT] ?? '/'), chain, out);
    } else if (prefix !== '') {
      // App-level globals (json parser, compression...) are excluded: only
      // middleware mounted inside a router is part of a route's chain.
      chain.push(nameOf(layer.handle));
    }
  }
}

export function collectRouteSurface(app: Express): RouteEntry[] {
  const out: RouteEntry[] = [];
  walk((app as any).router.stack, '', [], out);
  return out.sort((a, b) => (a.path + a.method).localeCompare(b.path + b.method));
}
