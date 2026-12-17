// Request validation attached to the route (#464).
//
// `validate({ body, query, params })` parses with zod, replaces the request
// parts with the parsed values and answers the same 400 VALIDATION_ERROR shape
// the controllers used inline. The schemas are tagged on the middleware so the
// route walker can read them to generate the OpenAPI document.
//
// Ordering: keep `idempotent()` before `validate()` in a chain, because the
// idempotency fingerprint hashes `req.body` and must see the raw body.
import type { RequestHandler } from 'express';
import type { z } from 'zod';
import { sendError } from '../utils/response.util';
import { named } from '../utils/named.util';

/** Shared with the route walker through the global symbol registry. */
export const ROUTE_SCHEMAS = Symbol.for('oracledesk.routeSchemas');

export interface RouteSchemas {
  body?: z.ZodType;
  query?: z.ZodType;
  params?: z.ZodType;
}

export function validate(schemas: RouteSchemas): RequestHandler {
  const fn: RequestHandler = (req, res, next) => {
    for (const part of ['params', 'query', 'body'] as const) {
      const schema = schemas[part];
      if (!schema) continue;
      const parsed = schema.safeParse(req[part]);
      if (!parsed.success) {
        sendError(
          res,
          400,
          'VALIDATION_ERROR',
          'Invalid request body',
          parsed.error.flatten().fieldErrors as Record<string, unknown>,
        );
        return;
      }
      if (part === 'query') {
        // Express 5 makes req.query a getter, so it has to be redefined.
        Object.defineProperty(req, 'query', { value: parsed.data, configurable: true, writable: true });
      } else {
        (req as unknown as Record<string, unknown>)[part] = parsed.data;
      }
    }
    next();
  };
  (fn as unknown as Record<symbol, unknown>)[ROUTE_SCHEMAS] = schemas;
  return named('validate', fn);
}
