/** Gives a middleware closure a stable, descriptive name so the route surface snapshot can show it (#460). */
export function named<T extends Function>(name: string, fn: T): T {
  Object.defineProperty(fn, 'name', { value: name, configurable: true });
  return fn;
}
