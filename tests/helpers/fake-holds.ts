/** In-memory stand-in for the `agentControlHold` delegate. */
export function fakeHoldDelegate() {
  const rows = new Map<string, any>();
  const select = (where: any = {}): any[] =>
    [...rows.values()].filter((row) =>
      Object.entries<any>(where).every(([key, value]) => (value?.in ? value.in.includes(row[key]) : row[key] === value)),
    );
  return {
    findMany: async ({ where }: any = {}) => select(where).map((row) => ({ ...row })),
    upsert: async ({ where, create, update }: any) => {
      const key = `${where.scope_source.scope}:${where.scope_source.source}`;
      const existing = rows.get(key);
      const row = existing ? { ...existing, ...update } : { ackedBy: null, ...create };
      rows.set(key, row);
      return { ...row };
    },
    updateMany: async ({ where, data }: any) => {
      const found = select(where);
      found.forEach((row) => Object.assign(row, data));
      return { count: found.length };
    },
    deleteMany: async ({ where }: any) => {
      const found = select(where);
      found.forEach((row) => rows.delete(`${row.scope}:${row.source}`));
      return { count: found.length };
    },
  };
}
