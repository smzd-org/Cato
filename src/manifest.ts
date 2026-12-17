/**
 * What a deployable's tables hold of the facts (its `facts-manifest.ts`). It is column-scoped: an owner keeps whole
 * tables of its own for its facts, while a follower owns named columns of a mixed row, never a whole table, the rest of
 * that row staying its own code's. Each followed column has one writer, the module that holds the fact's `defineFollow`.
 */
export type FactsManifest = {
  owned: readonly { fact: string; tables: readonly string[] }[];
  followed: readonly { fact: string; table: string; columns: readonly string[]; writer: string }[];
};
