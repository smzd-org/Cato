/**
 * The Standard Schema v1 interface (https://standardschema.dev), copied as its authors ask of a library, so Cato's
 * declarations name no validator package. zod 3.25 and 4, Valibot 1 and ArkType 2 schemas are each one.
 */
export type StandardSchemaV1<Input = unknown, Output = Input> = {
  readonly '~standard': {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (value: unknown) => StandardResult<Output> | Promise<StandardResult<Output>>;
    readonly types?: { readonly input: Input; readonly output: Output } | undefined;
  };
};

export type StandardResult<Output> = { readonly value: Output; readonly issues?: undefined } | { readonly issues: readonly StandardIssue[] };

export type StandardIssue = { readonly message: string; readonly path?: readonly (PropertyKey | { readonly key: PropertyKey })[] | undefined };

/**
 * Runs a shape inside the caller's synchronous turn. A shape that answers with a Promise cannot be used: a follower
 * applies inside its transaction and an owner reads a kept answer inside its own, so the fact is defined wrong. This
 * throws rather than refuse, since a refusal settles a delivery for good; the throw rolls the follower's transaction
 * back, the owner's send reads it as an outage, and the delivery stays owed until the shape is fixed.
 */
export function validateNow<Value>(fact: string, shape: StandardSchemaV1<unknown, Value>, value: unknown): { kind: 'valid'; value: Value } | { kind: 'invalid'; reason: string } {
  const result = shape['~standard'].validate(value);
  if (result instanceof Promise) throw new TypeError(`${fact}: a shape that validates asynchronously cannot run inside a transaction; give the fact a synchronous schema`);
  if (result.issues !== undefined) return { kind: 'invalid', reason: result.issues.map(issueText).join('; ') };
  return { kind: 'valid', value: result.value };
}

function issueText(issue: StandardIssue): string {
  const path = (issue.path ?? []).map((segment) => String(typeof segment === 'object' ? segment.key : segment)).join('.');
  return path === '' ? issue.message : `${path}: ${issue.message}`;
}
