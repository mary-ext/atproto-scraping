atproto-scraping crawls PLC directory, Jetstream, and did:web identities to track active AT Protocol
PDSes and labelers, storing per-entity JSON files and generating `README.md` and
`dist/instances.json`.

## tooling

- manage runtimes and package managers (Node.js, pnpm) with mise
- `node ./scripts/<script>.ts` — run scripts directly with Node.js native TypeScript execution
- `pnpm run lint` — lint and typecheck (oxlint)
- `pnpm run fmt` — format (oxfmt)
- inspect packages with `pnpm view <package>` before adding a new dependency

## code style

### formatting and naming

- name new files in kebab-case
- indent with tabs (spaces allowed for diagrams in comments)
- use single quotes for strings; reserve template literals for localization (user-facing strings,
  error messages)
- add trailing commas
- order type and object fields from identity to behavior: discriminant → identifiers → names →
  description → classification/status → data/values → metadata/references → methods

### structure and control flow

- always use braces for control statements, including single-line bodies
- use bare blocks `{ }` to group related logic and limit variable scope
- use `switch` instead of `if`/`else if` chains when branching on a single discriminant
- use `if` instead of complex ternaries
- delimit sections in larger files with `// #region <name>` and `// #endregion`
- prefer direct imports over barrel modules unless tree-shaking is verified to have negligible or no
  bundle-size impact

### functions and parameters

- prefer arrow functions; use method shorthand for object and class methods
- make a parameter optional only if callers both pass and omit it; require always-passed parameters
  and remove unused defaults
- split distinct behaviors into separate functions instead of switching behavior on a boolean flag
  or a parameter's presence
- use positional parameters when types and order are clear; use an options object for boolean flags,
  confusable same-typed parameters, or 2+ optional/defaulted parameters

### types and mutation

- use `as Type` or `as const` only to resolve TypeScript errors when no cleaner solution exists
- never mutate arguments or values reachable through them, copy first. mutate only owned values
  (locals, clones, newly created objects) or when the function's name and JSDoc explicitly promise
  it

## commits

- format: `<type>: <summary>` — no scopes; append `!` for breaking changes (e.g. `feat!: ...`)
- one logical change per commit; choose the type for the whole change and include related tests and
  comments
- allowed types:
  - `feat`: public API additions
  - `fix`: bug fixes
  - `refactor`: restructuring without behavior changes
  - `docs`: Markdown documentation
  - `chore`: build, tooling, dependencies, mass autofixes, or standalone tests/comments/JSDoc
- add a body only to explain _why_ when it isn't evident from the diff; keep it brief

## documentation

### prose and comments

- use lowercase in READMEs, comments, JSDoc, and commit messages, except for proper nouns, acronyms,
  and 'I' (user-facing text such as UI copy and error messages is exempt)
- omit boilerplate and obvious restatements in docs and user-facing messages (except where required
  by JSDoc); keep shared explanations in one place
- comment only non-trivial code, explaining _why_
- leave CSS uncommented except for substantial workarounds (browser bugs, non-obvious hacks),
  stating what they work around

### JSDoc

- document all new publicly exported functions, methods, classes, fields, and enums
- include a description, `@param` for every parameter (no dash after the name), `@returns` when
  returning a value, and `@throws` when throwing — even when brief or obvious, to keep hovers and
  generated docs uniform
- describe the caller-facing contract and preconditions; keep implementation details and rationale
  in regular comments unless they constrain callers
- keep obvious descriptions to one line and focus detail on what the signature doesn't convey
- for conventional signatures like React components: describe what the component is for (not what it
  renders or how it looks), omit `@param`/`@returns`, and document props on the props type's fields

## scratch workspace

- use root `.research/` (gitignored; create if absent) instead of `/tmp` or committed files for
  experiments, analysis, plans, and reference material (e.g. cloned Git repositories) — it is local
  and disposable, so never reference its paths or depend on its contents in committed code,
  documentation, or commit messages
