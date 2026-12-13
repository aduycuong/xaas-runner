// The variables of an ALLOWED_FOLDERS choice (app milestone 52): `{ paths, vars: ["A", "B"] }` (the older `var: "A"` is
// one). The value of each in the run's environment is one more folder the node may use. The runner reads it with the run's other variables and adds it to
// `paths` before signing the run token, so the broker only ever sees a list of folders.
// Same reading as the app's `lib/files/utils/folder-of-variable.ts` (change both together).

type Failure = { code: "VARIABLE_NOT_SET" | "INVALID_PATH"; message: string };

const isFolderChoice = (choice: unknown): choice is { paths: unknown[]; var?: unknown; vars?: unknown } =>
  typeof choice === "object" && choice !== null && "paths" in choice && Array.isArray((choice as { paths: unknown }).paths);

/** The variables of an ALLOWED_FOLDERS choice: the older `var`, then `vars`; each once. */
function variablesOf(choice: { var?: unknown; vars?: unknown }): string[] {
  const one = typeof choice.var === "string" && choice.var ? [choice.var] : [];
  const many = Array.isArray(choice.vars) ? choice.vars.filter((name): name is string => typeof name === "string" && Boolean(name)) : [];
  return [...new Set([...one, ...many])];
}

/** The variables the ALLOWED_FOLDERS choices of a workflow definition use (`var`), sorted; any shape is tolerated. */
export function folderVariableNames(definition: unknown): string[] {
  const names = new Set<string>();
  const nodes = (definition as { nodes?: unknown } | null)?.nodes;
  for (const node of Array.isArray(nodes) ? nodes : []) {
    const resources = (node as { data?: { resources?: unknown } } | null)?.data?.resources;
    if (!resources || typeof resources !== "object") continue;
    for (const choice of Object.values(resources)) if (isFolderChoice(choice)) for (const name of variablesOf(choice)) names.add(name);
  }
  return [...names].sort();
}

/**
 * The folder a variable gives (`value`: its value in the run's environment, as read; undefined: none). Never the
 * workspace root: that is chosen as a folder in the editor, with its warning.
 */
export function folderOfVariable(name: string, value: unknown): { folder: string } | Failure {
  if (value === undefined || value === null) return { code: "VARIABLE_NOT_SET", message: `Variable ${name} (ALLOWED_FOLDERS) has no value in this environment.` };
  if (typeof value !== "string") return { code: "INVALID_PATH", message: `Variable ${name} (ALLOWED_FOLDERS) must be a folder path (a String variable).` };
  if (value.length > 1000 || /[\\\u0000-\u001f]/.test(value) || value.split("/").some((part) => part.trim() === "." || part.trim() === "..")) {
    return { code: "INVALID_PATH", message: `Variable ${name} (ALLOWED_FOLDERS): "${value.slice(0, 200)}" is not a workspace folder path.` };
  }
  const folder = value
    .split("/")
    .map((part) => part.trim())
    .filter(Boolean)
    .join("/");
  if (!folder) return { code: "INVALID_PATH", message: `Variable ${name} (ALLOWED_FOLDERS) is the workspace root: choose the root as a folder instead.` };
  return { folder };
}

/**
 * `data.resources` of a node with the variables of each ALLOWED_FOLDERS choice replaced by their folders (`{ paths }`
 * only), read from `vars` (the run's variables); the first variable without a usable value fails.
 */
export function resolveFolderVariables(resources: Record<string, unknown>, vars: Record<string, unknown>): { ok: true; resources: Record<string, unknown> } | { ok: false; failure: Failure } {
  const out: Record<string, unknown> = {};
  for (const [name, choice] of Object.entries(resources)) {
    const variables = isFolderChoice(choice) ? variablesOf(choice) : [];
    if (!isFolderChoice(choice) || !variables.length) {
      out[name] = choice;
      continue;
    }
    const paths = [...choice.paths];
    for (const variable of variables) {
      const given = folderOfVariable(variable, vars[variable]);
      if ("code" in given) return { ok: false, failure: given };
      if (!paths.includes(given.folder)) paths.push(given.folder);
    }
    out[name] = { paths };
  }
  return { ok: true, resources: out };
}
