import assert from "node:assert/strict";
import { test } from "node:test";
import { folderOfVariable, folderVariableNames, resolveFolderVariables } from "./folder-variable";
import { validateGraph } from "./graph";

test("the variables of ALLOWED_FOLDERS are read with the run's variables", () => {
  const definition = {
    nodes: [
      { id: "a", data: { resources: { ALLOWED_FOLDERS: { paths: ["in"], var: "REPORTS_FOLDER" }, LLM_MODEL: "LLM_MODEL" } } },
      { id: "b", data: { resources: { ALLOWED_FOLDERS: { paths: [], vars: ["ARCHIVE", "REPORTS_FOLDER"] } } } },
      { id: "c", data: {} },
      null,
    ],
  };
  assert.deepEqual(folderVariableNames(definition), ["ARCHIVE", "REPORTS_FOLDER"]);
  assert.deepEqual(folderVariableNames(null), []);
});

test("the folder of a variable: its value cleaned; none, not a path or the root is refused", () => {
  assert.deepEqual(folderOfVariable("F", " /reports//staging/ "), { folder: "reports/staging" });
  assert.equal((folderOfVariable("F", undefined) as { code: string }).code, "VARIABLE_NOT_SET");
  for (const value of ["", "/", "a/../b", "a\\b", 3, true]) assert.equal((folderOfVariable("F", value) as { code?: string }).code, "INVALID_PATH", String(value));
});

test("the run token carries the variable's folder in paths, never the variable", () => {
  const resources = { ALLOWED_FOLDERS: { paths: ["templates"], var: "REPORTS_FOLDER" }, KEY: "OPENAI_KEY" };
  assert.deepEqual(resolveFolderVariables(resources, { REPORTS_FOLDER: "reports-staging" }), { ok: true, resources: { ALLOWED_FOLDERS: { paths: ["templates", "reports-staging"] }, KEY: "OPENAI_KEY" } });
  assert.deepEqual(resolveFolderVariables({ ALLOWED_FOLDERS: { paths: ["reports"], var: "R" } }, { R: "reports" }), { ok: true, resources: { ALLOWED_FOLDERS: { paths: ["reports"] } } });
  const missing = resolveFolderVariables(resources, {});
  assert.equal(missing.ok, false);
  assert.equal(!missing.ok && missing.failure.code, "VARIABLE_NOT_SET");
  assert.deepEqual(resolveFolderVariables({ ALLOWED_FOLDERS: { paths: ["in"] } }, {}), { ok: true, resources: { ALLOWED_FOLDERS: { paths: ["in"] } } });
  const many = { ALLOWED_FOLDERS: { paths: ["in"], var: "A", vars: ["B", "C"] } };
  assert.deepEqual(resolveFolderVariables(many, { A: "a", B: "b/", C: "in" }), { ok: true, resources: { ALLOWED_FOLDERS: { paths: ["in", "a", "b"] } } }, "every variable, the older var too");
  const oneMissing = resolveFolderVariables(many, { A: "a", B: "b" });
  assert.equal(!oneMissing.ok && oneMissing.failure.message.includes("Variable C"), true, "one variable without a value fails");
});

test("the graph keeps the variable of ALLOWED_FOLDERS", () => {
  const { graph, issues } = validateGraph({
    nodes: [
      { id: "t", type: "trigger", data: {} },
      { id: "a", type: "action", data: { nodeKey: "files.write", version: "3.0.0", inputs: {}, resources: { ALLOWED_FOLDERS: { paths: ["in"], vars: ["REPORTS_FOLDER", "ARCHIVE"] } } } },
    ],
    edges: [{ id: "e", source: "t", target: "a" }],
  });
  assert.deepEqual(issues, []);
  const action = graph?.nodes.find((node) => node.id === "a");
  assert.deepEqual(action?.type === "action" ? action.data.resources.ALLOWED_FOLDERS : null, { paths: ["in"], vars: ["REPORTS_FOLDER", "ARCHIVE"] });
});
