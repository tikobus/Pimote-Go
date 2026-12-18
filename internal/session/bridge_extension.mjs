import { writeFileSync, readFileSync, readdirSync, statSync, realpathSync, mkdirSync, renameSync, unlinkSync } from "node:fs";
import { join, resolve, isAbsolute, basename, dirname } from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { Type } from "typebox";
import { createBashToolDefinition } from "@earendil-works/pi-coding-agent";

const SLUG_RE = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;
const COLORS = ["accent", "active", "success", "warning", "error", "muted"];

function stateDir() {
  return process.env.PIMOTE_STATE_DIR || join(process.env.HOME || ".", ".local", "state", "pimote");
}

function safeSessionId(id) {
  return String(id || "").replace(/[^a-zA-Z0-9._-]/g, "_");
}

function storePath(kind, sessionId) {
  return join(stateDir(), kind, safeSessionId(sessionId) + ".json");
}

function readJson(path) {
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch {
    return undefined;
  }
}

function writeJsonAtomic(path, value) {
  mkdirSync(dirname(path), { recursive: true });
  const tmp = path + ".tmp";
  writeFileSync(tmp, JSON.stringify(value, null, 2) + "\n");
  renameSync(tmp, path);
}

function removeFile(path) {
  try {
    unlinkSync(path);
  } catch {}
}

function eventRequest(pathname, method, body) {
  const base = process.env.PIMOTE_EVENT_URL;
  const token = process.env.PIMOTE_EVENT_TOKEN;
  if (!base || !token) {
    return Promise.resolve(undefined);
  }
  return fetch(base + pathname + "?token=" + encodeURIComponent(token), {
    method,
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
    .then((res) => (res.ok ? res.json() : undefined))
    .catch(() => undefined);
}

function postEvent(payload) {
  return eventRequest("/api/internal/event", "POST", payload);
}

function jsonResult(payload) {
  const json = JSON.stringify(payload);
  return {
    content: [{ type: "text", text: json }],
    details: undefined,
    structuredContent: JSON.parse(json),
  };
}

function readStaticEntries(sessionId) {
  const doc = readJson(storePath("static-host", sessionId));
  if (!doc || doc.version !== 1 || !Array.isArray(doc.entries)) {
    return [];
  }
  return doc.entries.filter(
    (e) =>
      e &&
      typeof e.slug === "string" &&
      typeof e.folderPath === "string" &&
      e.cardMetadata &&
      typeof e.cardMetadata.title === "string",
  );
}

function writeStaticEntries(sessionId, entries) {
  writeJsonAtomic(storePath("static-host", sessionId), { version: 1, entries });
}

async function activeStaticEntries() {
  const data = await eventRequest("/api/internal/static-host/entries", "GET");
  return data && Array.isArray(data.entries) ? data.entries : [];
}

function buildStaticCards(sessionId) {
  return readStaticEntries(sessionId).map((entry) => {
    const header = { title: entry.cardMetadata.title };
    if (entry.cardMetadata.tag !== undefined) {
      header.tag = entry.cardMetadata.tag;
    }
    const card = { id: "static-host:" + entry.slug, header, href: "/s/" + entry.slug + "/" };
    if (entry.cardMetadata.color !== undefined) {
      card.color = entry.cardMetadata.color;
    }
    return card;
  });
}

function emitPanelCards(pi, sessionId) {
  const cards = buildStaticCards(sessionId);
  void postEvent({
    kind: "panels",
    sessionId,
    message: { type: "cards", namespace: "static-host", cards },
  });
}

function emitNavigate(sessionId, url) {
  void postEvent({ kind: "navigate", sessionId, url });
}

function validateSlug(slug) {
  if (typeof slug !== "string") {
    return null;
  }
  if (slug.length === 0 || slug.length > 64 || !SLUG_RE.test(slug)) {
    return null;
  }
  return slug;
}

function statFailure(kind, path, error) {
  const code = error && typeof error === "object" && "code" in error && typeof error.code === "string" ? error.code : undefined;
  const detail = code || (error instanceof Error ? error.message : String(error));
  if (kind === "folder") {
    if (code === "ENOENT") {
      throw new Error("folder does not exist: " + path + " (" + code + ")");
    }
    throw new Error("folder cannot be accessed: " + path + " (" + detail + ")");
  }
  if (code === "ENOENT") {
    throw new Error("folder has no index.html: " + path + " (" + code + ")");
  }
  throw new Error("index.html cannot be accessed: " + path + " (" + detail + ")");
}

async function executeRegister(input, pi, ctx) {
  const sessionId = ctx.sessionManager.getSessionId();
  const validSlug = validateSlug(input && input.slug);
  if (validSlug === null) {
    throw new Error("invalid slug: " + JSON.stringify(input && input.slug));
  }
  if (typeof input.folder !== "string" || !isAbsolute(input.folder)) {
    throw new Error("folder must be an absolute path: " + JSON.stringify(input.folder));
  }
  const folder = resolve(input.folder);
  let folderStat;
  try {
    folderStat = statSync(folder);
  } catch (error) {
    statFailure("folder", folder, error);
  }
  if (!folderStat.isDirectory()) {
    throw new Error("folder is not a directory: " + folder);
  }
  const indexPath = join(folder, "index.html");
  let indexStat;
  try {
    indexStat = statSync(indexPath);
  } catch (error) {
    statFailure("index.html", indexPath, error);
  }
  if (!indexStat.isFile()) {
    throw new Error("index.html is not a file: " + indexPath);
  }
  const cardMetadata = { title: input.title };
  if (input.tag !== undefined) {
    cardMetadata.tag = input.tag;
  }
  if (input.color !== undefined) {
    cardMetadata.color = input.color;
  }

  const active = await activeStaticEntries();
  const existingFolder = active.find((entry) => entry.folderPath === folder);
  if (existingFolder) {
    const url = "/s/" + existingFolder.slug + "/";
    return {
      slug: existingFolder.slug,
      url,
      alreadyHosted: true,
      message:
        "Already hosted at " +
        url +
        '. The existing slug is "' +
        existingFolder.slug +
        '". The active bundle serves live source files and reflects edits on the next request, so no rehosting is needed.',
    };
  }
  let slug = validSlug;
  const taken = new Set(active.map((entry) => entry.slug));
  if (taken.has(slug)) {
    let i = 2;
    while (taken.has(slug + "-" + i)) {
      i++;
    }
    slug = slug + "-" + i;
  }
  const existing = readStaticEntries(sessionId);
  const entries = [...existing, { slug, folderPath: folder, cardMetadata }];
  writeStaticEntries(sessionId, entries);
  emitPanelCards(pi, sessionId);
  const url = "/s/" + slug + "/";
  emitNavigate(sessionId, url);
  return { slug, url };
}

async function executeRemove(input, pi, ctx) {
  const sessionId = ctx.sessionManager.getSessionId();
  const existing = readStaticEntries(sessionId);
  const owned = existing.find((entry) => entry.slug === input.slug);
  if (!owned) {
    return { removed: false };
  }
  const active = await activeStaticEntries();
  const other = active.find((entry) => entry.slug === input.slug && entry.sessionId !== sessionId);
  if (other) {
    return { removed: false };
  }
  const entries = existing.filter((entry) => entry.slug !== input.slug);
  writeStaticEntries(sessionId, entries);
  emitPanelCards(pi, sessionId);
  return { removed: true };
}

function readDownloads(sessionId) {
  const doc = readJson(storePath("file-downloads", sessionId));
  if (!doc || doc.version !== 1 || !Array.isArray(doc.downloads)) {
    return [];
  }
  return doc.downloads.filter(
    (e) =>
      e &&
      typeof e.id === "string" &&
      typeof e.sourcePath === "string" &&
      typeof e.workspaceRoot === "string" &&
      typeof e.filename === "string" &&
      typeof e.sizeBytes === "number",
  );
}

function writeDownloads(sessionId, downloads) {
  const path = storePath("file-downloads", sessionId);
  if (downloads.length === 0) {
    removeFile(path);
    return;
  }
  writeJsonAtomic(path, { version: 1, downloads });
}

function downloadItems(downloads) {
  return downloads.map((entry) => ({
    id: entry.id,
    filename: entry.filename,
    sizeBytes: entry.sizeBytes,
    href: "/d/" + entry.id,
  }));
}

function publishDownloads(sessionId, update) {
  void postEvent({ kind: "download_update", sessionId, update });
}

function resolveDownloadPath(inputPath, workspaceRoot) {
  if (!workspaceRoot || !inputPath) {
    throw new Error("download source and workspace root must be paths");
  }
  return isAbsolute(inputPath) ? inputPath : join(workspaceRoot, inputPath);
}

async function executeSendFile(input, ctx) {
  const sessionId = ctx.sessionManager.getSessionId();
  const workspaceRoot = ctx.cwd;
  const sourcePath = resolveDownloadPath(input.path, workspaceRoot);
  const real = realpathSync(sourcePath);
  const stat = statSync(real);
  if (!stat.isFile()) {
    throw new Error("download source is not a regular file");
  }
  const filename = basename(real);
  const sizeBytes = stat.size;
  const existing = readDownloads(sessionId);
  const entry = {
    id: randomUUID(),
    sourcePath: input.path,
    workspaceRoot,
    filename,
    sizeBytes,
  };
  const next = [...existing, entry];
  writeDownloads(sessionId, next);
  publishDownloads(sessionId, {
    type: "download_update",
    sessionId,
    cause: "offered",
    offeredDownloadId: entry.id,
    downloads: downloadItems(next),
  });
  return { id: entry.id, filename, sizeBytes };
}

async function executeCancelFileSend(input, ctx) {
  const sessionId = ctx.sessionManager.getSessionId();
  const existing = readDownloads(sessionId);
  if (!existing.some((entry) => entry.id === input.id)) {
    return { cancelled: false };
  }
  const next = existing.filter((entry) => entry.id !== input.id);
  writeDownloads(sessionId, next);
  publishDownloads(sessionId, {
    type: "download_update",
    sessionId,
    cause: "revoked",
    downloads: downloadItems(next),
  });
  return { cancelled: true };
}

function writeResult(path, value) {
  try {
    writeFileSync(path, JSON.stringify(value));
  } catch {}
}

export default function (pi) {
  pi.registerCommand("__pimote_bridge", {
    description: "Internal Pimote bridge",
    handler: async (args, ctx) => {
      let request;
      try {
        const decoded = Buffer.from(String(args || "").trim(), "base64url").toString("utf8");
        request = JSON.parse(decoded);
      } catch (error) {
        return;
      }
      const resultPath = request && typeof request.resultPath === "string" ? request.resultPath : undefined;
      try {
        if (request.op === "navigate_tree") {
          const options = request.options && typeof request.options === "object" ? request.options : undefined;
          const result = await ctx.navigateTree(request.targetId, options);
          if (resultPath) {
            writeResult(resultPath, {
              ok: true,
              cancelled: result?.cancelled === true,
              editorText: typeof result?.editorText === "string" ? result.editorText : undefined,
              summaryEntry: result?.summaryEntry,
            });
          }
          return;
        }
        if (request.op === "set_tree_label") {
          pi.setLabel(request.entryId, request.label === undefined || request.label === null ? undefined : String(request.label));
          if (resultPath) {
            writeResult(resultPath, { ok: true });
          }
          return;
        }
        if (request.op === "append_entry") {
          const customType = String(request.customType || "");
          pi.appendEntry(customType, request.data);
          const leaf =
            ctx.sessionManager && typeof ctx.sessionManager.getLeafEntry === "function"
              ? ctx.sessionManager.getLeafEntry()
              : undefined;
          const entryId =
            leaf && leaf.type === "custom" && leaf.customType === customType ? leaf.id : undefined;
          if (resultPath) {
            writeResult(resultPath, { ok: true, entryId: typeof entryId === "string" ? entryId : undefined });
          }
          return;
        }
        if (request.op === "list_tools") {
          const tools = typeof pi.getAllTools === "function" ? pi.getAllTools() : [];
          if (resultPath) {
            writeResult(resultPath, { ok: true, tools });
          }
          return;
        }
        if (resultPath) {
          writeResult(resultPath, { ok: false, error: "Unknown bridge operation" });
        }
      } catch (error) {
        if (resultPath) {
          writeResult(resultPath, { ok: false, error: error instanceof Error ? error.message : String(error) });
        }
      }
    },
  });

  function browserNamespace(sessionId) {
    return "pi-" + createHash("sha256").update(String(sessionId)).digest("hex").slice(0, 16);
  }

  function browserEnv(namespace, base = process.env) {
    return { ...base, AGENT_BROWSER_NAMESPACE: namespace };
  }

  let browserBashRegistered = false;

  async function maybeRegisterBrowserBash(extensionApi, ctx) {
    if (browserBashRegistered) {
      return;
    }
    let tools = [];
    try {
      tools = typeof extensionApi.getAllTools === "function" ? extensionApi.getAllTools() : [];
    } catch {
      tools = [];
    }
    const overridden = tools.some(
      (tool) => tool && tool.name === "bash" && tool.sourceInfo && tool.sourceInfo.source !== "builtin",
    );
    if (overridden) {
      return;
    }
    const capability = await eventRequest("/api/internal/browser-capability", "GET");
    if (!capability || capability.status !== "available") {
      return;
    }
    const settings = typeof extensionApi.getSettings === "function" ? extensionApi.getSettings() : {};
    const bash = createBashToolDefinition(ctx.cwd, {
      shellPath: settings.shellPath,
      commandPrefix: settings.shellCommandPrefix,
      spawnHook: (context) => {
        const id = context.env && context.env.PI_SESSION_ID;
        return id ? { ...context, env: browserEnv(browserNamespace(id), context.env) } : context;
      },
    });
    extensionApi.registerTool({
      ...bash,
      renderCall: undefined,
      renderResult: undefined,
      promptGuidelines: [
        ...(bash.promptGuidelines ?? []),
        "When using agent-browser through bash, the user can watch and interact concurrently in Pimote and send annotated feedback.",
        "After addressing browser feedback, verify the change in the shared browser using agent-browser through bash; prefer hot reload and refresh the relevant tab only when safe to preserve user state.",
      ],
    });
    browserBashRegistered = true;
  }

  pi.registerTool({
    name: "pimote_static_host",
    label: "Host static bundle",
    description:
      "Serve a local HTML/asset bundle verbatim, with source edits visible without rehosting, and return {slug,url}. An already-hosted folder returns its existing slug and URL without another registration, with alreadyHosted and a message in the result. Slug collisions change the returned slug for a different folder, while new registrations create a session card and request immediate browser navigation.",
    promptSnippet: "Publish standalone HTML reports, mockups, and interactive pages.",
    promptGuidelines: [
      "Images returned by read are already visible to the user in chat and can be opened full screen. Do not show them again or offer a download unless the user asks.",
      "To show a server image inline in chat, use ![description](file:///absolute/path/image.png) with URL-encoded paths. Keep the file available; no upload or hosting is needed.",
      "To link a server text file for editing in chat, use [filename](file:///absolute/path/filename) with a URL-encoded path. The link opens Pimote’s editor; Save writes to the original file.",
      "For a requested standalone report or a visual that needs a custom layout or interaction beyond pimote_render, use pimote_static_host.",
      "For UI/UX brainstorming, visual design exploration, or layout proposals, proactively use pimote_static_host to show high-fidelity mockups even without an explicit report request.",
      "For design alternatives, prefer showing mockups with pimote_static_host over describing them in prose or ASCII diagrams.",
      "For text answers, use chat rather than choosing pimote_static_host based on length alone.",
      "For reports or mockups routed to pimote_static_host, proceed without a separate permission request.",
      "After pimote_static_host publishes a report or mockup, keep chat to a one-to-three-sentence summary plus the card.",
      "Before authoring a pimote_static_host report or mockup, read the static report design guide listed in the <pimote-docs> section.",
      "Before using pimote_static_host, keep bundle files free of secrets and calls to services that require authentication.",
    ],
    exposure: "direct",
    annotations: { idempotentHint: true },
    parameters: Type.Object({
      slug: Type.String({
        description: "Requested URL identifier of 1–64 characters, using lowercase letters, digits, and single separating hyphens.",
      }),
      folder: Type.String({ description: "Absolute path to a bundle directory containing index.html." }),
      title: Type.String({ description: "Title displayed on the panel card." }),
      tag: Type.Optional(Type.String({ description: "Short tag beside the title, with no tag displayed when omitted or empty." })),
      color: Type.Optional(
        Type.Union(
          [
            Type.Literal("accent"),
            Type.Literal("active"),
            Type.Literal("success"),
            Type.Literal("warning"),
            Type.Literal("error"),
            Type.Literal("muted"),
          ],
          {
            description:
              "Semantic card accent: active while work is in flight, success when settled without an error, warning for caution, error for failure, muted for low priority, or accent for general emphasis. Omit for an ordinary border.",
          },
        ),
      ),
    }),
    outputSchema: Type.Object({
      slug: Type.String(),
      url: Type.String(),
      alreadyHosted: Type.Optional(
        Type.Boolean({ description: "True when this request reused an active registration instead of creating one." }),
      ),
      message: Type.Optional(
        Type.String({
          description: "Explains the existing slug and that live source updates need no rehosting.",
        }),
      ),
    }),
    execute: async (_callId, input, _abort, _meta, ctx) => jsonResult(await executeRegister(input, pi, ctx)),
  });

  pi.registerTool({
    name: "pimote_static_host_remove",
    label: "Remove hosted bundle",
    description:
      "Unregister a hosted bundle owned by this session and remove its card, leaving source files intact. Returns {removed}, with false for unknown slugs or bundles owned by another session.",
    promptSnippet: "Stop serving a hosted bundle that is no longer needed.",
    promptGuidelines: [],
    exposure: "direct",
    parameters: Type.Object({
      slug: Type.String({ description: "Resolved slug returned by pimote_static_host." }),
    }),
    annotations: { destructiveHint: true },
    outputSchema: Type.Object({ removed: Type.Boolean() }),
    execute: async (_callId, input, _abort, _meta, ctx) => jsonResult(await executeRemove(input, pi, ctx)),
  });

  pi.registerTool({
    name: "pimote_send_file",
    label: "Offer file download",
    description:
      "Offer a server-readable file as a one-shot native browser download that requires an explicit user click or approval. Returns {id,filename,sizeBytes}, not a URL, without waiting for a click. The server reads the live source file when the user acts.",
    promptSnippet: "Offer a file download instead of a browser report.",
    promptGuidelines: [
      "For pending pimote_send_file offers, keep their source files available and unchanged.",
    ],
    exposure: "direct",
    parameters: Type.Object({
      path: Type.String({ description: "Regular-file path, absolute or relative to the current working directory." }),
    }),
    outputSchema: Type.Object({
      id: Type.String(),
      filename: Type.String(),
      sizeBytes: Type.Integer(),
    }),
    execute: async (_callId, input, _abort, _meta, ctx) => jsonResult(await executeSendFile(input, ctx)),
  });

  pi.registerTool({
    name: "pimote_cancel_file_send",
    label: "Cancel offered file download",
    description:
      "Revoke a pending download offer owned by this session. Returns {cancelled}, with false for unknown, consumed, previously cancelled, or other-session offers.",
    promptSnippet: "Withdraw a file download offer that is no longer needed.",
    promptGuidelines: [],
    exposure: "direct",
    parameters: Type.Object({
      id: Type.String({ description: "Opaque offer id returned by pimote_send_file." }),
    }),
    annotations: { idempotentHint: true },
    outputSchema: Type.Object({ cancelled: Type.Boolean() }),
    execute: async (_callId, input, _abort, _meta, ctx) => jsonResult(await executeCancelFileSend(input, ctx)),
  });

  pi.on("session_start", async (_ev, ctx) => {
    await maybeRegisterBrowserBash(pi, ctx);
    const sessionId = ctx.sessionManager.getSessionId();
    try {
      const own = readStaticEntries(sessionId);
      if (own.length > 0) {
        const active = await activeStaticEntries();
        const others = active.filter((entry) => entry.sessionId !== sessionId);
        const usedSlugs = new Set(others.map((entry) => entry.slug));
        const usedFolders = new Set(others.map((entry) => entry.folderPath));
        const replayed = [];
        let mutated = false;
        for (const entry of own) {
          if (usedFolders.has(entry.folderPath)) {
            mutated = true;
            continue;
          }
          let slug = entry.slug;
          if (usedSlugs.has(slug)) {
            let i = 2;
            while (usedSlugs.has(slug + "-" + i)) {
              i++;
            }
            slug = slug + "-" + i;
            mutated = true;
          }
          usedSlugs.add(slug);
          usedFolders.add(entry.folderPath);
          replayed.push(slug === entry.slug ? entry : { ...entry, slug });
        }
        if (mutated) {
          writeStaticEntries(sessionId, replayed);
        }
        emitPanelCards(pi, sessionId);
      }
    } catch {}
    try {
      const downloads = readDownloads(sessionId);
      if (downloads.length > 0) {
        publishDownloads(sessionId, {
          type: "download_update",
          sessionId,
          cause: "restored",
          downloads: downloadItems(downloads),
        });
      }
    } catch {}
  });

  pi.on("session_shutdown", async () => {});
}
