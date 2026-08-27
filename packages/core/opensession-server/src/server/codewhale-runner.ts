/**
 * Codewhale Runtime engine adapter.
 *
 * Open Session sessions with a `codewhale/…` model run turns on the local
 * Codewhale Runtime API (the same surface as `codewhale web` and the TUI),
 * not Pi. This is how the Open Session UI becomes a Codewhale app instead
 * of a branded Pi dashboard.
 *
 * Configure with CODEWHALE_RUNTIME_URL (e.g. http://127.0.0.1:7878) and
 * CODEWHALE_RUNTIME_TOKEN. Restart `codewhale web` with an explicit token
 * so this process can authenticate — generated-once tokens are not printed.
 */
import type { EngineRunner, RunAgentOpts } from "./agent-runner";
import type { StreamEvent } from "./run-events";

export const CODEWHALE_MODEL_ID = "codewhale/runtime";

export function codewhaleRuntimeUrl(): string | undefined {
  const raw = process.env.CODEWHALE_RUNTIME_URL?.trim();
  return raw ? raw.replace(/\/$/, "") : undefined;
}

export function codewhaleRuntimeConfigured(): boolean {
  return Boolean(codewhaleRuntimeUrl() && process.env.CODEWHALE_RUNTIME_TOKEN?.trim());
}

export function isCodewhaleModel(model: string | null | undefined): boolean {
  const id = (model || "").trim().toLowerCase();
  return id === "codewhale" || id.startsWith("codewhale/");
}

type RuntimeEnvelope = {
  event?: string;
  kind?: string;
  seq?: number;
  item_id?: string;
  payload?: Record<string, unknown>;
};

export function mapCodewhaleEvent(envelope: RuntimeEnvelope): StreamEvent | null {
  const event = envelope.event || envelope.kind || "";
  const payload = envelope.payload && typeof envelope.payload === "object" ? envelope.payload : {};
  const item = (payload.item && typeof payload.item === "object" ? payload.item : payload) as Record<
    string,
    unknown
  >;

  if (event === "item.delta") {
    const text = String(payload.text ?? payload.delta ?? item.text ?? "");
    if (!text) return null;
    return { type: "text_chunk", text, blockId: envelope.item_id };
  }
  if (event === "item.started" && (item.kind === "tool_call" || item.type === "tool_call")) {
    return {
      type: "tool_use",
      toolName: String(item.name || item.tool || "tool"),
      toolUseId: String(item.id || envelope.item_id || ""),
      toolInput: item.input,
    };
  }
  if (event === "item.completed" && (item.kind === "tool_call" || item.type === "tool_call")) {
    return {
      type: "tool_result",
      toolUseId: String(item.id || envelope.item_id || ""),
      result: String(item.output ?? item.summary ?? item.result ?? ""),
    };
  }
  if (event === "turn.completed") {
    return { type: "done", provider: "codewhale" };
  }
  if (event === "item.failed" || event === "turn.failed") {
    return {
      type: "error",
      content: String(payload.message ?? item.message ?? "Codewhale turn failed"),
      provider: "codewhale",
    };
  }
  return null;
}

export const runCodewhale: EngineRunner = async function* (opts: RunAgentOpts, model: string) {
  const base = codewhaleRuntimeUrl();
  const token = process.env.CODEWHALE_RUNTIME_TOKEN?.trim();
  if (!base || !token) {
    yield {
      type: "error",
      content:
        "Codewhale Runtime is not configured. Start `codewhale web` with CODEWHALE_RUNTIME_TOKEN set, then point this app at it with CODEWHALE_RUNTIME_URL and the same token.",
      provider: "codewhale",
      model,
    };
    return;
  }

  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
    "Content-Type": "application/json",
    Accept: "application/json",
  };

  let threadId =
    opts.sessionId && opts.sessionId.startsWith("thread_") ? opts.sessionId : undefined;
  try {
    if (!threadId) {
      const created = await fetch(`${base}/v1/threads`, {
        method: "POST",
        headers,
        body: JSON.stringify({
          workspace: opts.cwd,
          mode: opts.mode === "ask" ? "ask" : "agent",
        }),
      });
      if (!created.ok) {
        yield {
          type: "error",
          content: `Codewhale Runtime refused thread create (${created.status}): ${await created.text()}`,
          provider: "codewhale",
          model,
        };
        return;
      }
      const body = (await created.json()) as { id?: string; thread?: { id?: string } };
      threadId = body.thread?.id || body.id;
    }
    if (!threadId) {
      yield {
        type: "error",
        content: "Codewhale Runtime created a thread without an id.",
        provider: "codewhale",
        model,
      };
      return;
    }

    yield { type: "init", sessionId: threadId, provider: "codewhale", model };

    const turn = await fetch(`${base}/v1/threads/${encodeURIComponent(threadId)}/turns`, {
      method: "POST",
      headers,
      body: JSON.stringify({ prompt: opts.prompt }),
    });
    if (!turn.ok) {
      yield {
        type: "error",
        content: `Codewhale Runtime refused the turn (${turn.status}): ${await turn.text()}`,
        provider: "codewhale",
        model,
        sessionId: threadId,
      };
      return;
    }

    const stream = await fetch(
      `${base}/v1/threads/${encodeURIComponent(threadId)}/events?since_seq=0`,
      {
        headers: { Authorization: `Bearer ${token}`, Accept: "text/event-stream" },
      },
    );
    if (!stream.ok || !stream.body) {
      yield {
        type: "error",
        content: `Codewhale Runtime event stream failed (${stream.status}).`,
        provider: "codewhale",
        model,
        sessionId: threadId,
      };
      return;
    }

    let terminal = false;
    for await (const envelope of readSse(stream.body)) {
      if (opts.shouldCancel?.()) {
        yield {
          type: "error",
          content: "Turn cancelled.",
          provider: "codewhale",
          model,
          sessionId: threadId,
        };
        return;
      }
      const mapped = mapCodewhaleEvent(envelope);
      if (!mapped) continue;
      mapped.sessionId = threadId;
      mapped.provider = mapped.provider || "codewhale";
      mapped.model = model;
      yield mapped;
      if (mapped.type === "done" || mapped.type === "error") {
        terminal = true;
        break;
      }
    }
    if (!terminal) {
      yield { type: "done", provider: "codewhale", model, sessionId: threadId };
    }
  } catch (error) {
    yield {
      type: "error",
      content: error instanceof Error ? error.message : String(error),
      provider: "codewhale",
      model,
    };
  }
};

async function* readSse(body: ReadableStream<Uint8Array>): AsyncGenerator<RuntimeEnvelope> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const parts = buffer.split("\n\n");
    buffer = parts.pop() || "";
    for (const part of parts) {
      const data = part
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trim())
        .join("");
      if (!data || data === "[DONE]") continue;
      try {
        yield JSON.parse(data) as RuntimeEnvelope;
      } catch {
        // skip malformed frames
      }
    }
  }
}