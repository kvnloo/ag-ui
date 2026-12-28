import { EventType, type BaseEvent, type RunAgentInput } from "@ag-ui/client";
import { RequestContext } from "@mastra/core/request-context";
import { Observable, tap } from "rxjs";
import { describe, expect, it } from "vitest";
import { MastraAgent, type MastraAgentConfig } from "../mastra";
import { FakeLocalAgent, collectEvents, makeInput } from "./helpers";

function deferred() {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, release };
}

class PrefixedAgent extends MastraAgent {
  prefix: string;

  constructor(config: MastraAgentConfig, prefix: string) {
    super(config);
    this.prefix = prefix;
  }

  override clone(): PrefixedAgent {
    const cloned = super.clone() as PrefixedAgent;
    cloned.prefix = this.prefix;
    return cloned;
  }

  override run(input: RunAgentInput): Observable<BaseEvent> {
    return new Observable((observer) => {
      const sub = super.run(input).subscribe({
        next: (event) => {
          if (
            event.type === EventType.TEXT_MESSAGE_CHUNK ||
            event.type === EventType.TEXT_MESSAGE_CONTENT
          ) {
            observer.next({
              ...event,
              delta: `${this.prefix}:${(event as BaseEvent & { delta?: string }).delta ?? ""}`,
            } as BaseEvent);
            return;
          }
          observer.next(event);
        },
        error: (err) => observer.error(err),
        complete: () => observer.complete(),
      });
      return () => sub.unsubscribe();
    });
  }
}

describe("MastraAgent.clone() subclass and state preservation", () => {
  it("preserves subclass prototype and run() override across clone() and clone().clone()", async () => {
    const seenRunIds: string[] = [];

    class TaggedAgent extends MastraAgent {
      override run(input: RunAgentInput): Observable<BaseEvent> {
        seenRunIds.push(input.runId);
        return super.run(input).pipe(
          tap((event) => {
            if (event.type === EventType.RUN_STARTED) {
              (event as BaseEvent & { tagged?: boolean }).tagged = true;
            }
          }),
        );
      }
    }

    const local = new FakeLocalAgent({
      streamChunks: [
        { type: "text-delta", payload: { text: "hello" } },
        { type: "finish", payload: {} },
      ],
    });
    const agent = new TaggedAgent({
      agent: local as any,
      agentId: "tagged-agent",
      resourceId: "res-1",
    });

    const cloned = agent.clone();
    const reCloned = cloned.clone();

    expect(cloned).toBeInstanceOf(TaggedAgent);
    expect(reCloned).toBeInstanceOf(TaggedAgent);
    expect(cloned).not.toBe(agent);
    expect(reCloned).not.toBe(cloned);

    const events = await collectEvents(
      reCloned,
      makeInput({
        runId: "run-recloned",
        messages: [{ id: "m1", role: "user", content: "hi" }],
      }),
    );
    const runStarted = events.find((e) => e.type === EventType.RUN_STARTED) as
      | (BaseEvent & { tagged?: boolean })
      | undefined;

    expect(runStarted?.tagged).toBe(true);
    expect(seenRunIds).toEqual(["run-recloned"]);
  });

  it("supports subclasses with custom constructors overriding clone() via super.clone()", async () => {
    const local = new FakeLocalAgent({
      streamChunks: [
        { type: "text-delta", payload: { text: "world" } },
        { type: "finish", payload: {} },
      ],
    });
    const agent = new PrefixedAgent(
      {
        agent: local as any,
        agentId: "prefixed-agent",
        resourceId: "res-custom",
      },
      "custom",
    );

    const cloned = agent.clone();
    expect(cloned).toBeInstanceOf(PrefixedAgent);
    expect(cloned.prefix).toBe("custom");
    expect(cloned.resourceId).toBe("res-custom");

    const events = await collectEvents(
      cloned,
      makeInput({
        messages: [{ id: "m1", role: "user", content: "hi" }],
      }),
    );
    const textDeltas = events
      .filter(
        (e) =>
          e.type === EventType.TEXT_MESSAGE_CHUNK ||
          e.type === EventType.TEXT_MESSAGE_CONTENT,
      )
      .map((e) => (e as BaseEvent & { delta?: string }).delta);

    expect(textDeltas).toEqual(["custom:world"]);
  });

  it("initializes an independent abortControllers set on clones", async () => {
    const gate = deferred();
    const capturedSignals: AbortSignal[] = [];
    const streamingLocal = {
      async getMemory() {
        return null;
      },
      async stream(_messages: unknown, opts?: { abortSignal?: AbortSignal }) {
        if (opts?.abortSignal) {
          capturedSignals.push(opts.abortSignal);
        }
        return {
          fullStream: (async function* () {
            yield { type: "text-delta", payload: { text: "first" } };
            await gate.promise;
            yield { type: "finish", payload: {} };
          })(),
        };
      },
    };

    const original = new MastraAgent({
      agent: streamingLocal as any,
      agentId: "cancel-agent",
    });
    const cloned = original.clone();

    const originalReady = deferred();
    const clonedReady = deferred();

    const subOriginal = original
      .run(
        makeInput({
          runId: "run-orig",
          messages: [{ id: "1", role: "user", content: "a" }],
        }),
      )
      .subscribe({
        next: (event) => {
          if (
            event.type === EventType.TEXT_MESSAGE_CHUNK ||
            event.type === EventType.TEXT_MESSAGE_CONTENT
          ) {
            originalReady.release();
          }
        },
      });
    const subCloned = cloned
      .run(
        makeInput({
          runId: "run-clone",
          messages: [{ id: "2", role: "user", content: "b" }],
        }),
      )
      .subscribe({
        next: (event) => {
          if (
            event.type === EventType.TEXT_MESSAGE_CHUNK ||
            event.type === EventType.TEXT_MESSAGE_CONTENT
          ) {
            clonedReady.release();
          }
        },
      });

    await Promise.all([originalReady.promise, clonedReady.promise]);
    expect(capturedSignals).toHaveLength(2);
    const [originalSignal, clonedSignal] = capturedSignals;

    original.abortRun();
    expect(originalSignal.aborted).toBe(true);
    expect(clonedSignal.aborted).toBe(false);

    cloned.abortRun();
    expect(clonedSignal.aborted).toBe(true);

    gate.release();
    subOriginal.unsubscribe();
    subCloned.unsubscribe();
  });

  it("clones requestContext entries independently of subsequent mutations", () => {
    const requestContext = new RequestContext();
    requestContext.set("tenant", "acme");
    const agent = new MastraAgent({
      agent: new FakeLocalAgent() as any,
      requestContext,
    });
    agent.requestContext?.set("role", "admin");

    const cloned = agent.clone();
    expect(cloned.requestContext).not.toBe(agent.requestContext);
    expect(cloned.requestContext?.get("tenant")).toBe("acme");
    expect(cloned.requestContext?.get("role")).toBe("admin");

    cloned.requestContext?.set("tenant", "other");
    expect(agent.requestContext?.get("tenant")).toBe("acme");
  });

  it("preserves AbstractAgent state (messages, state, threadId, subscribers)", () => {
    const agent = new MastraAgent({
      agent: new FakeLocalAgent() as any,
      threadId: "thread-42",
      initialMessages: [{ id: "u1", role: "user", content: "hello" }],
      initialState: { count: 1 },
    });
    const subscriber = {};
    agent.subscribe(subscriber);

    const cloned = agent.clone();
    expect(cloned.threadId).toBe("thread-42");
    expect(cloned.messages).toEqual([
      { id: "u1", role: "user", content: "hello" },
    ]);
    expect(cloned.messages).not.toBe(agent.messages);
    expect(cloned.state).toEqual({ count: 1 });
    expect(cloned.state).not.toBe(agent.state);
    expect(cloned.subscribers).toEqual([subscriber]);
    expect(cloned.subscribers).not.toBe(agent.subscribers);
  });
});
