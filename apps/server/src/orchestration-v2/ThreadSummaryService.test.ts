import { assert, describe, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EventId,
  MessageId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadSummaries,
  ProjectId,
  ProviderInstanceId,
  RunId,
  TextGenerationError,
  ThreadId,
} from "@t3tools/contracts";
import type { ThreadSummaryGenerationInput } from "@t3tools/provider-core/server/textGeneration";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadSummaryService from "./ThreadSummaryService.ts";

const PROJECT_ID = ProjectId.make("project:summaries");
const THREAD_ID = ThreadId.make("thread:summaries");
const NOW = DateTime.makeUnsafe("2026-12-09T12:00:00.000Z");
const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "test-model" };

interface FakeThread {
  readonly shell: OrchestrationV2ThreadShell;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
}

function shell(
  threadId: ThreadId,
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell {
  return {
    id: threadId,
    projectId: PROJECT_ID,
    title: "Thread summaries",
    providerInstanceId: modelSelection.instanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    activeRunId: null,
    latestVisibleMessage: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    lastVisitedAt: null,
    deletedAt: null,
    branch: null,
    linkedPullRequest: null,
    status: "completed",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestRunId: null,
    latestUserMessageAt: null,
    createdAt: NOW,
    updatedAt: NOW,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    pinnedAt: null,
    ...overrides,
  };
}

function run(
  threadId: ThreadId,
  ordinal: number,
  status: OrchestrationV2Run["status"] = "completed",
): OrchestrationV2Run {
  return {
    id: RunId.make(`${threadId}:run-${ordinal}`),
    threadId,
    ordinal,
    providerInstanceId: modelSelection.instanceId,
    modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(`${threadId}:run-${ordinal}:user`),
    rootNodeId: null,
    activeAttemptId: null,
    status,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: status === "running" ? null : NOW,
    checkpointId: null,
    contextHandoffId: null,
  };
}

function exchange(
  source: OrchestrationV2Run,
  request: string,
): ReadonlyArray<OrchestrationV2ConversationMessage> {
  return (["user", "assistant"] as const).map((role) => ({
    id: MessageId.make(`${source.id}:${role}`),
    threadId: source.threadId,
    runId: source.id,
    nodeId: null,
    role,
    text: role === "user" ? request : `Working on: ${request}`,
    attachments: [],
    streaming: false,
    createdAt: NOW,
    updatedAt: NOW,
    createdBy: role === "user" ? "user" : "agent",
    creationSource: "web",
  }));
}

/** A thread whose given runs have ended, the last one latest. */
function endedThread(
  threadId: ThreadId,
  requests: ReadonlyArray<string>,
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): FakeThread {
  const runs = requests.map((_, index) => run(threadId, index + 1));
  return {
    shell: shell(threadId, { latestRunId: runs.at(-1)?.id ?? null, ...overrides }),
    runs,
    messages: runs.flatMap((source, index) => exchange(source, requests[index] ?? "")),
  };
}

const makeFixture = Effect.gen(function* () {
  const threads = yield* Ref.make(new Map<ThreadId, FakeThread>());
  const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
  const pulls = yield* Queue.unbounded<void>();
  const requests: Array<ThreadSummaryGenerationInput> = [];
  const failing = yield* Ref.make(false);

  const readThread = (threadId: ThreadId) =>
    Ref.get(threads).pipe(Effect.map((current) => current.get(threadId)));
  const deps = Layer.mergeAll(
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      streamDomainEvents: Stream.fromEffectRepeat(
        Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
      ),
      getThreadShell: (threadId) =>
        readThread(threadId).pipe(
          Effect.map((thread) =>
            thread === undefined || thread.shell.deletedAt !== null ? null : thread.shell,
          ),
        ),
      getThreadRecords: (threadId, _fields, filter) =>
        readThread(threadId).pipe(
          Effect.map(
            (thread) =>
              ({
                thread: thread?.shell,
                runs: thread?.runs ?? [],
                messages: (thread?.messages ?? []).filter(
                  (message) =>
                    (filter?.messageRunIds === undefined ||
                      (message.runId !== null && filter.messageRunIds.includes(message.runId))) &&
                    (filter?.messageRoles === undefined ||
                      filter.messageRoles.includes(message.role)),
                ),
              }) as unknown as OrchestrationV2ThreadProjection,
          ),
        ),
      listActiveShellIndex: () =>
        Ref.get(threads).pipe(
          Effect.map((current) =>
            [...current.values()]
              .filter(({ shell }) => shell.archivedAt === null && shell.deletedAt === null)
              .map(({ shell }) => ({
                id: shell.id,
                projectId: shell.projectId,
                lineage: shell.lineage,
                settledOverride: shell.settledOverride,
                settledAt: shell.settledAt,
                pinnedAt: shell.pinnedAt ?? null,
                snoozedUntil: shell.snoozedUntil ?? null,
                mayBeLive: shell.activeRunId !== null,
              })),
          ),
        ),
      getShellSnapshot: (options) =>
        Ref.get(threads).pipe(
          Effect.map((current) => ({
            schemaVersion: 1,
            snapshotSequence: 1,
            threads: [...current.values()]
              .map(({ shell }) => shell)
              .filter((shell) => options?.threadIds?.includes(shell.id) ?? true),
            archivedThreads: [],
          })),
        ),
    }),
    Layer.mock(ProjectStore.ProjectStoreV2)({
      get: () =>
        Effect.succeedSome({
          projectId: PROJECT_ID,
          title: "Project",
          workspaceRoot: "/repo",
          defaultModelSelection: modelSelection,
          defaultThreadEnvMode: null,
          autoPull: false,
          faviconPath: null,
          projectIcon: null,
          scripts: [],
          pinnedAt: null,
          archivedAt: null,
          createdAt: "2026-12-01T00:00:00.000Z",
          updatedAt: "2026-12-01T00:00:00.000Z",
          deletedAt: null,
        }),
    }),
    Layer.mock(TextGeneration.TextGeneration)({
      generateThreadSummary: (input) =>
        Effect.sync(() => requests.push(input)).pipe(
          Effect.andThen(Ref.get(failing)),
          Effect.flatMap((fail) =>
            fail
              ? Effect.fail(
                  new TextGenerationError({ operation: "generateThreadSummary", detail: "down" }),
                )
              : Effect.succeed({
                  name: `Feature ${requests.length}`,
                  status: `Status ${requests.length}`,
                  workRef: "ENG-123",
                }),
          ),
        ),
    }),
    ServerSettings.layerTest({}),
  ).pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-thread-summaries-" })),
    Layer.provideMerge(NodeServices.layer),
  );
  const context = yield* Layer.build(deps);

  // A fresh instance over the same state directory, as after a server restart.
  const startService = Effect.gen(function* () {
    const built = yield* Layer.build(ThreadSummaryService.layer).pipe(Effect.provide(context));
    const service = Context.get(built, ThreadSummaryService.ThreadSummaryService);
    yield* service.start();
    yield* Queue.take(pulls);
    return service;
  });
  const subscribe = (service: ThreadSummaryService.ThreadSummaryService["Service"]) =>
    Effect.gen(function* () {
      const emissions = yield* Queue.unbounded<OrchestrationV2ThreadSummaries>();
      yield* service.subscribe(PROJECT_ID).pipe(
        Stream.runForEach((summaries) => Queue.offer(emissions, summaries)),
        Effect.forkScoped,
      );
      return emissions;
    });
  const putThread = (thread: FakeThread) =>
    Ref.update(threads, (current) => new Map(current).set(thread.shell.id, thread));
  // Resolves once the service has handled the event and asks for the next one.
  const emit = (event: OrchestrationV2DomainEvent) =>
    Queue.offer(events, event).pipe(Effect.andThen(Queue.take(pulls)));
  const runEnded = (source: OrchestrationV2Run) =>
    emit({
      id: EventId.make(`event:${source.id}:${source.status}`),
      type: "run.updated",
      threadId: source.threadId,
      runId: source.id,
      occurredAt: NOW,
      payload: source,
    });
  const threadEvent = (
    type: "thread.archived" | "thread.deleted",
    thread: OrchestrationV2ThreadShell,
  ) =>
    emit({
      id: EventId.make(`event:${thread.id}:${type}`),
      type,
      threadId: thread.id,
      occurredAt: NOW,
      payload: thread as unknown as OrchestrationV2AppThread,
    });
  const cachePath = Context.get(context, Path.Path).join(
    Context.get(context, ServerConfig.ServerConfig).stateDir,
    "thread-summaries.json",
  );

  return {
    context,
    requests,
    failing,
    startService,
    subscribe,
    putThread,
    runEnded,
    threadEvent,
    cachePath,
  };
});

describe("ThreadSummaryService", () => {
  it.effect("summarizes a thread once per finished run and serves it after a restart", () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture;
      const service = yield* fixture.startService;
      const running = endedThread(THREAD_ID, ["Add the Working on section"]);
      yield* fixture.putThread({
        ...running,
        shell: { ...running.shell, activeRunId: running.shell.latestRunId },
      });
      const emissions = yield* fixture.subscribe(service);
      assert.deepEqual(yield* Queue.take(emissions), []);

      yield* fixture.putThread(running);
      const [ended] = running.runs;
      assert.isDefined(ended);
      yield* fixture.runEnded(ended);
      yield* fixture.runEnded(ended);
      yield* service.drain;

      assert.equal(fixture.requests.length, 1);
      assert.equal(fixture.requests[0]?.cwd, "/repo");
      assert.equal(fixture.requests[0]?.title, "Thread summaries");
      assert.include(fixture.requests[0]?.message ?? "", "Add the Working on section");
      assert.isUndefined(fixture.requests[0]?.previousSummary);
      const expected = {
        threadId: THREAD_ID,
        runId: ended.id,
        name: "Feature 1",
        status: "Status 1",
        workRef: "ENG-123",
        generatedAt: "1970-01-01T00:00:00.000Z",
      };
      assert.deepEqual(yield* Queue.take(emissions), [expected]);

      const restarted = yield* fixture.startService;
      assert.deepEqual(yield* Queue.take(yield* fixture.subscribe(restarted)), [expected]);
      yield* restarted.drain;
      assert.equal(fixture.requests.length, 1);
    }).pipe(Effect.scoped),
  );

  it.effect("skips a thread while a run is active and summarizes it when that run ends", () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture;
      const service = yield* fixture.startService;
      const thread = endedThread(THREAD_ID, ["First request", "Second request"]);
      const [first, second] = thread.runs;
      assert.isDefined(first);
      assert.isDefined(second);
      yield* fixture.putThread({
        ...thread,
        shell: { ...thread.shell, activeRunId: second.id },
        runs: [first, { ...second, status: "running" }],
      });
      yield* fixture.runEnded(first);
      yield* service.drain;
      assert.equal(fixture.requests.length, 0);

      yield* fixture.putThread(thread);
      yield* fixture.runEnded(second);
      yield* service.drain;
      assert.equal(fixture.requests.length, 1);
      assert.include(fixture.requests[0]?.message ?? "", "Second request");
    }).pipe(Effect.scoped),
  );

  it.effect("keeps no entry when generation fails and retries on the next run", () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture;
      const service = yield* fixture.startService;
      const emissions = yield* fixture.subscribe(service);
      assert.deepEqual(yield* Queue.take(emissions), []);

      const failed = endedThread(THREAD_ID, ["First request"]);
      const [first] = failed.runs;
      assert.isDefined(first);
      yield* fixture.putThread(failed);
      yield* Ref.set(fixture.failing, true);
      yield* fixture.runEnded(first);
      yield* fixture.runEnded(first);
      yield* service.drain;
      assert.equal(fixture.requests.length, 1);

      const retried = endedThread(THREAD_ID, ["First request", "Second request"]);
      const second = retried.runs[1];
      assert.isDefined(second);
      yield* fixture.putThread(retried);
      yield* Ref.set(fixture.failing, false);
      yield* fixture.runEnded(second);
      yield* service.drain;
      assert.equal(fixture.requests.length, 2);
      assert.deepEqual(
        (yield* Queue.take(emissions)).map((summary) => summary.runId),
        [second.id],
      );
    }).pipe(Effect.scoped),
  );

  it.effect("removes an archived thread's entry from subscribers and the saved file", () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture;
      const service = yield* fixture.startService;
      const thread = endedThread(THREAD_ID, ["Add the Working on section"]);
      const [ended] = thread.runs;
      assert.isDefined(ended);
      yield* fixture.putThread(thread);
      yield* fixture.runEnded(ended);
      yield* service.drain;
      const emissions = yield* fixture.subscribe(service);
      assert.equal((yield* Queue.take(emissions)).length, 1);

      const archived = { ...thread.shell, archivedAt: NOW };
      yield* fixture.putThread({ ...thread, shell: archived });
      yield* fixture.threadEvent("thread.archived", archived);
      yield* service.drain;
      assert.deepEqual(yield* Queue.take(emissions), []);
      const fileSystem = Context.get(fixture.context, FileSystem.FileSystem);
      assert.equal(yield* fileSystem.readFileString(fixture.cachePath), "[]");
    }).pipe(Effect.scoped),
  );

  it.effect("refreshes a project's stale active threads when a client subscribes", () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture;
      const fileSystem = Context.get(fixture.context, FileSystem.FileSystem);
      const stale = endedThread(THREAD_ID, ["First request", "Second request"]);
      const [first, second] = stale.runs;
      assert.isDefined(first);
      assert.isDefined(second);
      const saved = {
        threadId: THREAD_ID,
        runId: first.id,
        name: "Saved feature",
        status: "Saved status",
        workRef: null,
        generatedAt: "2026-12-08T00:00:00.000Z",
      };
      yield* fileSystem.writeFileString(
        fixture.cachePath,
        JSON.stringify([{ projectId: PROJECT_ID, summary: saved }]),
      );
      const runningId = ThreadId.make("thread:running");
      const running = endedThread(runningId, ["Running request"]);
      yield* fixture.putThread({
        ...running,
        shell: { ...running.shell, activeRunId: running.shell.latestRunId },
      });
      yield* fixture.putThread(
        endedThread(ThreadId.make("thread:settled"), ["Settled request"], {
          settledOverride: "settled",
          settledAt: NOW,
        }),
      );
      yield* fixture.putThread(stale);

      const service = yield* fixture.startService;
      const emissions = yield* fixture.subscribe(service);
      assert.deepEqual(yield* Queue.take(emissions), [saved]);
      assert.deepEqual(
        (yield* Queue.take(emissions)).map((summary) => [summary.runId, summary.name]),
        [[second.id, "Feature 1"]],
      );
      yield* service.drain;
      assert.equal(fixture.requests.length, 1);
      assert.deepEqual(fixture.requests[0]?.previousSummary, {
        name: "Saved feature",
        status: "Saved status",
        workRef: null,
      });
    }).pipe(Effect.scoped),
  );
});
