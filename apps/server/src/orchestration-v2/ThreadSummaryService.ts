import {
  isListedThreadLineage,
  OrchestrationV2ThreadSummary,
  ProjectId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadSummaries,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import { formatThreadTitleContext } from "@t3tools/provider-core/server/threadTitleContext";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import { makeDrainableWorker } from "@t3tools/shared/DrainableWorker";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as ServerConfig from "../config.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

const CACHE_FILE_NAME = "thread-summaries.json";
// The first run names the work; the latest ones say where it stands.
const RECENT_RUNS = 3;

const CachedThreadSummary = Schema.Struct({
  projectId: ProjectId,
  summary: OrchestrationV2ThreadSummary,
});
type CachedThreadSummary = typeof CachedThreadSummary.Type;
const ThreadSummaryCacheFile = Schema.fromJsonString(Schema.Array(CachedThreadSummary));
const decodeCacheFile = Schema.decodeUnknownOption(ThreadSummaryCacheFile);
const encodeCacheFile = Schema.encodeSync(ThreadSummaryCacheFile);

type SummaryCache = ReadonlyMap<ThreadId, CachedThreadSummary>;

const sameEntry = (left: CachedThreadSummary, right: CachedThreadSummary) =>
  left.projectId === right.projectId &&
  left.summary.runId === right.summary.runId &&
  left.summary.name === right.summary.name &&
  left.summary.status === right.summary.status &&
  left.summary.workRef === right.summary.workRef;

const projectSummaries = (cache: SummaryCache, projectId: ProjectId) =>
  [...cache.values()]
    .filter((entry) => entry.projectId === projectId)
    .map((entry) => entry.summary)
    .toSorted((left, right) =>
      left.threadId < right.threadId ? -1 : left.threadId > right.threadId ? 1 : 0,
    );

const sameSummaries = (
  left: OrchestrationV2ThreadSummaries,
  right: OrchestrationV2ThreadSummaries,
) => left.length === right.length && left.every((summary, index) => summary === right[index]);

export class ThreadSummaryService extends Context.Service<
  ThreadSummaryService,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** The project's cached summaries now and after every change; refreshes stale active threads. */
    readonly subscribe: (projectId: ProjectId) => Stream.Stream<OrchestrationV2ThreadSummaries>;
    readonly drain: Effect.Effect<void>;
  }
>()("t3/orchestration-v2/ThreadSummaryService") {}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const textGeneration = yield* TextGeneration.TextGeneration;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;

  const cachePath = path.join(config.stateDir, CACHE_FILE_NAME);
  const loaded = yield* fileSystem.readFileString(cachePath).pipe(
    Effect.map((contents) => decodeCacheFile(contents)),
    Effect.orElseSucceed(() => Option.none()),
  );
  const store = yield* SubscriptionRef.make<SummaryCache>(
    new Map(
      Option.getOrElse(loaded, () => []).map((entry) => [entry.summary.threadId, entry] as const),
    ),
  );
  // Generation is not retried for a run whose summary already failed; its next run tries again.
  const failedRuns = new Map<ThreadId, RunId>();
  const persistLock = yield* Semaphore.make(1);

  // Writes the latest value under the lock, so the file never ends on an older one.
  const persist = Effect.fn("ThreadSummaryService.persist")(function* () {
    yield* persistLock.withPermit(
      SubscriptionRef.get(store).pipe(
        Effect.flatMap((cache) =>
          writeFileStringAtomically({
            filePath: cachePath,
            contents: encodeCacheFile([...cache.values()]),
          }),
        ),
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.catchTags({
          PlatformError: (cause) => Effect.logWarning("Thread summaries were not saved", { cause }),
        }),
      ),
    );
  });

  const setEntry = Effect.fn("ThreadSummaryService.setEntry")(function* (
    threadId: ThreadId,
    entry: CachedThreadSummary | undefined,
  ) {
    const changed = yield* SubscriptionRef.modifySome(store, (cache) => {
      const current = cache.get(threadId);
      if (entry === undefined ? current === undefined : current && sameEntry(current, entry)) {
        return [false, Option.none()];
      }
      const next = new Map(cache);
      if (entry === undefined) next.delete(threadId);
      else next.set(threadId, entry);
      return [true, Option.some(next)];
    });
    if (changed) yield* persist();
  });

  const generate = Effect.fn("ThreadSummaryService.generate")(function* (
    shell: OrchestrationV2ThreadShell,
    runId: RunId,
  ) {
    const project = yield* projects.get(shell.projectId);
    if (Option.isNone(project)) return;
    const { runs } = yield* threads.getThreadRecords(shell.id, ["runs"]);
    const latestRun = runs.find((run) => run.id === runId);
    if (latestRun === undefined || !ThreadManagementService.isTerminalRunStatus(latestRun.status)) {
      return;
    }
    const kept = runs
      .filter((run) => run.status !== "rolled_back")
      .toSorted((left, right) => left.ordinal - right.ordinal);
    const messageRunIds = [...new Set([...kept.slice(0, 1), ...kept.slice(-RECENT_RUNS)])].map(
      (run) => run.id,
    );
    if (messageRunIds.length === 0) return;
    const { messages } = yield* threads.getThreadRecords(shell.id, ["messages"], {
      messageRunIds,
      messageRoles: ["user", "assistant"],
    });
    const context = formatThreadTitleContext(messages.filter((message) => !message.streaming));
    if (context.message.length === 0) return;

    const settings = resolveProjectSettings(
      yield* serverSettings.getSettings,
      shell.projectId,
    ).settings;
    // Storage cleanup removes worktrees but keeps the path; CLIs cannot spawn in a missing cwd.
    const worktreePath = shell.worktreePath;
    const worktreeExists =
      worktreePath !== null &&
      (yield* fileSystem.exists(worktreePath).pipe(Effect.orElseSucceed(() => false)));
    const previous = (yield* SubscriptionRef.get(store)).get(shell.id)?.summary;
    const result = yield* textGeneration.generateThreadSummary({
      cwd: worktreeExists ? worktreePath : project.value.workspaceRoot,
      title: shell.title,
      message: context.message,
      ...(previous === undefined
        ? {}
        : {
            previousSummary: {
              name: previous.name,
              status: previous.status,
              workRef: previous.workRef,
            },
          }),
      modelSelection: settings.textGenerationModelSelection,
      projectId: shell.projectId,
    });
    failedRuns.delete(shell.id);
    yield* setEntry(shell.id, {
      projectId: shell.projectId,
      summary: {
        threadId: shell.id,
        runId,
        name: result.name,
        status: result.status,
        workRef: result.workRef,
        generatedAt: DateTime.formatIso(yield* DateTime.now),
      },
    });
  });

  const summarize = Effect.fn("ThreadSummaryService.summarize")(function* (threadId: ThreadId) {
    const shell = yield* threads.getThreadShell(threadId);
    if (shell === null || shell.archivedAt !== null || !isListedThreadLineage(shell.lineage)) {
      return yield* setEntry(threadId, undefined);
    }
    const runId = shell.latestRunId;
    // A running thread is summarized when that run ends.
    if (
      shell.activeRunId !== null ||
      runId === null ||
      (yield* SubscriptionRef.get(store)).get(threadId)?.summary.runId === runId ||
      failedRuns.get(threadId) === runId
    ) {
      return;
    }
    yield* generate(shell, runId).pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.sync(() => failedRuns.set(threadId, runId)).pipe(
              Effect.andThen(
                Effect.logWarning("Thread summary generation failed", { threadId, runId, cause }),
              ),
            ),
      ),
    );
  });

  const queued = new Set<ThreadId>();
  const worker = yield* makeDrainableWorker((threadId: ThreadId) =>
    Effect.sync(() => queued.delete(threadId)).pipe(
      Effect.andThen(summarize(threadId)),
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logWarning("Thread summary skipped", { threadId, cause }),
      ),
    ),
  );
  const enqueue = (threadId: ThreadId) =>
    Effect.suspend(() => {
      if (queued.has(threadId)) return Effect.void;
      // Removed when processing starts, so a change during generation queues the thread again.
      queued.add(threadId);
      return worker.enqueue(threadId);
    }).pipe(Effect.uninterruptible);

  // Runs for every domain event and only queues work, so it stays untraced.
  const handle = Effect.fnUntraced(function* (event: OrchestrationV2DomainEvent) {
    switch (event.type) {
      case "run.updated":
        if (
          ThreadManagementService.isTerminalRunStatus(event.payload.status) &&
          event.payload.status !== "rolled_back"
        ) {
          yield* enqueue(event.threadId);
        }
        return;
      case "thread.archived":
      case "thread.unarchived":
      case "thread.deleted":
        yield* enqueue(event.threadId);
        return;
      default:
        return;
    }
  });

  const warm = Effect.fn("ThreadSummaryService.warm")(
    function* (projectId: ProjectId) {
      const index = (yield* threads.listActiveShellIndex()).filter(
        (entry) => entry.projectId === projectId,
      );
      const cache = yield* SubscriptionRef.get(store);
      const activeIds = new Set(index.map((entry) => entry.id));
      // Archived or deleted threads whose removal never ran, as across a restart.
      const gone = [...cache.values()]
        .filter((entry) => entry.projectId === projectId && !activeIds.has(entry.summary.threadId))
        .map((entry) => entry.summary.threadId);
      const candidates = index
        .filter(
          (entry) => isListedThreadLineage(entry.lineage) && entry.settledOverride !== "settled",
        )
        .map((entry) => entry.id);
      const shells =
        candidates.length === 0
          ? []
          : (yield* threads.getShellSnapshot({
              location: "active",
              projectId,
              threadIds: candidates,
            })).threads;
      const stale = shells
        .filter(
          (shell) =>
            shell.activeRunId === null &&
            shell.latestRunId !== null &&
            cache.get(shell.id)?.summary.runId !== shell.latestRunId &&
            failedRuns.get(shell.id) !== shell.latestRunId,
        )
        .map((shell) => shell.id);
      yield* Effect.forEach([...gone, ...stale], enqueue, { discard: true });
    },
    (effect, projectId) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.interrupt
            : Effect.logWarning("Refreshing thread summaries failed", { projectId, cause }),
        ),
      ),
  );

  const start: ThreadSummaryService["Service"]["start"] = Effect.fn("ThreadSummaryService.start")(
    function* () {
      yield* forkParked(
        Stream.runForEach(threads.streamDomainEvents, handle).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Thread summary event stream failed", { cause }),
          ),
        ),
      );
    },
  );

  const subscribe: ThreadSummaryService["Service"]["subscribe"] = (projectId) =>
    Stream.merge(
      Stream.fromEffectDrain(warm(projectId)),
      SubscriptionRef.changes(store).pipe(
        Stream.map((cache) => projectSummaries(cache, projectId)),
        Stream.changesWith(sameSummaries),
      ),
    );

  return ThreadSummaryService.of({ start, subscribe, drain: worker.drain });
});

export const layer = Layer.effect(ThreadSummaryService, make);
