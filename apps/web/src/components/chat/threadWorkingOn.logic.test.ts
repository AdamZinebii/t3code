import {
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadSummary,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { makeThreadFixture, type ThreadFixtureOverrides } from "../../test-fixtures";
import { normalizeWorkRef, resolveWorkingOnFeatures } from "./threadWorkingOn.logic";

const environmentId = EnvironmentId.make("environment-local");
const now = "2026-03-09T12:00:00.000Z";
const running = {
  status: "running" as const,
  activeRunId: RunId.make("run-live"),
  providerInstanceId: ProviderInstanceId.make("codex"),
  providerName: "Codex",
  lastError: null,
  updatedAt: "2026-03-09T10:00:00.000Z",
};

function thread(id: string, minute: number, overrides: ThreadFixtureOverrides = {}) {
  return makeThreadFixture({
    id: ThreadId.make(id),
    environmentId,
    projectId: ProjectId.make("project-1"),
    title: `Title ${id}`,
    latestUserMessageAt: `2026-03-09T10:${String(minute).padStart(2, "0")}:00.000Z`,
    ...overrides,
  });
}

function summary(id: string, workRef: string | null, name = `Feature ${id}`) {
  return {
    threadId: ThreadId.make(id),
    runId: RunId.make(`run-${id}`),
    name,
    status: `Status ${id}`,
    workRef,
    generatedAt: "2026-03-09T11:00:00.000Z",
  } satisfies OrchestrationV2ThreadSummary;
}

function subagentOf(id: string, parent: string) {
  return thread(id, 59, {
    lineage: {
      rootThreadId: ThreadId.make(parent),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  });
}

function resolve(
  shells: ReadonlyArray<ReturnType<typeof thread>>,
  summaries: ReadonlyArray<OrchestrationV2ThreadSummary> | null,
  currentThreadId: string,
) {
  return resolveWorkingOnFeatures({
    environmentId,
    shells,
    summaries,
    currentThreadId: ThreadId.make(currentThreadId),
    delegatedUnderParent: new Set(),
    now,
  });
}

describe("normalizeWorkRef", () => {
  it.each([
    [" eng-123 ", "ENG-123"],
    ["https://linear.app/acme/issue/eng-123/working-on", "ENG-123"],
    ["#4821", "#4821"],
    ["PR 4821", "#4821"],
    ["pull request #4821", "#4821"],
    ["https://github.com/acme/app/pull/4821/files", "#4821"],
    ["release notes", "release notes"],
    ["  ", null],
    [null, null],
  ])("normalizes %o to %o", (input, expected) => {
    expect(normalizeWorkRef(input)).toBe(expected);
  });
});

describe("resolveWorkingOnFeatures", () => {
  it("lists only the threads the sidebar shows as active or pinned", () => {
    const features = resolve(
      [
        thread("active", 1),
        thread("pinned", 2, { pinnedAt: "2026-03-09T09:00:00.000Z" }),
        thread("settled", 3, { settledOverride: "settled" }),
        thread("snoozed", 4, {
          snoozedUntil: "2026-03-10T00:00:00.000Z",
          snoozedAt: "2026-03-09T11:00:00.000Z",
        }),
        thread("woke", 5, {
          snoozedUntil: "2026-03-09T11:30:00.000Z",
          snoozedAt: "2026-03-09T11:00:00.000Z",
        }),
        thread("archived", 6, { archivedAt: "2026-03-09T11:00:00.000Z" }),
        thread("deleted", 7, { deletedAt: "2026-03-09T11:00:00.000Z" }),
        subagentOf("subagent", "active"),
      ],
      null,
      "active",
    );
    expect(features.map((feature) => feature.threadId)).toEqual(["active", "woke", "pinned"]);
  });

  it("groups threads naming the same issue or pull request, with the latest thread's lines", () => {
    const features = resolve(
      [
        thread("older", 1, { hasPendingApprovals: true }),
        thread("newer", 5, { runtime: running }),
        thread("pr-a", 2),
        thread("pr-b", 3),
        thread("solo", 4),
      ],
      [
        summary("older", "eng-123", "Old name"),
        summary("newer", "ENG-123", "Working on panel"),
        summary("pr-a", "#4821"),
        summary("pr-b", "https://github.com/acme/app/pull/4821"),
        summary("solo", null),
      ],
      "solo",
    );
    expect(
      features.map(({ key, name, status, threadId, threadIds, chatCount, state, workRef }) => ({
        key,
        name,
        status,
        threadId,
        threadIds,
        chatCount,
        state,
        workRef,
      })),
    ).toEqual([
      {
        key: "thread:solo",
        name: "Feature solo",
        status: "Status solo",
        threadId: "solo",
        threadIds: ["solo"],
        chatCount: 1,
        state: "idle",
        workRef: null,
      },
      {
        key: "ref:ENG-123",
        name: "Working on panel",
        status: "Status newer",
        threadId: "newer",
        threadIds: ["newer", "older"],
        chatCount: 2,
        state: "attention",
        workRef: "ENG-123",
      },
      {
        key: "ref:#4821",
        name: "Feature pr-b",
        status: "Status pr-b",
        threadId: "pr-b",
        threadIds: ["pr-b", "pr-a"],
        chatCount: 2,
        state: "idle",
        workRef: "#4821",
      },
    ]);
  });

  it("falls back to the title and the first line of the latest message without a summary", () => {
    const base = thread("plain", 1, { runtime: running });
    const withMessage = {
      ...base,
      source: {
        ...base.source,
        latestVisibleMessage: {
          id: MessageId.make("message-1"),
          role: "assistant" as const,
          text: "\n## Tests pass on the branch\nDetails follow.",
          updatedAt: DateTime.makeUnsafe("2026-03-09T10:02:00.000Z"),
        },
      },
    };
    const silent = thread("silent", 2);
    const failed = { ...running, status: "failed" as const, lastError: "Provider crashed" };
    const limited = thread("limited", 3, {
      runtime: { ...failed, lastError: "Plan limit reached", lastErrorClass: "usage_limit" },
    });
    expect(
      resolve(
        [withMessage, silent, limited, thread("failed", 4, { runtime: failed })],
        [],
        "plain",
      ).map(({ name, status, state }) => ({ name, status, state })),
    ).toEqual([
      { name: "Title plain", status: "Tests pass on the branch", state: "working" },
      { name: "Title failed", status: "No summary yet", state: "attention" },
      { name: "Title limited", status: "No summary yet", state: "attention" },
      { name: "Title silent", status: "No summary yet", state: "idle" },
    ]);
  });

  // The server keeps no summary for a settled thread, so a settled current thread marks nothing.
  it.each([
    { current: "b", expected: ["b", "c", "a"], marked: ["b"] },
    { current: "subagent", expected: ["a", "c", "b"], marked: ["a"] },
    { current: "settled", expected: ["c", "b", "a"], marked: [] },
    { current: "missing", expected: ["c", "b", "a"], marked: [] },
  ])("marks and leads with the current feature: $current", ({ current, expected, marked }) => {
    const features = resolve(
      [
        thread("a", 1),
        thread("b", 2),
        thread("c", 3),
        subagentOf("subagent", "a"),
        thread("settled", 9, { settledOverride: "settled" }),
      ],
      [summary("c", "eng-1")],
      current,
    );
    expect(features.map((feature) => feature.threadId)).toEqual(expected);
    expect(
      features.filter((feature) => feature.current).map((feature) => feature.threadId),
    ).toEqual(marked);
  });
});
