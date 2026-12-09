import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { effectiveSnoozed } from "@t3tools/client-runtime/state/thread-settled";
import { isShownUnderParent } from "@t3tools/client-runtime/state/threads";
import type { EnvironmentId, OrchestrationV2ThreadSummary, ThreadId } from "@t3tools/contracts";

import { resolveSidebarRowThreadId, resolveSidebarThreadStatus } from "../Sidebar.logic";

export type WorkingOnState = "attention" | "working" | "idle";

export interface WorkingOnFeature {
  readonly key: string;
  readonly workRef: string | null;
  readonly name: string;
  readonly status: string;
  /** The feature's most recently active thread, which its row opens. */
  readonly threadId: ThreadId;
  readonly threadIds: ReadonlyArray<ThreadId>;
  readonly chatCount: number;
  readonly state: WorkingOnState;
  readonly current: boolean;
}

const NO_SUMMARY_STATUS = "No summary yet";
const ISSUE_KEY = /^[a-z][a-z0-9]*-\d+$/i;
const ISSUE_URL = /\/issue\/([a-z][a-z0-9]*-\d+)(?:[/?#]|$)/i;
const PULL_REQUEST = /^(?:(?:pr|pull request)\s*)?#?\s*(\d+)$/i;
const PULL_REQUEST_URL = /\/pulls?\/(\d+)(?:[/?#]|$)/i;
const MARKDOWN_BLOCK_PREFIX = /^(?:[#>*-]+\s+)+/;

/** One spelling per issue or pull request, so threads naming it differently still group. */
export function normalizeWorkRef(workRef: string | null | undefined): string | null {
  const ref = workRef?.trim() ?? "";
  if (ref === "") return null;
  const pullRequest = PULL_REQUEST.exec(ref) ?? PULL_REQUEST_URL.exec(ref);
  if (pullRequest) return `#${pullRequest[1]}`;
  const issue = ISSUE_KEY.test(ref) ? ref : ISSUE_URL.exec(ref)?.[1];
  return issue === undefined ? ref : issue.toUpperCase();
}

function featureKey(threadId: ThreadId, workRef: string | null): string {
  return workRef === null ? `thread:${threadId}` : `ref:${workRef}`;
}

function isWorkingOnThread(
  shell: EnvironmentThreadShell,
  now: string,
  delegatedUnderParent: ReadonlySet<string>,
): boolean {
  return (
    shell.archivedAt === null &&
    shell.deletedAt === null &&
    shell.settledOverride !== "settled" &&
    !isShownUnderParent(
      { environmentId: shell.environmentId, threadId: shell.id },
      shell.lineage,
      delegatedUnderParent,
    ) &&
    !effectiveSnoozed(shell, { now })
  );
}

function threadState(shell: EnvironmentThreadShell): WorkingOnState {
  const status = resolveSidebarThreadStatus(shell);
  if (status === "approval" || status === "input" || status === "request") return "attention";
  if (status === "preparing" || status === "working" || status === "waiting") return "working";
  return "idle";
}

// Streaming leaves latestUserMessageAt alone, so the order holds while agents work.
function activeAtMs(shell: EnvironmentThreadShell): number {
  return Date.parse(shell.latestUserMessageAt ?? shell.updatedAt) || 0;
}

function fallbackStatus(shell: EnvironmentThreadShell): string {
  const text = shell.source.latestVisibleMessage?.text.trim() ?? "";
  return text.split("\n", 1)[0]?.replace(MARKDOWN_BLOCK_PREFIX, "").trim() || NO_SUMMARY_STATUS;
}

/**
 * The project's features in progress: its listed threads the sidebar shows as active or pinned,
 * grouped by the issue or pull request their summaries name. The current thread's feature leads.
 */
export function resolveWorkingOnFeatures(input: {
  readonly environmentId: EnvironmentId;
  readonly shells: ReadonlyArray<EnvironmentThreadShell>;
  readonly summaries: ReadonlyArray<OrchestrationV2ThreadSummary> | null | undefined;
  readonly currentThreadId: ThreadId;
  readonly delegatedUnderParent: ReadonlySet<string>;
  readonly now: string;
}): ReadonlyArray<WorkingOnFeature> {
  const summaries = new Map(input.summaries?.map((summary) => [summary.threadId, summary]));
  const workRefOf = (threadId: ThreadId) => normalizeWorkRef(summaries.get(threadId)?.workRef);
  const groups = new Map<string, EnvironmentThreadShell[]>();
  for (const shell of input.shells) {
    if (!isWorkingOnThread(shell, input.now, input.delegatedUnderParent)) continue;
    const key = featureKey(shell.id, workRefOf(shell.id));
    const group = groups.get(key);
    if (group === undefined) groups.set(key, [shell]);
    else group.push(shell);
  }

  // A subagent or side chat counts as its listed ancestor. A current thread that is settled
  // still marks the feature its summary names.
  const rowThreadId = resolveSidebarRowThreadId(
    input.currentThreadId,
    input.environmentId,
    input.shells,
  );
  const currentKey = featureKey(rowThreadId, workRefOf(rowThreadId));

  return [...groups]
    .map(([key, threads]) => {
      const ordered = threads.toSorted((left, right) => activeAtMs(right) - activeAtMs(left));
      const latest = ordered[0]!;
      const summary = summaries.get(latest.id);
      const states = new Set(threads.map(threadState));
      const feature: WorkingOnFeature = {
        key,
        workRef: workRefOf(latest.id),
        name: summary?.name.trim() || latest.title,
        status: summary?.status.trim() || fallbackStatus(latest),
        threadId: latest.id,
        threadIds: ordered.map((thread) => thread.id),
        chatCount: threads.length,
        state: states.has("attention") ? "attention" : states.has("working") ? "working" : "idle",
        current: key === currentKey,
      };
      return { feature, activeAt: activeAtMs(latest) };
    })
    .toSorted(
      (left, right) =>
        Number(right.feature.current) - Number(left.feature.current) ||
        right.activeAt - left.activeAt ||
        left.feature.key.localeCompare(right.feature.key),
    )
    .map(({ feature }) => feature);
}
