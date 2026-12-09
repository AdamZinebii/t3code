import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";

import { cn } from "../../lib/utils";
import {
  useDelegatedUnderParent,
  useQuietThreadShells,
  useServerConfigs,
} from "../../state/entities";
import { useConnectedEnvironmentIds } from "../../state/environments";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { buildThreadRouteParams } from "../../threadRoutes";
import { useSnoozeWakeClock } from "../Sidebar.logic";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import { ThreadDetailsSection } from "./ThreadDetailsSection";
import { resolveWorkingOnFeatures, type WorkingOnState } from "./threadWorkingOn.logic";

const STATE_DOT_CLASS: Record<WorkingOnState, string> = {
  attention: "bg-warning",
  working: "bg-info",
  idle: "bg-muted-foreground/40",
};

const STATE_LABEL: Record<WorkingOnState, string> = {
  attention: "Needs you",
  working: "Working",
  idle: "Idle",
};

/** Every feature in progress in the project, two lines each, with this chat's feature first. */
export function ThreadWorkingOnPanel(props: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
}) {
  const navigate = useNavigate();
  // Without the capability, rows show each thread's title and latest message instead.
  const summariesSupported = useServerConfigs().get(props.environmentId)?.threadSummaries === true;
  const { data: summaries, error } = useEnvironmentQuery(
    summariesSupported
      ? orchestrationEnvironment.v2.threadSummaries({
          environmentId: props.environmentId,
          input: { projectId: props.projectId },
        })
      : null,
  );
  const connected = useConnectedEnvironmentIds().includes(props.environmentId);
  const allShells = useQuietThreadShells();
  const delegatedUnderParent = useDelegatedUnderParent();
  const nowMs = useSnoozeWakeClock(allShells);
  const features = resolveWorkingOnFeatures({
    environmentId: props.environmentId,
    shells: allShells.filter(
      (shell) => shell.environmentId === props.environmentId && shell.projectId === props.projectId,
    ),
    summaries,
    currentThreadId: props.threadId,
    delegatedUnderParent,
    now: new Date(nowMs).toISOString(),
  });
  // Ungrouped fallback rows would regroup as soon as the first summaries arrive. An unreachable
  // environment sends none, so it keeps the fallback rows.
  const loading = summariesSupported && connected && summaries === null && error === null;

  return (
    <ThreadDetailsSection
      headingId="thread-details-working-on-heading"
      title="Working on"
      actions={
        !loading && features.length > 0 ? (
          <span className="text-xs tabular-nums text-muted-foreground">{features.length}</span>
        ) : null
      }
    >
      {loading || features.length === 0 ? (
        <p className="m-0 px-2.5 py-1.5 text-xs text-muted-foreground">
          {loading ? "Loading" : "No active chats"}
        </p>
      ) : (
        // ScrollArea's max-height viewport measures badly inside this scrolling panel.
        <ul
          data-thread-working-on-panel
          className="m-0 max-h-[18rem] list-none overflow-y-auto overscroll-contain p-0"
        >
          {features.map((feature) => (
            <li key={feature.key} className="flex rounded-lg">
              <Tooltip>
                <TooltipTrigger
                  delay={200}
                  render={
                    <ThreadDetailsControl
                      size="sm"
                      variant="ghost"
                      part="row"
                      multiline
                      aria-current={feature.current ? "true" : undefined}
                      onClick={() =>
                        void navigate({
                          to: "/$environmentId/$threadId",
                          params: buildThreadRouteParams(
                            scopeThreadRef(props.environmentId, feature.threadId),
                          ),
                        })
                      }
                    />
                  }
                >
                  <span
                    className={cn(
                      "size-1.5 shrink-0 self-start mt-[5px] rounded-full",
                      STATE_DOT_CLASS[feature.state],
                    )}
                  >
                    <span className="sr-only">{STATE_LABEL[feature.state]}</span>
                  </span>
                  <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                    <span className="flex min-w-0 items-baseline gap-1">
                      <span className="min-w-0 truncate text-sm font-medium leading-4 text-foreground/85">
                        {feature.name}
                      </span>
                      {feature.chatCount > 1 ? (
                        <span className="shrink-0 text-2xs font-normal tabular-nums text-muted-foreground">
                          · {feature.chatCount} chats
                        </span>
                      ) : null}
                      {feature.current ? (
                        <span className="ms-auto shrink-0 ps-1 text-2xs font-normal text-muted-foreground">
                          This chat
                        </span>
                      ) : null}
                    </span>
                    <span className="truncate text-2xs font-normal leading-4 text-muted-foreground">
                      {feature.status}
                    </span>
                  </span>
                </TooltipTrigger>
                <TooltipPopup side="left">
                  <span className="block font-medium">{feature.name}</span>
                  <span className="block">{feature.status}</span>
                  <span className="block text-muted-foreground">
                    {[
                      STATE_LABEL[feature.state],
                      feature.workRef,
                      feature.chatCount > 1 ? `${feature.chatCount} chats` : null,
                    ]
                      .filter(Boolean)
                      .join(" · ")}
                  </span>
                </TooltipPopup>
              </Tooltip>
            </li>
          ))}
        </ul>
      )}
    </ThreadDetailsSection>
  );
}
