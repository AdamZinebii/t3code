import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import { buildThreadSummaryPrompt, sanitizeThreadSummary } from "./textGenerationPrompts.ts";
import { normalizeCliError } from "./textGenerationUtils.ts";

const decodeThreadSummaryOutput = Schema.decodeSync(
  buildThreadSummaryPrompt({ title: "Thread title", message: "" }).outputSchema,
);

describe("normalizeCliError", () => {
  it("does not expose CLI failure details in the public error message", () => {
    const result = normalizeCliError(
      "codex",
      "generateCommitMessage",
      new Error("request failed with access_token=secret-token"),
      "Failed to generate a commit message",
    );

    expect(result.detail).toBe("Failed to generate a commit message");
    expect(result.message).not.toContain("secret-token");
  });
});

describe("sanitizeThreadSummary", () => {
  const previousSummary = { name: "Threads notice card", status: "Drafting", workRef: null };

  it.each([
    {
      case: "strips wrapping quotes and the trailing period, and normalizes a PR",
      generated: {
        name: '"Updates list rollback"',
        status: "`PR #4821 ready; waiting for review.`\nMore detail",
        workRef: " PR #4821 ",
      },
      expected: {
        name: "Updates list rollback",
        status: "PR #4821 ready; waiting for review",
        workRef: "#4821",
      },
    },
    {
      case: "truncates long lines on a word boundary and turns an empty workRef into null",
      generated: {
        name: "Threads notice card headline and preparation rewrite",
        status:
          "Host tests pass; PR #4821 marked ready; waiting on review from both bots and the maintainers",
        workRef: "",
      },
      expected: {
        name: "Threads notice card headline and…",
        status: "Host tests pass; PR #4821 marked ready; waiting on review from both bots and…",
        workRef: null,
      },
    },
    {
      case: "keeps the previous name when none is returned and drops a free-text workRef",
      generated: { name: "  ", status: "Waiting on owner", workRef: "none" },
      expected: { name: "Threads notice card", status: "Waiting on owner", workRef: null },
    },
    {
      case: "uppercases an issue key",
      generated: { name: "Notice card", status: "Merged", workRef: "'eng-123'" },
      expected: { name: "Notice card", status: "Merged", workRef: "ENG-123" },
    },
  ])("$case", ({ generated, expected }) => {
    expect(sanitizeThreadSummary(generated, { title: "Thread title", previousSummary })).toEqual(
      expected,
    );
  });

  it("decodes a reply that omits workRef", () => {
    expect(decodeThreadSummaryOutput({ name: "Notice card", status: "Merged" })).toEqual({
      name: "Notice card",
      status: "Merged",
      workRef: null,
    });
  });
});
