# Repository Agent Rules — StockAnalyzer

StockAnalyzer is a TW/US financial decision-support system. This file is the cross-agent authority;
tool-specific adapters import it and own no project rules.

## Read First

- Before continuing or scoping work, read `.ai/HANDOFF.md`; it records current and uncommitted state.
- Before reviewing, changing, running, or testing application, scanner, scheduler, cache, or report
  code, read `docs/agent/PROJECT_GUIDE.md`.
- For every CTA report, update or recalculation, follow `docs/agent/cta-research.md` by default.
- For CTA watch sessions or recovery on another computer, start with
  `docs/agent/cta-watch/RESTORE.md` even if the local handoff has not been restored.
- Before any code that calls Claude CLI or an LLM SDK, read `docs/agent/llm-usage.md`. Model, effort,
  timeout, and provider choices are prescribed there.
- Before changing a fetcher, data source, cache, fallback, market classification, panel, or date
  alignment, read `docs/agent/data-sources.md`.
- Before reopening tech-debt or won't-fix items, read `docs/project_review_and_roadmap.md` Part 1.

## Always-On Boundaries

- Correctness outranks convenience: this system influences financial decisions. Validate executable
  paths and fail loudly; never present an unverified experiment as a production-ready result.
- The user has authorized recurring Git synchronization for completed StockAnalyzer work.
  Validate, commit, merge and push it to GitHub `main`, then verify local and remote `main`
  match without asking again. Follow `docs/agent/PROJECT_GUIDE.md` under 「完成工作後同步本機與 GitHub」.
- Preserve scheduled data and unrelated user changes. Schedule changes, quota-consuming network
  calls and other external actions outside this Git workflow still require applicable authorization.
- `.bat` files are ASCII-only and CRLF. Preserve every tracked file's existing encoding and EOL.
- Never store credential values in the repository or `.ai/`.
- Keep current state in HANDOFF, history in `.ai/WORKLOG.md`, decisions in `.ai/DECISIONS.md`, and
  detailed durable rules in the routed guides instead of expanding this file.
