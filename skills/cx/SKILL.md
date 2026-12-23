---
name: cx
description: Dispatch, monitor, steer, and collect cx agent or command jobs on local and configured SSH hosts.
---

# Manage cx jobs

Read the quick reference at the top of `docs/agent-guide.md` in the cx checkout first, and its other sections as you need them. Use `docs/agent-install.md` to set up cx and `docs/reference.md` for defaults and engine capabilities.

Choose the execution host, inputs, engine, sandbox, and deadlines. Select each child agent’s model and reasoning effort for its task using the host’s model catalogue. Use lower effort for routine changes, deeper reasoning for complex design or review, and command jobs for deterministic checks. Keep one background `cx wait --any --timeout 55m` per session: it returns one event for any of your jobs; handle it (`cx show`, `cx result`, `cx say`), then start it again (before the first start, check `cx ls --brief` for jobs that already finished). Never loop over `cx status`, `cx result`, `cx ls` or `cx tail` with `sleep`; for a single job use `cx wait --job JOB --timeout 55m`. Review the patch before applying it. For multi-turn changes, follow the guide's instructions for applying only the turns you still need.
Keep the context layers current: record durable rules and host facts as you learn them, and judge memory proposals that agents send.
When several agents need the same information (progress, proposals, decisions), use project channels (`cx chat post|read|wait|forward`, `cx wait --any --chat CHANNEL`) instead of relaying messages one by one; see the guide's channel section.
