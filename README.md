# cx

[简体中文](docs/README.zh-CN.md)

**Let your AI coordinate development work across your machines.**

Tell your usual AI what to build, test, or review. The AI operates cx through its terminal tools, dispatches jobs to your configured machines, and brings the results back to the same conversation.

[Quick start](#quick-start) · [Architecture](#architecture) · [Job workflow](#job-workflow) · [Documentation](#documentation)

## Quick start

**Paste this into an AI app that can run shell commands in your development environment.**

```text
Help me set up cx from https://github.com/djylb/cx.
Read docs/agent-install.md and docs/agent-guide.md.
Ask which host and account to use, and ask before installing system tools.
Verify the setup with a test job, then use cx for work I delegate in this chat.
```

Once setup is ready, try a read-only task.

> Use cx to have a worker review my current uncommitted changes. Keep the review read-only and summarize the findings here.

## Architecture

```mermaid
---
config:
  flowchart:
    wrappingWidth: 400
---
flowchart TB
    user(["You · Development request"])
    manager["AI app with terminal access<br/>Codex Desktop · Claude Desktop · Cursor"]
    cx["cx · Distributed execution runtime<br/>Dispatch · Messaging · Job state · Snapshots · Acceptance checks"]
    mac["macOS<br/>Claude Code"]
    linux["Linux<br/>Codex"]
    win["Windows<br/>OpenCode"]

    user --> manager
    manager -->|"Tool call to the cx CLI"| cx
    cx --> mac
    cx --> linux
    cx --> win

    classDef runtime fill:#0f514c,stroke:#21a69a,color:#fff,stroke-width:2px;
    class cx runtime;
```

The client and engine names are examples. cx starts a node process for jobs on the controller machine and invokes remote nodes over SSH. Nodes can run agent jobs, commands, and scripts.

## Job workflow

1. **Dispatch.** The AI assigns work to a host. A snapshot job works in a separate checkout and can include uncommitted changes from one or more repositories.
2. **Follow up.** The AI waits for job events across hosts, answers questions, and sends follow-up instructions. Registered jobs can keep running while the controller is away.
3. **Deliver.** The AI collects reports, artifacts, patches, and any configured acceptance results. It reviews patches before applying them to the source checkout.

## Documentation

| Guide | What it covers |
| --- | --- |
| [Installation](docs/agent-install.md) | Controller, execution accounts, SSH hosts, and smoke checks |
| [Manager guide](docs/agent-guide.md) | Dispatch, job events, follow-up turns, and patch delivery |
| [Reference](docs/reference.md) | Host and project settings, engine capabilities, and exit codes |

## License

[Apache License 2.0](LICENSE)
