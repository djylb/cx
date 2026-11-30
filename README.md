<div align="center">

# cx

**Turn your machines into a distributed development environment for your AI.**

Let the AI you already use put the computing power, native environments and coding agents of all your machines to work, without changing your AI client or your workflow.

[简体中文](docs/README.zh-CN.md) · [Quick start](#quick-start) · [Why cx](#why-cx) · [Architecture](#architecture) · [Documentation](#documentation)

</div>

---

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

## Why cx?

Software development needs more than code generation, whatever the size of the project. Building, testing, debugging, benchmarking and reviewing changes take computing time, and the work often spans several repositories and operating systems.

cx grew out of that work: machines in different places, from the same rack to different regions, and a managing AI on a laptop that can go offline at any moment. It is developed with cx itself and used every day on multi-repository, multi-language projects, and what the agents using it run into decides what changes next.

| | |
| --- | --- |
| **Distributed computing** | Send builds, test suites, benchmarks, debugging and development work to whichever machines are free. |
| **Native agents** | Run Codex, Claude Code and OpenCode on each host with that host's own client, account and toolchain, or run plain commands and scripts. |
| **Consistent snapshots** | Ship several repositories at once, uncommitted changes included, without committing or pushing anything. |
| **Efficient transfer** | Git-object-level incremental transfer, compression, resumable uploads and downloads, and SSH relays: fast on a local network, dependable across long-distance or unstable links. |
| **Asynchronous by design** | Jobs keep running on their hosts when the managing AI disconnects; it picks up every event when it returns. |
| **Reliable delivery** | Incremental Git patches per turn, reports, artifacts and independent acceptance checks. A running job can be refreshed onto a newer baseline with a three-way merge. |
| **Agent communication** | Direct messages, asynchronous questions, persistent project channels for group discussion, and a decision history. |
| **AI-directed orchestration** | No fixed agent roles, workflows or central server. Your AI decides how to split, run and review the work. |

cx provides the mechanisms. Your AI decides how to use them.

> **A typical setup.** You develop on a MacBook. Linux servers handle the expensive builds and benchmarks, a Windows machine chases platform-specific failures, and servers in other regions test real-world network behaviour. Your AI coordinates all of it through cx, whether the machines share a LAN or sit in different regions, and the work carries on while the laptop is closed.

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

The client and engine names are examples. One Go binary is both the controller (`cx`) and the node (`cx node`): cx starts a node process for jobs on the controller machine and reaches remote nodes over SSH, optionally through relays. Nodes keep each job's state and run it on their own, so there is no server to deploy.

## Job workflow

1. **Dispatch.** The AI assigns work to a host. A snapshot job works in a separate checkout and can include uncommitted changes from one or more repositories.
2. **Follow up.** The AI waits for job events across hosts, answers questions, and sends follow-up instructions. Registered jobs can keep running while the controller is away.
3. **Deliver.** The AI collects reports, artifacts, patches, and any configured acceptance results. It reviews patches before applying them to the source checkout.

## Design principles

| Principle | Meaning |
| --- | --- |
| **AI-first** | An AI agent is the primary operator; the guides are written for it. |
| **Network-aware** | Transfers send only what changed and resume after interruptions, on any link. |
| **Async-first** | Nothing requires the managing side to stay online. |
| **Native execution** | Real operating systems, real toolchains, the agents' own clients. |
| **Unopinionated** | No prescribed way to organise development. |
| **Mechanism over policy** | cx carries out decisions; the AI makes them. |
| **Feedback-driven** | Features come from real projects and from what agents report while using cx. |

## Documentation

| Guide | What it covers |
| --- | --- |
| [Installation](docs/agent-install.md) | Controller, execution accounts, SSH hosts, and smoke checks |
| [Manager guide](docs/agent-guide.md) | Dispatch, job events, follow-up turns, and patch delivery |
| [Reference](docs/reference.md) | Host and project settings, engine capabilities, and exit codes |

## License

[Apache License 2.0](LICENSE)
