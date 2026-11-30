# cx

[简体中文](docs/README.zh-CN.md)

cx is a job dispatcher for managing AI agents. An agent that coordinates work (Claude Code, Codex or any other agent with a shell) uses cx to hand tasks to worker agents and commands on the local machine or SSH hosts, follow their progress, answer their questions, and collect reports, Git patches and artifacts. People do not need to learn its commands; the managing agent reads the guides in this repository and drives it.

- Engines: Codex, Claude Code, OpenCode, or plain commands and scripts.
- Hosts: the local machine and any SSH host (Linux, macOS, Windows).
- Isolation: jobs work on a snapshot of your repositories; changes come back as patches you apply.
- Coordination: background jobs, one wait for every job, follow-up turns, questions between agents, module claims, usage and cost.

One Go binary provides both the controller (`cx`) and the execution node (`cx node`).

## Use it

Paste this into the AI agent you work with:

```text
Clone https://github.com/djylb/cx and follow docs/agent-install.md to install it. Check the prerequisites, ask me which execution hosts and accounts to use, and get my approval before installing system tools. Then read docs/agent-guide.md and use cx to dispatch and manage work for me from now on.
```

The agent installs cx, sets up the hosts you choose, and from then on delegates work through it.

## Documentation

- [Installation](docs/agent-install.md): prerequisites, hosts, execution accounts.
- [Manager guide](docs/agent-guide.md): dispatching, following up and collecting results.
- [Reference](docs/reference.md): options, defaults, engine capabilities and exit codes.

## License

[Apache License 2.0](LICENSE)
