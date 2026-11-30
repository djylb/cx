# cx

[English](../README.md)

cx 是给管理型 AI 代理用的任务调度工具。负责统筹的代理（Claude Code、Codex，或任何能执行 shell 的代理）用 cx 把任务交给本机或 SSH 主机上的工作代理和命令，跟进进度、回答它们的提问，并收回报告、Git 补丁和产物。使用者不需要学它的命令：管理代理会自己读本仓库的文档并操作它。

- 引擎：Codex、Claude Code、OpenCode，或普通命令和脚本。
- 主机：本机和任意 SSH 主机（Linux、macOS、Windows）。
- 隔离：作业在仓库快照上工作，改动以补丁形式带回，由你决定是否应用。
- 协同：后台作业、一个等待覆盖所有作业、追加回合、代理之间的提问、模块认领、用量和费用统计。

同一个 Go 二进制同时提供控制端（`cx`）和执行节点（`cx node`）。

## 使用

把下面这段话发给你正在用的 AI 代理：

```text
Clone https://github.com/djylb/cx and follow docs/agent-install.md to install it. Check the prerequisites, ask me which execution hosts and accounts to use, and get my approval before installing system tools. Then read docs/agent-guide.md and use cx to dispatch and manage work for me from now on.
```

代理会安装 cx、配置你选择的主机，之后就通过它分派和管理工作。

## 文档

- [安装](agent-install.md)：前置条件、主机、执行账户。
- [管理指南](agent-guide.md)：派发、跟进和收取结果。
- [参考](reference.md)：参数、默认值、引擎能力和退出码。

## 许可证

[Apache License 2.0](../LICENSE)
