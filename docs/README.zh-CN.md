# cx

[English](../README.md)

**让你常用的 AI 在多台机器上分派和跟进开发任务。**

你在原来的 AI 对话里提出需求，例如实现改动、运行测试或审查代码。AI 通过终端工具操作 cx，把作业派到你配置的机器上，并在同一个对话里汇报结果。

[快速上手](#快速上手) · [架构](#架构) · [作业流程](#作业流程) · [文档](#文档)

## 快速上手

**把这段话发给能在你的开发环境中执行 shell 命令的 AI。**

```text
请帮我从 https://github.com/djylb/cx 配置 cx。
阅读 docs/agent-install.md 和 docs/agent-guide.md。
先问我在哪台主机、用哪个账户执行。安装系统工具前先征得我的同意。
跑一个测试作业验证配置，然后用 cx 管理我在这个对话里交办的任务。
```

配置完成后，可以先试一次只读审查。

> 请用 cx 派一个工作代理审查我当前未提交的改动。只读审查，把发现的问题汇总到这个对话里。

## 架构

```mermaid
---
config:
  flowchart:
    wrappingWidth: 400
---
flowchart TB
    user(["你 · 开发需求"])
    manager["能调用终端工具的 GUI AI<br/>Codex Desktop · Claude Desktop · Cursor"]
    cx["cx · 分布式作业运行时<br/>任务派发 · 消息通信 · 作业状态 · 源码快照 · 验收检查"]
    mac["macOS<br/>Claude Code"]
    linux["Linux<br/>Codex"]
    win["Windows<br/>OpenCode"]

    user --> manager
    manager -->|"通过工具调用 cx CLI"| cx
    cx --> mac
    cx --> linux
    cx --> win

    classDef runtime fill:#0f514c,stroke:#21a69a,color:#fff,stroke-width:2px;
    class cx runtime;
```

图里的 AI 应用和引擎搭配是示例。在控制端所在机器上执行时，cx 启动节点进程。远端节点通过 SSH 调用。节点可以运行代理、普通命令和脚本。

## 作业流程

1. **派发。** AI 选择执行主机。快照作业在独立工作区运行，可以带上一个或多个仓库的未提交改动。
2. **跟进。** AI 等待各主机的作业事件、回答提问或追加指令。统筹 AI 关闭后，已启动的作业仍可在节点运行。
3. **交付。** AI 收取报告、产物、补丁及验收结果（如有），审查补丁后再应用到源工作区。

## 文档

| 指南 | 内容 |
| --- | --- |
| [安装](agent-install.md) | 控制端、执行账户、SSH 主机和冒烟检查 |
| [管理指南](agent-guide.md) | 派发、作业事件、后续回合及补丁交付 |
| [参考](reference.md) | 主机和项目配置、引擎能力及退出码 |

## 许可证

[Apache License 2.0](../LICENSE)
