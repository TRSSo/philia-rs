# philia-rs

菲莉娅通用聊天应用接口标准（[PhiliaDocs](https://github.com/TRSSo/PhiliaDocs)）的 Rust 实现，与 TypeScript 版 [TRSSo/Philia](https://github.com/TRSSo/Philia) 保持协议语义与底层 RPC 帧格式兼容。

## Workspace 架构

| Crate | 说明 |
| --- | --- |
| `philia-rs` (root) | 统一库重导出、交互式 TUI 项目与插件管理器及 `philia-rs` 命令行程序（`tui` / `run` / `start` / `stop` / `plugin` / `tty` / `list` / `check`） |
| `crates/philia-util` | 通用错误类型、YAML 配置存储（默认值合并与 `keep` 覆盖）、分类日志与钩子、TCP/IPv6 地址解析、二进制与 URL 资源读取、`ModeMatch` 匹配器 |
| `crates/philia-connect` | 字节级兼容的异步双向 RPC 通信引擎：4 字节大端分帧 TCP / Linux 抽象命名空间 UDS / macOS UDS / Windows Named Pipe、`tokio-tungstenite` WebSocket、`axum` HTTP（支持 Bearer 鉴权与 `?id=...&async` `202 Accepted` 异步轮询），内置 `JSON`/`MsgPack`（含 `bin` 二进制自适应解码）与 `CRC32`/`MD5`/`SHA256`/`SHA3-512`/`GZIP`/`ZSTD` 方向协商、慢调用自动 `Async` 确认、空闲心跳、请求缓存与断线重连 |
| `crates/philia-protocol` | 通用 Philia 协议消息段（支持字符串/单段/数组多态消息）、联系人（`Contact.GroupMember` 与 `event.user` 同步）、浮点/整数时间戳、事件、`PhiliaApi` 特征、`RpcApiClient` / `dispatch_api_call` 动态桥接、分层 `EventRouter` 事件总线及 `TTY` 实现端 |
| `crates/philia-onebot` | OneBot v11 应用端与实现端完整双向适配（正向/反向 WebSocket、Bearer 鉴权、单遍防二次反转义注入 CQ 码编解码器、群与成员缓存、动作错误码与标准扩展 API 转换） |
| `crates/philia-milky` | Milky 1.3 协议实现端与双向消息/事件/API 转换器（HTTP `/api/*` + `/event` WebSocket、Markdown 消息段、ID 编解码与群文件/公告/回应支持） |
| `crates/philia-oicq` | OICQ / ICQQ 兼容层（`OicqClient`、`Friend`、`Group`、`Member`、`Gfs` 群文件系统、20+ 消息元素互转与多级事件冒泡） |
| `crates/philia-plugin` | 插件系统与应用宿主（`PluginBuilder`、前缀/多指令/正则匹配、带重复调用保护的有序中间件、`set`/`once`/`wait_next` 事件钩子、可干净取消的定时任务） |
| `crates/philia-project` | 项目配置校验与构建器、通知与环形缓冲日志管理器（`NoticeManager` / `LoggerManager`）、`<project_dir>/Manager` 实时 RPC 管理服务与客户端、`plugin/` 及 `plugins/` 下 Rust 与 TypeScript 插件统一发现/脚手架/构建/进程托管（`ExternalPluginProject`） |

## 构建与测试

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## CLI 与 TUI 用法

```bash
philia-rs --help
philia-rs tui
philia-rs list .
philia-rs check path/to/config.yml
philia-rs plugin list
philia-rs plugin new my-rust-app --role app
philia-rs plugin build my-rust-app
philia-rs start Project/App/my-rust-app
philia-rs stop Project/App/my-rust-app
philia-rs run Project/Impl/MyBot
philia-rs tty --dir Project/TTY
```

## 开源许可

[LGPL-3.0-only](./LICENSE)
