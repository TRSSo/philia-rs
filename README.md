# philia-rs

菲莉娅通用聊天应用接口标准（[PhiliaDocs](https://github.com/TRSSo/PhiliaDocs)）的 Rust 实现，与 TypeScript 版 [TRSSo/Philia](https://github.com/TRSSo/Philia) 保持协议语义与底层 RPC 帧格式兼容。

## Workspace 架构

| Crate | 说明 |
| --- | --- |
| `philia` (root) | 统一库重导出与 `philia` 命令行程序（`run` / `tty` / `list` / `check`） |
| `crates/philia-util` | 通用错误类型、YAML 配置存储（默认值合并与 `keep` 覆盖）、分类日志与钩子、TCP/IPv6 地址解析、二进制与 URL 资源读取、`ModeMatch` 匹配器 |
| `crates/philia-connect` | 字节级兼容的异步双向 RPC 通信引擎：4 字节大端分帧 TCP / Unix Domain Socket、`tokio-tungstenite` WebSocket、`axum` HTTP（支持 `?id=...&async` `202 Accepted` 异步轮询），内置 `JSON`/`MsgPack` 编码与 `CRC32`/`MD5`/`SHA256`/`SHA3-512`/`GZIP`/`ZSTD` 方向协商、请求缓存与断线重连 |
| `crates/philia-protocol` | 通用 Philia 协议消息段、联系人、事件、`PhiliaApi` 特征、`RpcApiClient` / `dispatch_api_call` 动态桥接、分层 `EventRouter` 事件总线及 `TTY` 实现端 |
| `crates/philia-onebot` | OneBot v11 应用端与实现端完整双向适配（正向/反向 WebSocket、Bearer 鉴权、单遍防二次反转义注入 CQ 码编解码器、群与成员缓存、动作错误码） |
| `crates/philia-milky` | Milky 1.3 协议实现端与双向消息/事件/API 转换器（HTTP `/api/*` + `/event` WebSocket、Markdown 消息段、ID 编解码与群文件/公告支持） |
| `crates/philia-oicq` | OICQ / ICQQ 兼容层（`OicqClient`、`Friend`、`Group`、`Member`、`Gfs` 群文件系统、20+ 消息元素互转与多级事件冒泡） |
| `crates/philia-plugin` | 插件系统与应用宿主（`PluginBuilder`、前缀/多指令/正则匹配、带重复调用保护的有序中间件、`set`/`once`/`wait_next` 事件钩子、可干净取消的定时任务） |
| `crates/philia-project` | 项目配置校验与构建器、通知与环形缓冲日志管理器（`NoticeManager` / `LoggerManager`）、`ProjectManager` 与跨协议实时运行时装配（`PhiliaRpcHost` 等） |

## 构建与测试

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
cargo test --workspace
```

## CLI 用法

```bash
philia --help
philia check path/to/config.yml
philia list .
philia run path/to/Project/Impl/MyBot
philia tty --dir Project/TTY
```

## 开源许可

[LGPL-3.0-only](./LICENSE)
