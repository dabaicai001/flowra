# 参与 Flowra

欢迎提交中文或英文 Issue 和 Pull Request。先阅读[当前里程碑](docs/roadmap.md)，核对[开发排期](docs/development-plan.md)，再按工作范围阅读[架构](docs/architecture.md)、[插件](docs/plugins.md)或[流计算与 CDC](docs/streaming-cdc.md)。安全问题请按[私下报告流程](SECURITY.md)处理。

## 当前贡献范围

F14 暂停，优先完成[生产整改](docs/p00.md)。[P01a](docs/p01.md) 已通过宿主侧验收；其 Linux 原生进程测试仍需独立委派的 cgroup v2（CI 使用 `scripts/test-delegated.sh` 在 systemd 委派单元内执行）；Linux 磁盘限速测试要求 `FLOWRA_IO_TEST_DIR` 或工作目录位于真实块设备而非 tmpfs/9p，并将文件系统设备解析到整盘号。请先核对排期中的前置任务，提交时注明任务编号、验证结果和回退办法。欢迎提出具体业务场景，例如某张表没有主键、更新时更换了分组字段，或某个 Worker 因网络中断失去租约。

## Rust 检查

准备 Rust stable、C/C++ 工具链和 CMake，后两者用于构建 TLS 的原生依赖。在仓库根目录运行以下命令。首次构建需要下载锁文件指定的依赖。

```sh
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --locked --workspace
cargo test --locked --workspace
```

本地启动步骤见[首页](README.md)，进程测试的输入、输出与限制见 [F01 验证记录](docs/f01.md)和 [F02 控制连接](docs/f02.md)。批量派发、SQLite 记录和重启验证见 [F03](docs/f03.md)，资源池、节点范围与资源预留见 [F03a](docs/f03a.md)，优先级、等待提级与分配算法见 [F03b](docs/f03b.md)。Worker 直传、慢读和逐条与批量对照见 [F04](docs/f04.md)。[构建工作流](.github/workflows/rust.yml)覆盖 Windows 和 Linux。

## 提交设计建议

1. 说明用户目标、输入、正常流程和可观察结果。
2. 列出失败场景、恢复路径和受影响模块。涉及接口时说明版本、错误返回和权限边界。
3. 同步受影响的图表、示例和验收条件。产品定位、交付阶段或设计入口变化时更新中英文 README。
4. 检查 Markdown 相对链接、表格和术语。使用虚构的表名、地址和样本，不要提交真实数据与凭证。

性能建议请写明测量条件与预期指标，区分设计目标与实测数据。
