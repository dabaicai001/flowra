# 参与 Flowra

欢迎提交中文或英文 Issue 和 Pull Request。先阅读[当前里程碑](docs/roadmap.md)，再按工作范围阅读[架构](docs/architecture.md)、[插件](docs/plugins.md)或[流计算与 CDC](docs/streaming-cdc.md)。安全问题请按[私下报告流程](SECURITY.md)处理。

## 本地环境

安装 Rust stable、对应平台的链接工具及 rustfmt、Clippy。工作区使用 Rust 2024 edition。当前测试无需外部数据库。

```sh
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --workspace --locked
cargo run --locked -p flowra -- inspect examples/plugins/mask
```

## 提交前

- 每个改动说明目标、验证方法和已知限制。保持 README 的可用功能与实际实现一致。
- 改动插件协议时更新示例和测试，覆盖成功、非法输入和旧配置处理。新增连接器时写明支持的变更类型、重放能力及故障边界。
- 涉及计算语义时给出输入事件、预期输出和重启位置。页面变更附带脱敏截图或可复现步骤。
- 涉及依赖更新时提交对应的 `Cargo.lock`。不要提交真实数据、凭证、构建产物或本机配置。
