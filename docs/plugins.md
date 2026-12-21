# 插件契约与扩展设计

[项目首页](../README.md) · [架构](architecture.md) · [Studio](studio.md)

目标是让第三方开发者编写数据源、算子和输出实现，用户安装后能在相应页面配置。以下字段和示例是协议设计草案。

## 1. 从描述到表单

以清理字段首尾空白的算子为例。插件通过 `plugin.toml` 描述身份和分类。

```toml
[plugin]
id = "org.example.normalize"
name = "规范字段"
version = "0.1.0"
type = "transform"
category = "数据清洗"
description = "选择需要清理首尾空白的字段。"
sdk_version = 1
```

同目录的 `schema.json` 描述表单。

```json
{
  "fields": [
    { "key": "column", "label": "输入字段", "component": "column-select", "required": true },
    { "key": "output", "label": "输出字段", "component": "text", "default": "clean_name" }
  ]
}
```

Hub 计划返回 `{plugin, placement, form}`。本例的 `placement` 为 `operators`，`form.fields` 保持声明顺序。用户打开“数据清洗 → 规范字段”，页面应依次展示上游字段选择器和默认值为 `clean_name` 的文本框。两个字段的 `key` 重复时，注册阶段应指出冲突并拒绝启用。

数据源沿用相同的结构。例如一个 MySQL 插件声明 `type = "source"`，Hub 将其放入 `connections`。页面按下表生成连接参数。

| 字段键 | 显示名 | 组件 | 默认值 |
| --- | --- | --- | --- |
| `host` | 主机 | `text` | 无，必填 |
| `port` | 端口 | `number` | 3306 |
| `credential` | 访问凭证 | `secret-ref` | 无，必填 |

## 2. 描述协议草案 v1

所有清单字段均必填，未知字段直接报错。`id` 至少两段，以点分隔，每段以小写 ASCII 字母开始，后续允许小写字母、数字、下划线和连字符。`version` 使用语义化版本，`sdk_version` 是整数 1。名称、类别、说明不得为空白。

| 类型 | placement | 页面入口 |
| --- | --- | --- |
| `source` | `connections` | 数据源 |
| `cdc` | `sync-sources` | 实时同步来源 |
| `transform` / `aggregate` | `operators` | 画布算子库 |
| `sink` | `outputs` | 输出节点 |

表单字段 `key` 以小写 ASCII 字母开头，只允许小写字母、数字和下划线，表单内唯一。字段键和插件 ID 各段保留 `constructor` 与 `prototype`。`label` 用于显示，不作为持久化标识。`required` 默认为 false，代表后续提交配置时的约束。`default` 缺省或为 null 时表示无默认值。

| component | 默认值 | Studio 语义 |
| --- | --- | --- |
| `text` | 字符串 | 普通文本 |
| `number` | JSON 数字 | 数值输入 |
| `column-select` | 字符串 | 从上游模式选择列 |
| `secret-ref` | 禁止设置具体默认值 | 从凭证库选择有权使用的引用 |

注册时验证描述结构。服务端在配置实例时另行校验端口范围、所选列和凭证访问权限。

## 3. 从代码到页面的计划路径

```mermaid
sequenceDiagram
    participant D as 开发者
    participant H as Hub
    participant S as Studio
    participant W as Worker
    D->>H: 提交描述、产物、权限和摘要
    H->>H: 静态检查、来源验证、管理员授权
    H-->>S: 目录修订号变化
    S->>H: 获取可见插件、配置表单和能力
    S->>S: 按 placement 展示并绑定字段
    S->>H: 提交配置并校验输入输出
    H->>W: 在隔离环境中执行受限预览
    W-->>S: 经管理服务返回脱敏样本或诊断
```

目录按插件 ID、版本和包摘要标识。原有任务固定不可变产物，升级生成新任务版本。仍被任务或保留恢复点引用的产物禁止直接清除。停用会阻止新任务选用；紧急撤销时明确列出需要停机的实例。

常规新增插件只扩充目录。新的表单控件必须经过宿主支持和版本协商。优先用声明式条件、联动选项、字段映射和受限预览表达复杂界面。不得将清单内的 HTML 或脚本直接注入管理页面。专用 UI 另行设计隔离来源、权限和消息白名单。

## 4. 可执行 SDK 的职责

| 角色 | 需要实现的行为 | 恢复信息 |
| --- | --- | --- |
| Source | 测试连接、发现模式、枚举分片、限速读 | 分片分配、读取位置 |
| CDC | 全量切分、订阅变更、输出结构事件 | 事务边界、日志位置、模式历史 |
| Transform | 推导输出、处理批次、声明可接受的变更类型 | 自定义状态、定时器 |
| Aggregate | 初始化、累加、撤回、合并、输出 | 分组累加器与模式版本 |
| Sink | 校验目标、批写、准备、提交或中止 | 幂等键或事务句柄 |

宿主管理初始化、取消、超时、检查点、恢复和资源回收。可执行协议需要区分配置版本、SDK 主版本、状态编码版本及插件发行版本。不同状态编码之间必须有显式迁移或拒绝恢复。UDF、格式、告警、存储及认证扩展将按职责增加独立接口，暂未列入 v1 元数据枚举。

## 5. 隔离与验收

- 内置 Rust 插件静态链接，第三方纯计算插件优先评估 WASM，需要外部驱动的连接器使用独立进程和版本化协议。跨语言接口避免暴露 Rust 内存布局。
- 安装前限制解包大小、条目数和路径，拒绝越界路径和符号链接，校验来源与摘要。默认禁止访问宿主文件、任意网络及无关凭证。独立进程还需操作系统级权限和资源限制。
- 验收至少覆盖无前端改动注册新数据源和算子、升级后旧任务仍可运行、恶意描述被拒绝、预览无写入、插件崩溃后按承诺恢复。
