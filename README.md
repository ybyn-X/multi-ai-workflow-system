# 个人 AI 工作流平台

通过 YAML 编排 Agent、Python 函数和子工作流，在浏览器中发起运行、审批 SQL、检查节点快照和从历史节点重跑。内置的 `data_agent` 访问本地电商样例库，`executive_brief` 复用这条链路生成管理简报。前者适合体验完整的审批和纠错流程，后者可以观察子图中的审批如何传回主图。

## 本地启动

以下命令都从含有 `pyproject.toml` 的项目根目录运行。准备 Python 3.11 或更高版本、Node.js 22 或更高版本和 npm。首次安装依赖需要联网。安装完成后，示例库和 Mock 模型可离线运行。

**Windows PowerShell**

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"
npm.cmd --prefix web ci
Copy-Item .env.example .env
.\.venv\Scripts\python.exe scripts/dev.py
```

**macOS / Linux**

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[test]'
npm --prefix web ci
cp .env.example .env
make dev
```

已有 `.env` 时沿用自己的设置。使用 uv 的项目可用 `uv sync --extra test` 创建环境并安装锁定的 Python 依赖。已安装依赖后，`make dev` 或当前虚拟环境中的 `python scripts/dev.py` 同时启动前后端。开发启动器会在样例库缺失时生成数据，默认未配置凭据或模型模式时使用 Mock。按 Ctrl+C 停止服务。

打开[工作流控制台](http://127.0.0.1:5173)，后端接口见 [OpenAPI 文档](http://127.0.0.1:8000/docs)。

**Docker Compose**

使用 Docker Compose 2.24 或更高版本，在项目根目录运行下列命令。默认以 Mock 模型启动，可通过根目录的 `.env` 配置自己的模型。浏览器使用相同的 5173 端口，API 使用 8000 端口。默认运行历史和示例库保存在 `workflow-data` 命名卷中，容器以只读挂载访问宿主机的 `config/`、`shared/` 和 `workflows/`。

```sh
docker compose up --build
```

## 第一次运行与重跑

1. 在左栏选择智能问数链路，输入“统计 2026 年 Q3 各品类销售额及订单数”，开始运行。消息流会显示意图解析、Schema 探测和 SQL 生成的进度。
2. 收到 SQL 审批卡时，将 SQL 改为 `SELECT COUNT(*) AS order_count FROM orders`，选择“保存修改并继续”。在拓扑中选中 `sql_executor`，输出快照可以看到实际订单数，最终报告会保留执行过的 SQL。
3. 选中 `report_formatter` 的已完成快照，在重跑面板输入状态覆盖 `{"analysis":"本次统计包含所有订单状态。"}`。重跑会生成另一条历史记录，便于逐次打开对照两份报告。
4. 选择管理层经营简报，发起另一轮问数。点击 `run_data_agent` 展开子图，可以观察子图的 SQL 审批和节点快照。返回主图后，`polish_brief` 接收子图报告并提炼结论。

要观察 SQL 纠错，可在一次新的审批中将查询改为 `SELECT missing_column FROM orders`。执行器记录数据库错误并增加 `retry_count`，生成器据此再生成 SQL。每次执行新 SQL 均需审批。连续三次执行错误后，流程转入洞察和报告节点，报告包含最后的查询错误。

## 五分钟新增一条工作流

这个例子统计去除首尾空白后的字符数。只需创建下面两个文件。目录名必须与 YAML 中的 `id` 一致。

**`workflows/text_count/workflow.yaml`**

```yaml
id: text_count
name: 文本字数统计
description: 审阅原文，生成字数报告。
input_fields:
  - name: text
    label: 待统计文本
    type: textarea
    required: true
state:
  text: {type: str, default: ""}
  final_report: {type: str, default: ""}
entry_point: count_chars
nodes:
  - id: count_chars
    name: 统计字符
    type: python
    handler: local.count_chars
    hitl:
      mode: before
      title: 核对原文
      editable_fields: [text]
edges:
  - from: count_chars
    to: __end__
```

**`workflows/text_count/nodes.py`**

```python
def count_chars(state: dict, ctx) -> dict:
    text = state["text"].strip()
    return {"final_report": f"# 字数报告\n\n共 {len(text)} 个字符。"}
```

点击控制台左栏的热重载按钮，选择新出现的“文本字数统计”。输入 `hello`，在审批卡内改为 `你好`，保存后应得到“共 2 个字符”。私有函数自动以 `local.<函数名>` 注册，可使用同步或异步函数。函数返回要更新的状态字段。

| 扩展内容 | 写入位置和引用方式 |
| --- | --- |
| 模型与数据源 | 在 `config/models.yaml`、`config/datasources.yaml` 中定义，以 ID 引用。配置文件中的 `${VAR:default}` 从环境取值，缺失时采用默认值。 |
| Agent | 在 `shared/agents/` 放置 YAML 模板。节点用 `agent_ref` 选择模板，`input_template` 使用 `{state字段名}`，`output_key` 指定结果字段。节点可覆盖 `model`、`system_prompt` 和 `tools`，`output_format: json` 将结果解析为对象或数组。 |
| 工具与共享节点 | 在 `shared/tools/` 用 `@register_tool("工具名")` 注册函数，Agent 的 `tools` 填对应名称。在 `shared/nodes/` 用 `@register_node("shared.节点名")` 注册函数，Python 节点的 `handler` 使用该名称。装饰器均来自 `engine.registry`。 |
| 子工作流 | `workflow_ref` 引用子工作流 ID。`input_mapping` 从**父状态字段 → 子输入字段**，`output_mapping` 从**子状态字段 → 父状态字段**。循环引用会在加载时被拒绝。见[管理简报示例](workflows/executive_brief/workflow.yaml)。 |
| 条件与循环 | `type: conditional` 的 `routes` 顺序匹配 `when` 条件，最后一个 `default` 指定兜底节点。可用 `state.retry_count < 3` 等比较表达式、`and/or/not` 或 `condition_ref` 命名函数，可设置 `max_loops` 限制重复转移。见[问数示例](workflows/data_agent/workflow.yaml)。 |

## 模型、数据和持久化

环境变量优先于项目根目录的 `.env`。可从[环境模板](.env.example)开始配置。模板中的密钥为空。

| 环境变量 | 用途 |
| --- | --- |
| `WORKFLOW_MOCK_LLM` | `1` 使用确定性模型。要调用真实服务，设置为 `0`，填写 `DEFAULT_LLM_API_KEY`、服务地址及模型名，重启服务。 |
| `DEFAULT_LLM_BASE_URL`、`DEFAULT_LLM_MODEL`、`FAST_LLM_MODEL`、`REASONING_LLM_MODEL` | 配置 OpenAI 兼容接口和三条模型路由。模型名应与实际服务一致。 |
| `SAMPLE_ECOMMERCE_URL` | 示例业务库的 SQLAlchemy URL，默认指向项目下的 `data/sample_ecommerce.db`。样例包含 users、products、orders 三张表。问数链路仅执行单条只读查询。 |
| `WORKFLOW_DATA_DIR` | 运行数据目录，默认 `data`。其中 `runs.db` 保存历史、事件与节点快照索引，`checkpoints.db` 是默认的 LangGraph SQLite 检查点库。 |
| `CHECKPOINT_URL` | 空值使用上述默认 SQLite。可填写 `sqlite:///...` 或 PostgreSQL 连接串。切换为 PostgreSQL 前安装下述可选依赖，准备可建检查点表的数据库账户。 |
| `WORKFLOW_CORS_ORIGINS` | 用逗号分隔的前端来源，默认允许本机 Vite 的两个地址。Vite 开发服务器将 `/api` 代理到 8000 端口，`API_PROXY_TARGET` 可在前端进程环境中覆盖此目标。 |

PostgreSQL 依赖可用 `python -m pip install -e '.[postgres,test]'` 或 `uv sync --extra postgres --extra test` 安装。把数据库提供的连接串写入本地 `.env` 的 `CHECKPOINT_URL`。启用 PostgreSQL 后，运行日志和 SSE 历史仍保存在 `WORKFLOW_DATA_DIR/runs.db`，备份时同时保留运行日志和检查点。

在 Windows 上，开发启动器会为 PostgreSQL 自动选用 psycopg 支持的事件循环。直接启动 Uvicorn 时使用 `python -m uvicorn engine.server:app --loop asyncio:SelectorEventLoop`。

后端按单 Uvicorn worker 运行。重启后可以查看持久化历史，等待审批的运行可从已保存的中断处继续。服务停止时仍为 `running` 的记录会在下次启动时标成失败，可从已有快照重跑。热重载先校验并编译新版本，通过后供新运行使用。进程内已有运行继续使用启动时的配置版本。重启进程后，如恢复旧运行提示版本冲突，恢复当时的配置和代码、执行热重载，再提交审批或重跑。

## API 与执行语义

接口的参数和响应可在运行中的 [API 文档](http://127.0.0.1:8000/docs)查看。

| 操作 | HTTP 接口 |
| --- | --- |
| 工作流、拓扑和共享资产 | `GET /api/workflows`、`GET /api/workflows/{id}/graph`、`GET /api/registry` |
| 热重载 | `POST /api/workflows/reload`，响应中的 `errors` 列出未通过的校验 |
| 创建与查询运行 | `POST /api/runs` 接收 `{"workflow_id":"data_agent","inputs":{"user_query":"统计订单数"}}`。`GET /api/runs?workflow_id=data_agent` 返回历史，`GET /api/runs/{id}` 返回状态和待处理审批 |
| 订阅或回放事件 | `GET /api/runs/{id}/stream`，支持 `Last-Event-ID` 或 `?after=<事件序号>` |
| 审批 | `POST /api/runs/{id}/resume`，可提交 `{"action":"approve"}`、`{"action":"reject"}` 或 `{"action":"edit","edits":{"generated_sql":"SELECT 1"}}` |
| 检查与重跑 | `GET /api/runs/{id}/checkpoints`，再向 `POST /api/runs/{id}/replay` 提交 `{"checkpoint_id":"所选快照ID","state_overrides":{}}` |

**与规格中时序示意的实现细节**

- `hitl.mode` 的 `before` 和 `after` 使用独立的 LangGraph 原生中断节点，恢复时通过 `Command` 传递决策。选用 `after` 时，节点主体在审批前已执行。只有 `edit` 可提交 `edits`，服务端校验允许的字段和类型。拒绝会产生 `status: rejected` 的 `run_completed` 事件。
- SSE 的 `id` 是可恢复读取的事件序号。断线后携带最后一个完成处理的序号即可继续。到达审批或终态时服务端会关闭本次流，审批后可再次连接。除节点、token、中断、完成和运行错误事件外，`approval_decision` 保存已提交的审批决策。
- 检查点列表按业务节点展示。每条记录的 `checkpoint_id` 指向该步开始时可恢复的状态，`output_snapshot` 记录该步产生的状态更新。从选中节点重跑会在独立的 `run_id` 上执行该节点和后续步骤，返回 `resumed_from_checkpoint` 以追溯来源。失败节点使用同一接口重试，节点前的审批也会在对应重跑路径中生效。

## 开发与验收命令

| 命令 | 作用 |
| --- | --- |
| `make seed` | 创建或补齐本地电商样例数据 |
| `make test` | 使用项目 Python 环境运行 pytest |
| `make dev-backend`、`make dev-frontend` | 在两个终端中分别启动 API 和控制台 |
| `make dev` | 在一个终端启动完整的本地开发环境 |
| `npm --prefix web run build` | TypeScript 类型检查与 Vite 生产构建，输出到 `web/dist/` |

Windows 可直接运行 `.\.venv\Scripts\python.exe scripts/seed_sample_db.py`、`.\.venv\Scripts\python.exe -m pytest` 和 `npm.cmd --prefix web run build`。自动化测试使用隔离的 SQLite 样例数据和 Mock 模型，覆盖注册与重载、SQL 读写边界、HITL、纠错循环、子图、重跑、API 和 SSE。
