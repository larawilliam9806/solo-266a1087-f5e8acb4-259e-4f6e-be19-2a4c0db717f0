# 构建日志到期清理操作台

内网流水线构建日志的到期清理工具：Flask + PostgreSQL，`docker compose up` 即用。
按到期先后**整组**删除「构建记录 + 全部日志」，正在排查的构建可用**保全事务**
按住不删。

## 快速开始

```bash
cp .env.example .env          # 可选，改 SECRET_KEY / 端口 / 时区
docker compose up --build
```

打开 <http://localhost:8000>。演示账号：

| 账号 | 密码 | 角色 |
| --- | --- | --- |
| `admin` | `admin123` | 管理员（可强制回滚他人保全） |
| `oncall` | `oncall123` | 值班员 |

可用 `SEED_ADMIN_PASSWORD` / `SEED_ONCALL_PASSWORD` 覆盖。生产环境务必改
`SECRET_KEY` 和演示密码，或设置 `SEED_DEMO=0`。

## 功能与规则

- **内置演示数据**：10 个构建，到期时间从 -72h 到 +800h 错开，每组 3–12 条日志，
  其中一组已提交保全、一组未到期但个别日志已到期。
- **操作台**：查看所有构建及其到期时间、日志条数、保全状态；执行清理批次。
- **保全事务**：任一构建可「开启保全事务」（可填工单号）→ 稍后「提交保全」或「回滚」。
  提交后该组日志永久保留，不再进入清理候选。
- **清理批次**：每批可设构建数上限（默认 5，配置上限默认 100）。按 `expires_at`
  从早到晚整组删除，日志随外键级联删除，批次结束后列出**实际删除的构建**
  （快照保存，构建记录删掉后仍可追溯）。
- **被保全锁住 → 跳过不阻塞**：清理遇到开启中/已提交保全的构建只跳过，继续处理
  其他项；跳过的项仍留在候选集合里，**下一批会再次检查**（回滚后即可被清理）。
  跳过不消耗批次上限，上限只限制实际删除数。
- **提交先后都能正确处理**：
  - 保全先提交 → 整组日志保留；
  - 清理先提交 → 再提交保全时提示「该构建的日志已被清理」，不会伪成功。
- **并发**：同一构建用 `SELECT ... FOR UPDATE NOWAIT` 行锁裁决先后；清理批次之间用
  advisory lock 互斥，避免两个批次同时跑把「每批上限」放大。

## 页面

| 路径 | 说明 |
| --- | --- |
| `/` | 操作台：统计、构建列表、执行清理、进行中的保全、最近批次及删除清单 |
| `/builds/<id>` | 构建详情：日志全文、开启/提交/回滚保全、保全历史 |
| `/cleanup/runs/<id>` | 单次批次详情：删除/跳过/保留的构建清单 |
| `/healthz` | 健康检查（docker healthcheck 使用） |

## 本地开发与测试

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
DATABASE_URL=postgresql://cleanup:cleanup_pw@localhost:5432/cleanup flask --app wsgi init-db
```

- 纯逻辑 / 模板 / 配置一致性测试（无需数据库）：
  `python3 -m unittest tests.test_units -v`
- 数据库集成与并发测试（需 PostgreSQL，自动用独立 schema 隔离并在结束后删除）：
  `DATABASE_URL=postgresql://... python3 -m unittest tests.test_integration -v`
  排在 `WebSmokeTests` 的用例还要求 public schema 已建表（即先用 compose 启动过）。
- 端到端竞争场景脚本：
  `DATABASE_URL=postgresql://... python3 tests/manual_scenario.py`

## 数据模型

```
users          登录账号（admin / operator）
builds         一条 = 一组构建；expires_at 为整组到期时间
build_logs     多条，ON DELETE CASCADE 随构建整组删除
guard_events   保全事务：open → committed / rolled_back；每构建最多一个 open（部分唯一索引）
cleanup_runs   每次批次的统计
cleanup_run_items  批次处理明细快照（deleted / locked / preserved / failed）
```

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATABASE_URL` | compose 内 `postgresql://cleanup:cleanup_pw@db:5432/cleanup` | 数据库连接 |
| `SECRET_KEY` | `dev-only-change-me` | 会话签名，生产必改 |
| `SEED_DEMO` | `1` | 是否写入演示构建 |
| `SHOW_DEMO_HINTS` | `1` | 登录页是否显示演示账号 |
| `DEFAULT_BATCH_LIMIT` | `5` | 批次上限输入框默认值 |
| `MAX_BATCH_LIMIT` | `100` | 批次上限允许的最大值 |
| `DISPLAY_TZ` | `Asia/Shanghai` | 页面时间显示时区 |

## 说明与边界

- 演示用 HTTP + 表单 POST，生产请置于内网反向代理后并启用 HTTPS。
- `open` 保全记录跨请求持久化，不依赖某条数据库会话；启动时会回收超过 12 小时的
  未处理保全，管理员也可在操作台强制回滚，避免值班员忘记结束而永久挡住清理。
