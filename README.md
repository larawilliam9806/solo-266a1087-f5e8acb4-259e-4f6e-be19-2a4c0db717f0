# 构建日志到期清理操作台

内网流水线构建日志的到期清理工具：Flask + PostgreSQL，`docker compose up` 即用。
按到期先后**整组移出**「构建记录 + 全部日志」（软删，数据保留、可在恢复窗口内找回），
正在排查的构建可用**保全事务**按住不删；超期未恢复的移出构建再由后续批次**永久删除**。

## 快速开始

```bash
cp .env.example .env          # 可选，改 SECRET_KEY / 端口 / 时区 / 恢复窗口
docker compose up --build
```

打开 <http://localhost:8000>。演示账号：

| 账号 | 密码 | 角色 |
| --- | --- | --- |
| `admin` | `admin123` | 管理员（可强制回滚他人保全） |
| `oncall` | `oncall123` | 值班员 |

可用 `SEED_ADMIN_PASSWORD` / `SEED_ONCALL_PASSWORD` 覆盖。生产环境务必改
`SECRET_KEY` 和演示密码，或设置 `SEED_DEMO=0`。

## 误清理找回（回收机制）

清理不再物理删除，而是把构建**整组移出操作台**，值班员误清理后可以找回：

- **移出保留数据**：清理只置位移出标记与恢复截止时间，构建记录和全部日志原样保留，
  因此移出动作本身不丢数据；移出失败时整组日志仍可查，失败记入批次明细。
- **从批次详情找回**：批次详情对每条移出记录同时给出「整组恢复」入口和恢复截止时间；
  操作台另有「已移出操作台 · 待恢复」面板。
- **原详情停止显示正文**：构建移出后，其原详情页不再显示日志正文，只显示移出说明、
  所属批次、恢复截止时间与恢复入口。
- **恢复沿用原编号与链接**：恢复后构建 ID 不变，原链接继续可用，日志重新可查；
  恢复即自动写入一条**自动保全**（`auto_preserved`），保证整组日志重新可查时构建已保全，
  后续清理一律整组跳过。
- **同一组只能恢复一次**：恢复入口随即关闭；到期未恢复的记录在批次详情提示「已超期」。
- **超期永久删除**：后续清理批次会永久删除超期未恢复的移出构建（日志随外键级联删除），
  **原批次记录与快照始终保留**，仍可追溯；永久删除不占用每批上限。
- **并发裁决**：恢复与永久删除并发时，对构建行 `SELECT ... FOR UPDATE` 加锁裁决，
  同一组只可能落地一种结果，其他构建照常清理。

## 功能与规则

- **内置演示数据**：10 个构建，到期时间从 -72h 到 +800h 错开，每组 3–12 条日志，
  其中一组已提交保全、一组未到期但个别日志已到期。
- **操作台**：查看所有构建及其到期时间、日志条数、保全状态；执行清理批次；
  查看已移出待恢复 / 超期未恢复 / 已恢复的构建。
- **保全事务**：任一构建可「开启保全事务」（可填工单号）→ 稍后「提交保全」或「回滚」。
  提交后该组日志永久保留，不再进入清理候选。
- **清理批次**：每批可设构建数上限（默认 5，配置上限默认 100），**上限按新移出的构建数
  计算**；按 `expires_at` 从早到晚整组移出。批次先顺带永久删除超期未恢复的移出构建
  （不占上限），再处理新的过期候选；批次结束后列出实际移出 / 跳过 / 永久删除的构建
  （快照保存，构建物理删除后仍可追溯）。
- **被保全锁住 → 跳过不阻塞**：清理遇到开启中/已提交/自动保全的构建只跳过，继续处理
  其他项；跳过的项仍留在候选集合里，**下一批会再次检查**（回滚后即可被清理）。
  跳过不消耗批次上限，上限只限制实际移出数。
- **提交先后都能正确处理**：
  - 保全先提交 → 整组日志保留；
  - 清理先提交 → 构建被移出，再提交保全时提示「已被移出操作台，请在恢复窗口内找回」，
    不会伪成功；若已超期并被永久删除，则提示「已被永久删除」。
- **并发**：同一构建用 `SELECT ... FOR UPDATE NOWAIT` 行锁裁决先后（恢复遇短暂持锁会
  有限重试）；清理批次之间用 advisory lock 互斥，避免两个批次同时跑把「每批上限」放大。

## 页面

| 路径 | 说明 |
| --- | --- |
| `/` | 操作台：统计、构建列表、执行清理、待恢复面板、进行中的保全、最近批次及处理清单 |
| `/builds/<id>` | 构建详情：在台时显示日志全文与保全操作；移出后隐藏正文、显示恢复入口与截止时间 |
| `/builds/<id>/recover` | 整组恢复已移出的构建（表单 POST） |
| `/cleanup/runs/<id>` | 单次批次详情：移出/跳过/保留/永久删除清单，含每条移出记录的恢复入口与截止时间 |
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
builds         一条 = 一组构建；expires_at 为整组到期时间。
               回收字段：moved_out_at / moved_out_run_id / recover_deadline /
               recovered_at / recovered_by / purged_at
build_logs     多条，ON DELETE CASCADE；仅超期永久删除时才随构建物理删除
guard_events   保全事务：open → committed / rolled_back；
               恢复时自动写入 auto_preserved（不可回滚）；每构建最多一个 open
cleanup_runs   每次批次的统计（含 purged_builds / purged_logs 永久删除计数）
cleanup_run_items  批次处理明细快照（moved_out / locked / preserved / failed / purged）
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
| `RECOVERY_WINDOW_HOURS` | `72` | 移出后可整组恢复的时长（小时），超期未恢复由后续批次永久删除 |
| `DISPLAY_TZ` | `Asia/Shanghai` | 页面时间显示时区 |

## 沿用现有数据卷升级

应用启动时会对**已存在的表**幂等执行迁移（`ADD COLUMN IF NOT EXISTS`、替换保全状态
约束、补建索引），无需手工改库，原 `pgdata` 卷与历史数据保留；旧版本已经物理删除的
构建无法找回（其批次快照会标注为历史硬删除记录），新清理批次才走移出 / 恢复流程。

## 说明与边界

- 演示用 HTTP + 表单 POST，生产请置于内网反向代理后并启用 HTTPS。
- `open` 保全记录跨请求持久化，不依赖某条数据库会话；启动时会回收超过 12 小时的
  未处理保全，管理员也可在操作台强制回滚，避免值班员忘记结束而永久挡住清理。
