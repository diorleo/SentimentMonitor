# MOZA Sentiment Monitor

Flask + SQLite 舆情与竞品动态可视化，使用 RSS / Reddit 的已发布内容生成周报。

## 本地运行

```bash
python -m pip install -r requirements.txt
python app.py
```

## 生产配置

- `SENTIMENT_DB_PATH` 指定 SQLite 文件；Render 免费实例的临时文件系统可能重置，`data/history.json` 是现有历史账本。
- `SENTIMENT_INGEST_TOKEN`：生产建议配置随机高熵 token，并给运行 `browser_act_scraper.py` 的环境设置相同值。三个写入端点都支持 Bearer token。未配置时保留旧客户端兼容性，写入端点仍无身份验证。
- `SENTIMENT_ALLOW_DEMO=1` 仅用于明确的演示环境；生产默认不生成模拟周报。
- `SENTIMENT_SKIP_AUTOSEED=1` 禁止启动抓取与定时器，方便测试。
- `RENDER_URL` 设置同步目标；`BROWSER_ACT_CMD` 可指定现有 BrowserAct CLI。

## 数据约定

周报以 UTC 周一至周日为时间窗口，只计入有明确发布时间的记录并消除重复标题。没有采集到内容时保留历史，而不是制造演示数据。历史同步为事务写入。同一周反复同步不会重复写入明细；服务启动恢复账本时不会覆盖已经保存的真实周报。

现有已提交的历史账本保持不变。历史声量是观测样本，不是平台上的全部提及量。采样和来源覆盖仍受第三方服务限制。

本地采集工具的 `--dry-run` 不写账本、不发送 HTTP 写入请求；真实运行先原子保存账本再同步。发现损坏的现有账本时停止，避免覆盖。需单独备份和提交历史账本才能跨临时磁盘部署长期保存。

## 回归测试

```bash
python -m unittest discover -s tests -v
```

测试使用临时数据库和模拟抓取响应，不访问外网。

图表库 Chart.js 4.4.0 及 MIT 许可随静态文件提供，无需浏览器访问第三方 CDN。

### P0 周报数据质量与部署

- 周报默认取最近一个已结束的 UTC 周一—周日周期；周一 09:00 UTC 自动执行，启动补填也使用同一时间窗。
- CLI 与服务端使用共同公共 RSS 采集函数，明确区分品牌相关正文和搜索结果；标题后缀、URL 去重优先保留更完整的来源。低于 10 条的样本只给出覆盖率提示，不能断定全网口碑。
- Google News 遵守节流与 429 退避；Reddit 无授权访问失败时不绕过限制。竞品搜索同时覆盖所有配置品牌但仅保存实际有观察的品牌，最多 4 条样本/品牌。
- `/healthz` 检查 SQLite 可读性；Render 上线前必须确认数据库持久化和备份。禁止把本地验收记录直接写到线上。

### P1 私有历史恢复及样本质量

- 指定 `SENTIMENT_LEDGER_PATH` 指向受控私有文件，可在启动时验证并恢复周报及竞品明细。指定文件不存在、格式错误或导入失败时阻止启动，不再静默展示不完整数据；已存在的真实周报不被覆盖。
- 如需合并已保存的单周 API 归档（含 MANIFEST 和 SHA-256），生成一个新文件而不是改写已有账本：

```bash
python scripts/merge_verified_week.py --base data/history.json --archive /private/sentiment-verified-week.zip --destination /private/sentiment-ledger.json
```

归档校验完整性和周区间，拒绝替换冲突周、不为未覆盖品牌制造零提及量。合并后的实测账本保留在私有存储，勿提交公开仓库。持久化存储仍需独立配置。

- 百分比分配采用最大余数法以确保非空样本正面、中性、负面合计 100%；统计仍为观测样本，不代表全渠道整体反馈。单个竞品采集失败不会阻断其他品牌。

免费实例支持以私有环境配置传递 gzip 压缩的账本 JSON：`SENTIMENT_CHECKPOINT_PARTS`、`SENTIMENT_CHECKPOINT_SHA256`（压缩数据的 SHA-256）、`SENTIMENT_CHECKPOINT_001` 等顺序 base64 分片（单片最多 8192 字符）。与 `SENTIMENT_LEDGER_PATH` 二选一；发现配置缺失/校验失败阻止启动。实际私有值不得提交公开仓库或记录日志。

### P3 报道去重与来源质量

- 已验证周内的竞品报道先进行标题、URL 去重，再对明确的型号＋区域＋发布日期，以及 GT7 Le Mans Thrustmaster 奖励活动进行保守事件合并，最后应用原有每品牌 4 条上限。不同型号、版本、区域、日期及独立测评不进行模糊合并。
- 优先保留直接发布者链接和有效正文；清除 RSS 重复标题及发布者后缀，合并事件展示原有发布者名称（不代表独立佐证）。不改动历史账本、数据库结构或 API 明细四元组。
- 竞品摘要的情感标签仅为本次报道文字倾向，不代表用户口碑；未覆盖品牌仍表示缺少样本。MOZA 独立社区观察不进行竞品级事件合并。事件规则只覆盖明确结构，其他语义重复仍可能存在。
- 同周账本/API 批量同步按品牌更新明细，缺失品牌的已核实记录保留；私有检查点仅补齐缺失品牌，不覆盖数据库中已保存的真实记录。免费实例仍需在恢复前将最新完整账本同步到私有检查点，代码本身不能使临时磁盘持久化。

### P4 运行可靠性

- 数据库锁最长等待 5 秒；健康探测只等 0.5 秒、SQLite 查询忙等最多 1 秒，繁忙时返回 503 而非卡死。已存在的真实周报不再重复写入品牌初始化。Gunicorn 使用 1 个进程、2 个线程，避免重复运行调度器。
- `GET /api/operational-status` 只读检查已结束的 UTC 周、最近真实周报、竞品覆盖数；partial 不等于全网无讨论，stale 不等于网站停机。
- 免费实例仍可能休眠；运行状态不承诺零冷启动延迟。

### P6：增量恢复验证

历史同步与启动恢复拒绝重复周、重复品牌明细以及低于已备份明细数的提及计数。
已有私有账本中某个真实周的 MOZA 周报和竞品历史保持不变；如后续 API
归档仅新增已验证品牌，可显式使用 `merge_verified_week.py --allow-new-brands`
执行追加式恢复。旧品牌内容或计数冲突时拒绝合并；无明细的新品牌不算已观测，
不覆盖原始账本。默认仍拒绝替换任何有冲突的周。

### P7 brand evidence coverage
`GET /api/competitors/coverage?week=YYYY-MM-DD` (Monday; defaults to last completed week) reports verified samples, historical non-real counts and unknown brands separately. Unknown is not zero. The public RSS collector makes at most one alternative context-specific search for each brand without verified first-pass evidence, using the same date, identity and event checks.
