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
