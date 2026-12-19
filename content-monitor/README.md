# Content Updates Monitor

独立于职位监控脚本的内容更新监控器（GitHub Actions `content-updates.yml`，每小时第 43 分运行）。当前监控：
- Anthropic 技术博客 <https://www.anthropic.com/engineering>（官方没有 RSS，解析列表页；网站只给日期，邮件里只显示日期）
- OpenAI 技术博客 RSS <https://openai.com/news/engineering/rss.xml>
- ByteByteGo 博客 RSS
- YouTube 频道更新（通过频道页自动解析 feed）

职位监控 `canada-software-jobs.yml` 已于 2026-12-18 停掉定时运行，只能在 Actions 页面手动触发。

## 1) 安装

```powershell
cd "C:\Users\whtit\OneDrive\Documents\New project\python-scripts-repo"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r content-monitor/requirements.txt
```

## 2) 配置邮箱

```powershell
$env:SMTP_USER="你的Gmail地址"
$env:SMTP_PASSWORD="你的16位AppPassword"
```

## 3) 配置监控源

编辑 `content-monitor/sources.json`：
- `poll_interval_minutes`：轮询间隔（分钟）
- `max_post_age_days_for_email`：仅发送最近 N 天发布内容
- `sources.anthropic`：anthropic.com 的文章列表页（如 `/engineering`）
- `sources.rss`：RSS/Atom 源
- `sources.youtube`：YouTube 源（支持 `feed_url`、`channel_id` 或 `channel_url`）

## 3.5) Claude 中文摘要（可选）

`sources.json` 的 `ai_summary` 打开后，每篇新博客（Anthropic 和 RSS 来源）会先抓正文，再用 Claude API（官方 `anthropic` Python SDK）生成 3 到 5 句的中文摘要，附在邮件里（「AI 摘要」）。

- 需要 Anthropic API key：在仓库 Settings → Secrets and variables → Actions 里加一个名为 `ANTHROPIC_API_KEY` 的 secret（key 在 https://platform.claude.com 创建）。没有这个 secret 时照常发邮件，只是没有摘要。
- 模型默认 `claude-opus-5-5`，effort 为 `low`。可以改 `ai_summary.model` / `ai_summary.effort`，或设环境变量 `AI_SUMMARY_MODEL`。正文最多传 30000 字符，一篇大约几美分。
- 开启了服务端 fallback：如果 Claude 因安全分类器拒绝，同一次调用里自动换模型重试。
- GitHub Models 已于 2026-07-30 退役，不能再用 `GITHUB_TOKEN` 调模型。
- 摘要失败（抓不到正文、key 错误、超时、拒绝）只会让那一条没有摘要，不影响邮件。

## 4) 运行

首次只建立基线（默认不发送历史内容）：

```powershell
python content-monitor/content_monitor.py --once
```

首次希望发送当前可见内容：

```powershell
python content-monitor/content_monitor.py --once --send-initial-snapshot
```

本地调试（不发邮件）：

```powershell
python content-monitor/content_monitor.py --once --dry-run
```

## 5) 状态文件

默认状态文件：`content-monitor/.content_monitor_state.json`  
用于去重与失败重试（邮件发送失败会保留待发送队列）。
邮件发送失败时脚本会以非零状态退出，因此 GitHub Action 会显示失败，而不是假成功。
