# tg-24h-watch

tg-24h-watch 是一个本地运行的 Telegram 群聊意向监听工具：增量扫描指定群聊消息，按关键词与方向规则筛出目标意向后写入本地队列，支持即时推送到多种通知渠道，并按设定时间发送每日汇总。

![tg-24h-watch 界面预览](docs/preview.png)

## 核心功能

- **多账号同步与隔离**：支持绑定多个 Telegram 账号同时监听，支持按账号独立配置代理（SOCKS5/HTTP）、独立设备指纹与 `api_id`/`api_hash`、错峰扫描与异常隔离，重复群聊自动去重。
- **群聊范围与失效标记**：一键同步已加入群聊，按群名或 `@username` 搜索与批量开关；已退出或被移出的群会自动标为「已失效/已移出」，由你手动确认删除。
- **意向识别与发送人提取**：增量扫描消息，按求购 / 出售方向、产品词与排除词筛选强弱意向；自动提取发送人数字 ID 与 `@username`，支持一键复制 ID 或直接拉起客户端私聊。
- **命中队列**：支持按全部 / 强意向 / 弱意向筛选查看上下文，支持原消息直达跳转（本机 Telegram / AyuGram / 浏览器）。
- **多渠道推送与定时汇总**：支持 13 种通知渠道（Telegram Bot、企业微信、飞书、钉钉、Slack、Bark、Server酱、PushPlus、ntfy、Discord、SMTP 邮件、通用 Webhook），支持随机抖动（Jitter）定时增量扫描与每日定时汇总。
- **本地 Web 控制台**：内置扫码登录与两步验证（2FA）、亮/暗双主题、五档视口自适应，数据全部保存在本地。

## AI 一键部署与配置提示词

克隆仓库后，直接把下面这段提示词发给你的 AI 助手（Antigravity / Claude Code / Cursor 等）即可自动完成部署与配置：

```text
请帮我部署并配置当前目录的 tg-24h-watch 项目，按以下流程执行：

1. 检查环境并安装依赖：确认 python3 可用，如无 .venv 则创建虚拟环境并安装依赖（.venv/bin/pip install telethon "python-socks[asyncio]"）。
2. 询问我的监听需求（用简洁的选择题或短问句一次问完）：
   - 想监控什么产品/服务？（列出关键词，如 cursor、claude、workbuddy 等）
   - 监听方向：只看求购、只看出售，还是两者都要？
   - 排除词有哪些？（如接码、广告位、群规等）
   - 希望推送到哪个通知渠道？（如 Telegram Bot、企业微信、飞书、钉钉、Bark 等，暂不配置也可）
3. 根据我的回答更新 config.json 中的 intent（以及通知渠道配置，若有），运行 watch.py 的 compile_patterns 确认规则无报错。
4. 在后台启动服务（./run_ui.sh，监听 http://127.0.0.1:8765），确认服务正常响应。
5. 引导我打开 http://127.0.0.1:8765 完成以下最后两步：
   - 在「账号与定时」页面用手机 Telegram 扫码登录；
   - 在「群聊范围」同步群聊并开启需要监听的群，然后点击一次手动扫描验证效果。
```

## 快速开始

```bash
python3 -m venv .venv
.venv/bin/pip install telethon "python-socks[asyncio]"
./run_ui.sh
```

启动后在浏览器打开 `http://127.0.0.1:8765` 完成扫码登录与规则配置即可。
