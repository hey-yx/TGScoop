# TGScoop

TGScoop 是一个本地运行的 Telegram 群聊意向监听工具：增量扫描指定群聊消息，按关键词与方向规则筛出目标意向后写入本地队列，支持即时推送到多种通知渠道，并按设定时间发送每日汇总。

![TGScoop 界面预览](docs/preview.png)

## 核心功能

- **命中队列与分诊**：在网页端查看命中列表（支持全部 / 强意向 / 弱意向筛选），查看完整上下文、触发规则与原消息链接，支持一键复制链接或直接拉起本机 Telegram / AyuGram 客户端。
- **监听规则配置**：可视化编辑求购/出售意向方向、产品关键词、排除词与补充说明，并实时预览生成的规则标准。
- **群聊范围管理**：同步已加入的 Telegram 群聊，按群名或 `@username` 搜索，一键开关各群监听状态。
- **多渠道推送**：基于 Python 标准库实现，支持 13 种通知渠道，每条渠道可独立启用、编辑与测试：
  - 办公协作：企业微信应用消息、企业微信群机器人、飞书机器人、钉钉机器人、Slack Webhook
  - 个人与移动端：Telegram Bot、Bark (iOS)、Server酱 (微信)、PushPlus、ntfy
  - 开发与邮件：Discord Webhook、邮件通知 (SMTP)、通用 Webhook
- **账号与定时调度**：内置后台调度线程，支持页面配置扫描间隔与每日汇总时间（北京时间），支持扫码登录与两步验证（2FA），界面支持亮/暗双主题切换。

## 组成

- `watch.py`：Telethon 客户端，增量扫描启用群聊，关键词预筛后写入 `data/state.db`。
- `ui.py`：本地网页管理服务（默认监听 `127.0.0.1:8765`），同时运行后台定时扫描与汇总线程。
- `notify.py`：通知投递模块，仅使用 Python 标准库。
- `web/index.html`：单文件管理界面（基于 UISpecs Umami 规范构建，支持桌面端与移动端响应式）。
- `config.json`：本地配置文件（存放 Telegram 参数、监听规则、定时与渠道密钥，已在 `.gitignore` 中忽略）。

## AI 一键部署与配置提示词

觉得手动配置麻烦？克隆仓库后，直接把下面这段提示词发给你的 AI 助手（Antigravity / Claude Code / Cursor 等）：

```text
请帮我部署并配置当前目录的 TGScoop 项目，按以下流程执行：

1. 检查环境并安装依赖：确认 python3 可用，如无 .venv 则创建虚拟环境并安装 telethon（.venv/bin/pip install telethon）。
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

## 环境准备与启动

```bash
python3 -m venv .venv
.venv/bin/pip install telethon
./run_ui.sh          # 或 env -u PYTHONPATH .venv/bin/python ui.py
```

启动后在浏览器打开 `http://127.0.0.1:8765` 即可完成扫码登录与规则配置。

## 防踢与账号说明

- 默认设备标识为 `TGScoop`（不再冒充 `Desktop`），会话保存在 `session/tgscoop.session`，避免与本机 Telegram 桌面端冲突。
- 支持在网页「账号与定时」中填写自己的 `api_id`、`api_hash` 和自定义 `device_model`，支持扫码登录与两步验证密码（2FA）。
- 退出监听会话时仅退出当前会话，不会影响手机或电脑上的其他客户端。

## 常用 CLI 命令

```bash
P="env -u PYTHONPATH .venv/bin/python watch.py"
$P status               # 检查 Telegram 会话
$P tick                 # 手动跑一次扫描（打印本次新候选）
$P digest --hours 24    # 手动生成汇总文本
```
