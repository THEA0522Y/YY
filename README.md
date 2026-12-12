# TME TALK

TREASURE 粉丝自制的匿名聊天室（非官方）。1V1 随机 / 三人小房间（随机匹配，随时可以退出），支持简中、繁中、English、日本語、한국어。

本地运行：`python3 server.py`，然后打开 http://localhost:8000

部署到 Render：Start Command 填 `python server.py`，环境变量设 `TRUST_PROXY=1`。

## 广场便签永久保存（Upstash Redis，免费）

不设置的话，便签存在 `notes.json`，Render 免费版重启/重新部署后会清空。

1. 在 https://upstash.com 注册，Create Database → Redis，区域选离 Render 服务近的（如 Oregon / us-west-2）
2. 在数据库页面的 REST API 区域复制 `UPSTASH_REDIS_REST_URL` 和 `UPSTASH_REDIS_REST_TOKEN`
3. Render → 服务 → Environment，添加这两个环境变量，保存后重新部署
4. 日志里出现「已连接 Upstash」就成功了
