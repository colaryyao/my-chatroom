"""
app.py —— 基于 WebSocket 的聊天室服务器（带聊天记录持久化）

和上一版的区别：
- 加了 SQLite 数据库（chat.db），每条消息发出去的同时也存进数据库
- 新用户加入时，会先收到最近的历史消息，不再是"从加入那一刻才开始看得到"

运行方式（本地测试）：
    python3 app.py
然后浏览器打开 http://127.0.0.1:8080

部署到 Render 时，Render 会自动设置 PORT 环境变量，代码里已经处理好了。

⚠️ 重要提醒（Render 免费额度的限制）：
Render 免费版的磁盘是"临时"的 —— 每次重新部署代码，或者服务被重建，
chat.db 文件都会被清空重来。这版数据库能保证"服务运行期间"消息不丢
（比如有人手机断网重连、刷新页面），但不能保证"永久"保存。
如果想要真正永久保存，后面需要用 Render 的付费 Persistent Disk，
或者换成外部的数据库服务，这个可以再往后聊。
"""

import os
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from aiohttp import web, WSMsgType

# 保存所有在线连接： {ws连接对象: 昵称}
clients = {}

# 数据库文件路径（和 app.py 放在同一个文件夹）
DB_PATH = Path(__file__).parent / "chat.db"

# 新人加入时，往前找多少条历史消息给他看
HISTORY_LIMIT = 50


def init_db():
    """程序启动时调用一次：如果表不存在就建一张"""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nickname TEXT NOT NULL,
            text TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()


def save_message(nickname: str, text: str):
    """把一条消息写进数据库"""
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO messages (nickname, text, created_at) VALUES (?, ?, ?)",
        (nickname, text, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    conn.close()


def get_recent_messages(limit: int = HISTORY_LIMIT):
    """取最近 limit 条消息，按时间从旧到新排好序返回"""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.execute(
        "SELECT nickname, text, created_at FROM messages ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    rows = cursor.fetchall()
    conn.close()
    rows.reverse()  # 数据库里是"最新的在前面"，翻转成"最旧的在前面"方便显示
    return [
        {"nickname": row[0], "text": row[1], "created_at": row[2]}
        for row in rows
    ]


async def index(request):
    """访问首页时，返回聊天室的网页"""
    html_path = Path(__file__).parent / "index.html"
    return web.FileResponse(html_path)


async def broadcast(message: dict, exclude_ws=None):
    """把消息（字典格式，会转成 JSON）发给所有在线的人"""
    text = json.dumps(message, ensure_ascii=False)
    dead = []
    for ws, name in clients.items():
        if ws is exclude_ws:
            continue
        try:
            await ws.send_str(text)
        except ConnectionResetError:
            dead.append(ws)
    for ws in dead:
        clients.pop(ws, None)


async def websocket_handler(request):
    """处理 /ws 这个 WebSocket 连接，逻辑和之前裸 socket 版本的 handle_client 很像"""
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    nickname = None
    try:
        # 约定：客户端连上后，第一条消息发送昵称信息
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)

                if data.get("type") == "join":
                    nickname = data.get("nickname", "").strip() or f"游客{id(ws) % 10000}"
                    clients[ws] = nickname
                    print(f"[连接] {nickname} 加入聊天室，当前在线 {len(clients)} 人")
                    await broadcast(
                        {"type": "system", "text": f"{nickname} 加入了聊天室"},
                        exclude_ws=ws,
                    )
                    # 单独告诉这个新用户当前在线人数
                    await ws.send_str(json.dumps(
                        {"type": "system", "text": f"欢迎 {nickname}！当前在线 {len(clients)} 人"},
                        ensure_ascii=False,
                    ))

                    # 把最近的历史消息发给这个新用户，让他能看到之前聊了什么
                    history = get_recent_messages()
                    if history:
                        await ws.send_str(json.dumps(
                            {"type": "history", "messages": history},
                            ensure_ascii=False,
                        ))

                elif data.get("type") == "message" and nickname:
                    text = data.get("text", "").strip()
                    if text:
                        print(f"[收到] {nickname}: {text}")
                        save_message(nickname, text)
                        await broadcast(
                            {"type": "message", "nickname": nickname, "text": text},
                            exclude_ws=ws,
                        )

            elif msg.type == WSMsgType.ERROR:
                print(f"WebSocket 出错: {ws.exception()}")

    finally:
        clients.pop(ws, None)
        if nickname:
            print(f"[断开] {nickname} 离开了聊天室，当前在线 {len(clients)} 人")
            await broadcast({"type": "system", "text": f"{nickname} 离开了聊天室"})

    return ws


def main():
    init_db()  # 启动前先确保数据库和表都建好了
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/ws", websocket_handler)

    # Render 等平台会通过环境变量 PORT 告诉你该监听哪个端口
    port = int(os.environ.get("PORT", 8080))
    print(f"服务器启动，监听端口 {port} ...")
    web.run_app(app, host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
