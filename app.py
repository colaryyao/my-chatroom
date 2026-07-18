"""
app.py —— 基于 WebSocket 的聊天室服务器（带聊天记录持久化，数据库换成 Turso）

和上一版的区别：
- 聊天记录不再存本地的 chat.db，而是存到 Turso（云端的 SQLite 兼容数据库）
- 需要两个环境变量：TURSO_DATABASE_URL 和 TURSO_AUTH_TOKEN
- 因为数据库操作现在是走网络请求，用 asyncio.to_thread() 包了一层，
  避免每次读写数据库时把整个服务器卡住（阻塞 aiohttp 的事件循环）

运行方式（本地测试）：
    export TURSO_DATABASE_URL="libsql://你的数据库地址.turso.io"
    export TURSO_AUTH_TOKEN="你的token"
    python3 app.py
然后浏览器打开 http://127.0.0.1:8080

部署到 Render 时：
- Render 会自动设置 PORT 环境变量，代码里已经处理好了
- 需要在 Render 后台手动加上 TURSO_DATABASE_URL 和 TURSO_AUTH_TOKEN 这两个环境变量
  （Dashboard → 你的服务 → Environment → Add Environment Variable）

⚠️ 之前 Render 免费磁盘"重启就清空"的问题，换成 Turso 之后就不存在了 ——
数据存在 Turso 云端，跟 Render 服务器本身的磁盘没关系，服务重启、重新部署都不会丢数据。
"""

import os
import json
import asyncio
import libsql
from datetime import datetime, timezone
from pathlib import Path
from aiohttp import web, WSMsgType

# 保存所有在线连接： {ws连接对象: 昵称}
clients = {}

# 记录"已经公开宣布在线"的昵称集合——只有这个集合的状态发生变化，才广播加入/离开消息
announced_nicknames = set()

# 保存每个昵称"待确认"的定时检查任务：{昵称: 定时任务}
# 不管是加入还是断开，都会重新排一次队；只有这个人一段时间内不再有新动静，
# 才真正去判断他现在到底在不在线，避免因为网络延迟导致"先连后断"或"先断后连"判断出错
pending_presence_checks = {}

# 断开或加入后等几秒，确认这段时间内状态是否稳定下来了再广播
# 本地测试时几十毫秒就能重连，但部署到 Render 之后要经过真实网络，刷新一次
# （重新下载网页 + 重新建立 WebSocket）可能要好几秒，所以这个值要留够余量
PRESENCE_DEBOUNCE_SECONDS = 8

# Turso 数据库的连接信息，从环境变量读取（本地和 Render 上都要各设一份）
TURSO_DATABASE_URL = os.environ.get("TURSO_DATABASE_URL")
TURSO_AUTH_TOKEN = os.environ.get("TURSO_AUTH_TOKEN")

# 新人加入时，往前找多少条历史消息给他看
HISTORY_LIMIT = 50


def get_connection():
    """建一个新的 Turso 数据库连接。每次调用都新建，逻辑简单、不用管连接复用的问题。"""
    if not TURSO_DATABASE_URL or not TURSO_AUTH_TOKEN:
        raise RuntimeError(
            "没有找到 TURSO_DATABASE_URL / TURSO_AUTH_TOKEN 环境变量，"
            "请先设置好这两个环境变量再启动服务器"
        )
    return libsql.connect(database=TURSO_DATABASE_URL, auth_token=TURSO_AUTH_TOKEN)


def init_db():
    """程序启动时调用一次：如果表不存在就建一张（这是同步/阻塞的操作，只在启动时跑一次没关系）"""
    conn = get_connection()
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


def _save_message_sync(nickname: str, text: str):
    """真正写数据库的部分，是会阻塞的网络请求，所以单独抽出来，外面用 to_thread 包一层再调用"""
    conn = get_connection()
    conn.execute(
        "INSERT INTO messages (nickname, text, created_at) VALUES (?, ?, ?)",
        (nickname, text, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    conn.close()


async def save_message(nickname: str, text: str):
    """把一条消息写进 Turso 数据库（异步包装，避免卡住整个服务器）"""
    await asyncio.to_thread(_save_message_sync, nickname, text)


def _get_recent_messages_sync(limit: int):
    conn = get_connection()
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


async def get_recent_messages(limit: int = HISTORY_LIMIT):
    """取最近 limit 条消息，按时间从旧到新排好序返回（异步包装）"""
    return await asyncio.to_thread(_get_recent_messages_sync, limit)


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


async def broadcast_presence():
    """把最新的在线人数广播给所有人，每次有人加入/离开都要调用一次"""
    await broadcast({"type": "presence", "count": len(clients)})


def schedule_presence_check(nickname: str):
    """
    不管这次是"加入"还是"断开"，都调用这个函数：
    先取消这个昵称之前排的队（如果有），再重新排一次队。
    等 PRESENCE_DEBOUNCE_SECONDS 秒后，如果这期间这个昵称没有再触发新的
    加入/断开事件，就去看一眼它现在到底在不在线，跟"上次公开宣布的状态"比一下，
    状态变了才真的广播消息——这样不管加入和断开这两个信号谁先到，最终判断都是对的。
    """
    old_task = pending_presence_checks.pop(nickname, None)
    if old_task:
        old_task.cancel()

    async def _check():
        try:
            await asyncio.sleep(PRESENCE_DEBOUNCE_SECONDS)
        except asyncio.CancelledError:
            return  # 等待期间又有新动静，被取消了，交给最新排的那个任务处理
        pending_presence_checks.pop(nickname, None)
        currently_present = nickname in clients.values()
        if currently_present and nickname not in announced_nicknames:
            announced_nicknames.add(nickname)
            await broadcast({"type": "system", "text": f"{nickname} 加入了聊天室"})
        elif not currently_present and nickname in announced_nicknames:
            announced_nicknames.discard(nickname)
            await broadcast({"type": "system", "text": f"{nickname} 离开了聊天室"})
        # 状态没变化（比如只是刷新页面）就什么都不广播

    pending_presence_checks[nickname] = asyncio.create_task(_check())


async def websocket_handler(request):
    """处理 /ws 这个 WebSocket 连接，逻辑和之前裸 socket 版本的 handle_client 很像"""
    ws = web.WebSocketResponse(heartbeat=30)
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
                    # 不直接广播"加入了"，而是排进待确认队列，等状态稳定下来再判断
                    # 要不要真的广播（详见 schedule_presence_check 的说明）
                    schedule_presence_check(nickname)

                    # 单独告诉这个新用户当前在线人数
                    await ws.send_str(json.dumps(
                        {"type": "system", "text": f"欢迎 {nickname}！当前在线 {len(clients)} 人"},
                        ensure_ascii=False,
                    ))
                    # 把最新的在线人数广播给所有人（包括刚进来的这个人自己）
                    await broadcast_presence()

                    # 把最近的历史消息发给这个新用户，让他能看到之前聊了什么
                    history = await get_recent_messages()
                    if history:
                        await ws.send_str(json.dumps(
                            {"type": "history", "messages": history},
                            ensure_ascii=False,
                        ))

                elif data.get("type") == "message" and nickname:
                    text = data.get("text", "").strip()
                    if text:
                        print(f"[收到] {nickname}: {text}")
                        await save_message(nickname, text)
                        await broadcast(
                            {"type": "message", "nickname": nickname, "text": text},
                            exclude_ws=ws,
                        )

            elif msg.type == WSMsgType.ERROR:
                print(f"WebSocket 出错: {ws.exception()}")

    finally:
        clients.pop(ws, None)
        if nickname:
            print(f"[断开] {nickname} 连接断开，等待确认是否真的离开")
            # 先更新一次在线人数（这个可以立刻更新，用户看到人数变化没什么问题）
            await broadcast_presence()
            # 排进待确认队列，等状态稳定下来再判断要不要广播"离开了"
            schedule_presence_check(nickname)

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
