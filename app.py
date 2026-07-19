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
import time
import asyncio
import libsql
from datetime import datetime, timezone
from pathlib import Path
from aiohttp import web, WSMsgType

# 保存所有在线连接： {ws连接对象: {"nickname": 昵称, "is_admin": 是否管理员}}
clients = {}

# Turso 数据库的连接信息，从环境变量读取（本地和 Render 上都要各设一份）
TURSO_DATABASE_URL = os.environ.get("TURSO_DATABASE_URL")
TURSO_AUTH_TOKEN = os.environ.get("TURSO_AUTH_TOKEN")

# 管理员密钥：加入时昵称填成 "真实昵称|这个密钥" 就能拿到删除消息的权限
# 本地测试和 Render 后台都要各设一份同名的环境变量，值自己定，不要写死在代码里
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN")

# 新人加入时，往前找多少条历史消息给他看
HISTORY_LIMIT = 50

# ---- 简单的防暴力破解：同一个 IP 在时间窗口内密钥试错太多次，就先不再判断了 ----
FAILED_ADMIN_ATTEMPTS = {}  # {ip: [失败时间戳, ...]}
MAX_ADMIN_ATTEMPTS = 5
ADMIN_ATTEMPT_WINDOW = 300  # 秒，5 分钟


def is_ip_blocked(ip: str) -> bool:
    """检查这个 IP 最近是不是密钥试错太多次了"""
    now = time.time()
    attempts = [t for t in FAILED_ADMIN_ATTEMPTS.get(ip, []) if now - t < ADMIN_ATTEMPT_WINDOW]
    FAILED_ADMIN_ATTEMPTS[ip] = attempts
    return len(attempts) >= MAX_ADMIN_ATTEMPTS


def record_failed_attempt(ip: str):
    FAILED_ADMIN_ATTEMPTS.setdefault(ip, []).append(time.time())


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
    cursor = conn.execute(
        "INSERT INTO messages (nickname, text, created_at) VALUES (?, ?, ?)",
        (nickname, text, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    msg_id = cursor.lastrowid
    conn.close()
    return msg_id


async def save_message(nickname: str, text: str):
    """把一条消息写进 Turso 数据库（异步包装，避免卡住整个服务器），返回这条消息的 id"""
    return await asyncio.to_thread(_save_message_sync, nickname, text)


def _get_recent_messages_sync(limit: int):
    conn = get_connection()
    cursor = conn.execute(
        "SELECT id, nickname, text, created_at FROM messages ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    rows = cursor.fetchall()
    conn.close()
    rows.reverse()  # 数据库里是"最新的在前面"，翻转成"最旧的在前面"方便显示
    return [
        {"id": row[0], "nickname": row[1], "text": row[2], "created_at": row[3]}
        for row in rows
    ]


async def get_recent_messages(limit: int = HISTORY_LIMIT):
    """取最近 limit 条消息，按时间从旧到新排好序返回（异步包装）"""
    return await asyncio.to_thread(_get_recent_messages_sync, limit)


def _delete_message_sync(msg_id: int):
    conn = get_connection()
    conn.execute("DELETE FROM messages WHERE id = ?", (msg_id,))
    conn.commit()
    conn.close()


async def delete_message(msg_id: int):
    """硬删除一条消息（异步包装）"""
    await asyncio.to_thread(_delete_message_sync, msg_id)


async def index(request):
    """访问首页时，返回聊天室的网页"""
    html_path = Path(__file__).parent / "index.html"
    return web.FileResponse(html_path)


async def broadcast(message: dict, exclude_ws=None):
    """把消息（字典格式，会转成 JSON）发给所有在线的人"""
    text = json.dumps(message, ensure_ascii=False)
    dead = []
    for ws in clients:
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


async def websocket_handler(request):
    """处理 /ws 这个 WebSocket 连接，逻辑和之前裸 socket 版本的 handle_client 很像"""
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)

    nickname = None
    client_ip = request.remote
    try:
        # 约定：客户端连上后，第一条消息发送昵称信息
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)

                if data.get("type") == "join":
                    raw_nickname = data.get("nickname", "").strip() or f"游客{id(ws) % 10000}"

                    # 昵称里如果带 "|"，"|" 后面那部分当作管理员密钥来判断，
                    # 不管对不对，显示给别人看的昵称都只取 "|" 前面那部分
                    is_admin = False
                    if "|" in raw_nickname:
                        display_name, _, token_attempt = raw_nickname.partition("|")
                        nickname = display_name.strip() or f"游客{id(ws) % 10000}"
                        if is_ip_blocked(client_ip):
                            print(f"[管理员] {client_ip} 密钥尝试次数过多，暂时忽略")
                        elif ADMIN_TOKEN and token_attempt == ADMIN_TOKEN:
                            is_admin = True
                        else:
                            record_failed_attempt(client_ip)
                    else:
                        nickname = raw_nickname

                    clients[ws] = {"nickname": nickname, "is_admin": is_admin}
                    print(f"[连接] {nickname} 加入聊天室，当前在线 {len(clients)} 人"
                          + ("（管理员）" if is_admin else ""))
                    await broadcast(
                        {"type": "system", "text": f"{nickname} 加入了聊天室"},
                        exclude_ws=ws,
                    )
                    # 单独告诉这个新用户当前在线人数
                    await ws.send_str(json.dumps(
                        {"type": "system", "text": f"欢迎 {nickname}！当前在线 {len(clients)} 人"},
                        ensure_ascii=False,
                    ))
                    # 只发给这个连接自己：告诉前端要不要显示删除按钮，
                    # 这条消息不会广播出去，别人不会知道谁是管理员
                    await ws.send_str(json.dumps(
                        {"type": "self_info", "is_admin": is_admin},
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
                        msg_id = await save_message(nickname, text)
                        # 这里不排除发送者自己：这样每个人（包括自己）收到的都是
                        # 服务器返回的、带真实 id 的版本，删除功能才能对上号
                        await broadcast(
                            {"type": "message", "id": msg_id, "nickname": nickname, "text": text}
                        )

                elif data.get("type") == "typing" and nickname:
                    # 有人正在输入，转发给除自己以外的所有人；不落库，纯内存转发
                    await broadcast(
                        {"type": "typing", "nickname": nickname},
                        exclude_ws=ws,
                    )

                elif data.get("type") == "stop_typing" and nickname:
                    # 停止输入（发送了消息，或者清空了输入框）
                    await broadcast(
                        {"type": "stop_typing", "nickname": nickname},
                        exclude_ws=ws,
                    )

                elif data.get("type") == "delete":
                    info = clients.get(ws)
                    if info and info.get("is_admin"):
                        msg_id = data.get("id")
                        if msg_id is not None:
                            print(f"[管理员删除] {nickname} 删除了消息 id={msg_id}")
                            await delete_message(msg_id)
                            await broadcast({"type": "deleted", "id": msg_id})

            elif msg.type == WSMsgType.ERROR:
                print(f"WebSocket 出错: {ws.exception()}")

    finally:
        clients.pop(ws, None)
        if nickname:
            print(f"[断开] {nickname} 离开了聊天室，当前在线 {len(clients)} 人")
            await broadcast({"type": "system", "text": f"{nickname} 离开了聊天室"})
            # 断线的人如果之前正在输入，顺带告诉大家他不输入了
            await broadcast({"type": "stop_typing", "nickname": nickname})
            # 把最新的在线人数广播给剩下还在的人
            await broadcast_presence()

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
