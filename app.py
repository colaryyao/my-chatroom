"""
app.py —— 基于 WebSocket 的聊天室服务器

和之前裸 socket 版本的区别：
- 用标准的 HTTP + WebSocket 协议，浏览器可以直接连接，不需要写专门的客户端程序
- 同一个程序，既负责发送网页（index.html），也负责处理聊天的 WebSocket 连接
- 可以直接部署到 Render 这类平台的免费额度上

运行方式（本地测试）：
    python3 app.py
然后浏览器打开 http://127.0.0.1:8080

部署到 Render 时，Render 会自动设置 PORT 环境变量，代码里已经处理好了。
"""

import os
import json
from pathlib import Path
from aiohttp import web, WSMsgType

# 保存所有在线连接： {ws连接对象: 昵称}
clients = {}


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

                elif data.get("type") == "message" and nickname:
                    text = data.get("text", "").strip()
                    if text:
                        print(f"[收到] {nickname}: {text}")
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
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/ws", websocket_handler)

    # Render 等平台会通过环境变量 PORT 告诉你该监听哪个端口
    port = int(os.environ.get("PORT", 8080))
    print(f"服务器启动，监听端口 {port} ...")
    web.run_app(app, host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
