# 网页版聊天室 —— 部署到 Render 免费额度上线

这一版和裸 socket 版本聊天内容完全一样，区别是：**改用了 WebSocket（基于 HTTP 的标准协议）**，
所以浏览器能直接连，也能免费部署到 Render 这类平台上，朋友直接打开一个网址就能聊天，
不需要开 VS Code、不需要终端、不需要改 IP、不需要碰防火墙。

## 文件说明

- `app.py` —— 服务器，用 `aiohttp` 库同时提供网页 + WebSocket 聊天服务
- `index.html` —— 聊天室的网页界面（浏览器里看到的东西）
- `requirements.txt` —— 依赖清单，Render 部署时会自动安装
- `test_ws.py` —— 我用来验证功能的测试脚本，部署时不需要管它

## 第一步：本地先测试一遍

确保三个文件（`app.py`、`index.html`、`requirements.txt`）在同一个文件夹里。

终端里 `cd` 到这个文件夹，然后：

```bash
pip install aiohttp
python app.py
```

看到：
```
服务器启动，监听端口 8080 ...
```

打开浏览器，访问：
```
http://127.0.0.1:8080
```

输入昵称，应该能看到聊天界面。可以再开一个浏览器隐私窗口（无痕模式），用不同昵称登录，
两个窗口之间互相发消息试试。

## 第二步：把代码传到 GitHub

Render 是通过读取 GitHub 仓库来部署的，所以先要把这几个文件放到 GitHub 上：

1. 去 https://github.com 注册/登录账号（如果还没有的话）
2. 点右上角 "+" → "New repository"，随便起个名字，比如 `my-chatroom`，选 Public 或 Private 都行，创建
3. 把 `app.py`、`index.html`、`requirements.txt` 这三个文件上传到这个仓库
   （最简单的方式：在仓库页面点 "Add file" → "Upload files"，把三个文件拖进去，点 "Commit changes"）

## 第三步：注册 Render，连接仓库部署

1. 去 https://render.com 用 GitHub 账号登录（免费，不需要信用卡）
2. 点 "New +" → "Web Service"
3. 选择刚才创建的那个 GitHub 仓库，点 "Connect"
4. 填写部署配置：
   - **Name**：随便起，比如 `my-chatroom`
   - **Runtime**：选 `Python 3`
   - **Build Command**：`pip install -r requirements.txt`
   - **Start Command**：`python app.py`
   - **Instance Type**：选 `Free`
5. 点 "Create Web Service"

Render 会自动拉取代码、安装依赖、启动服务，大概等 1-3 分钟。

## 第四步：拿到网址，分享给朋友

部署成功后，页面顶部会显示一个网址，类似：
```
https://my-chatroom.onrender.com
```

**这个网址就是你的聊天室地址**，发给朋友，他直接用浏览器打开，输入昵称就能聊天了。
不需要装任何软件，手机上用浏览器打开也一样能用。

## 需要注意的点

- **免费额度会休眠**：如果聊天室超过 15 分钟没人访问，Render 会让它自动"睡觉"，
  下次有人打开链接时，需要等大概 30-60 秒"醒过来"，之后就正常了。这是免费额度的限制，
  想要一直在线不休眠，需要升级到付费版（每月 7 美元起）。
- **数据不会保存**：现在这版聊天记录只存在内存里，服务重启（比如休眠后被唤醒）聊天记录会清空。
  如果想要"历史消息"这种功能，需要加数据库，这个可以后面再聊。
- **改代码后要重新部署**：以后如果你想改 `app.py` 或 `index.html`，改完之后要重新上传到 GitHub，
  Render 会自动检测到更新并重新部署（不需要手动点什么按钮）。

## 和之前裸 socket 版本的核心区别，快速回顾

| | 裸 socket 版 | WebSocket 版 |
|---|---|---|
| 通信协议 | 自己定义的规则 | 标准 WebSocket（基于 HTTP） |
| 客户端 | 需要专门的 Python 脚本 | 浏览器直接访问网址 |
| 部署 | 需要自己的服务器 + 开放端口 | 可以用平台免费额度 |
| 跨设备聊天 | 要处理局域网 IP、防火墙 | 有网就能用，不用管 IP |
