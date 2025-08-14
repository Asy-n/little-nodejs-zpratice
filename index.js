const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const { URL } = require('url');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/ws' });

// 存储结构
const clients = new Map();  // clientId → WebSocket
const sessions = new Map(); // sessionId → [clientId1, clientId2]

// WebSocket 连接处理
wss.on('connection', (ws, req) => {
  // 解析 URL 参数（格式：/ws?clientId=123&receivedId=456）
  const params = new URL(req.url, `http://${req.headers.host}`).searchParams;
  const clientId = params.get('clientId');
  const receivedId = params.get('receivedId');

  if (!clientId || !receivedId) {
    ws.close(1008, '缺少 clientId 或 receivedId');
    return;
  }

  // 存储客户端连接
  clients.set(clientId, ws);
  console.log(`客户端 ${clientId} 已连接，准备与 ${receivedId} 通话`);

  // 创建或加入会话（一对一）
  const sessionId = [clientId, receivedId].sort().join('_');
  if (!sessions.has(sessionId)) {
    sessions.set(sessionId, [clientId, receivedId]);
  }

  ws.on('message', (message) => {
    // 第一步：统一转换为字符串（如果是 Buffer/ArrayBuffer）
    let parsedMessage;
    if (message instanceof Buffer || message instanceof ArrayBuffer) {
      parsedMessage = message.toString(); // 或使用 TextDecoder
    } else {
      parsedMessage = message;
    }

    // 第二步：尝试解析 JSON（如果协议是 JSON）
    try {
      const msg = JSON.parse(parsedMessage);
      if (msg.type === 'heartbeat' && msg.data === 'ping') {
        ws.send(JSON.stringify({ type: 'heartbeat', data: 'pong' }));
        return;
      }
    } catch (e) {
      // 非 JSON 消息，按普通文本处理
      if (parsedMessage === 'ping') {
        ws.send('pong');
        return;
      }
    }

    // 第三步：处理业务消息
    const targetWs = clients.get(receivedId);
    if (targetWs && targetWs.readyState === WebSocket.OPEN) {
      targetWs.send(JSON.stringify({
        from: clientId,
        content: parsedMessage,
        timestamp: Date.now()
      }));
    } else {
      console.log(`接收方 ${receivedId} 不在线`);
    }
  });
  // 连接关闭时清理
  ws.on('close', () => {
    clients.delete(clientId);
    console.log(`客户端 ${clientId} 已断开`);
  });
});

// HTTP 接口示例
app.get('/api/session/:sessionId', (req, res) => {
  const session = sessions.get(req.params.sessionId);
  res.json(session || { error: '会话不存在' });
});
app.get('/test', (req, res) => {
  res.json({
    code: 200,
    data: {
      name: '张三',
      age: 18
    }
  });
});

server.listen(3000, () => console.log('Server running on port 3000'));