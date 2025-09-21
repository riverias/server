const { WebSocketServer } = require('ws');

const wss = new WebSocketServer({ port: process.env.PORT || 8181 });

console.log('[Server] Сервер синхронизации запущен...');

let serverPlaylist = [];

wss.on('connection', (ws) => {
  console.log('[Server] Новый участник подключился.');

  try {
    ws.send(JSON.stringify({
      type: 'fullPlaylist',
      playlist: serverPlaylist
    }));
  } catch (err) {
    console.error('[Server] Ошибка отправки полного плейлиста:', err);
  }


  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message.toString());

      if (data.type === 'addTrack' && data.track) {
        console.log(`[Server] Получен новый трек: ${data.track.name}`);

        if (!serverPlaylist.some(p => p.url === data.track.url)) {
            serverPlaylist.push(data.track);

            wss.clients.forEach(client => {
                if (client !== ws && client.readyState === ws.OPEN) {
                    client.send(JSON.stringify({
                        type: 'addTrack',
                        track: data.track,
                        user: data.user
                    }));
                }
            });
        }
      }
    } catch (error) {
      console.error('[Server] Ошибка обработки сообщения:', error);
    }
  });

  ws.on('close', () => {
    console.log('[Server] Участник отключился.');
  });

  ws.on('error', (error) => {
    console.error('[Server] Ошибка WebSocket:', error);
  });
});
