const { WebSocketServer } = require('ws');

const wss = new WebSocketServer({ port: process.env.PORT || 8181 });

console.log('[Server] Сервер синхронизации запущен...');

// Хранилище данных в оперативной памяти
let serverPlaylist = [];
const users = new Map(); // uid -> { ws, userData }

function broadcast(message, excludeWs = null) {
    wss.clients.forEach(client => {
        if (client !== excludeWs && client.readyState === client.OPEN) {
            try {
                client.send(JSON.stringify(message));
            } catch (err) {
                console.error('[Server] Ошибка при трансляции сообщения:', err);
            }
        }
    });
}

function sendToUser(uid, message) {
    const user = users.get(uid);
    if (user && user.ws && user.ws.readyState === user.ws.OPEN) {
        try {
            user.ws.send(JSON.stringify(message));
        } catch (err) {
            console.error(`[Server] Ошибка отправки сообщения пользователю ${uid}:`, err);
        }
    }
}

wss.on('connection', (ws) => {
  console.log('[Server] Новый участник подключился.');
  let currentUserUid = null;

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message.toString());
      const { type, payload } = data;

      switch (type) {
        case 'client-connect': {
          const { uid, shortId, nickname, username, avatar, about, status, regDate } = payload;
          currentUserUid = uid;
          users.set(uid, {
            ws,
            userData: {
              uid, shortId, nickname, username, avatar, about, status, regDate,
              friends: users.get(uid)?.userData.friends || [],
              incomingRequests: users.get(uid)?.userData.incomingRequests || [],
              outgoingRequests: users.get(uid)?.userData.outgoingRequests || [],
            }
          });
          console.log(`[Server] Пользователь ${nickname} (${uid}) подключился.`);
          ws.send(JSON.stringify({ type: 'connected', userData: users.get(uid).userData }));
          // Уведомить друзей о том, что пользователь в сети
          users.get(uid).userData.friends.forEach(friendUid => sendToUser(friendUid, { type: 'friend-status-update', payload: { uid, status: 'online' } }));
          break;
        }

        case 'update-user-data': {
            const newUsername = payload.username;
            // Проверка на уникальность username
            let isUsernameTaken = false;
            for (const [uid, user] of users.entries()) {
                if (user.userData.username === newUsername && uid !== currentUserUid) {
                    isUsernameTaken = true;
                    break;
                }
            }

            if (isUsernameTaken) {
                ws.send(JSON.stringify({ type: 'update-user-error', payload: { message: 'Этот username уже занят.' } }));
            } else {
                const user = users.get(currentUserUid);
                if (user) {
                    user.userData = { ...user.userData, ...payload };
                    ws.send(JSON.stringify({ type: 'update-user-success', payload: user.userData }));
                    console.log(`[Server] Данные пользователя ${user.userData.nickname} обновлены.`);
                }
            }
            break;
        }

        case 'search-users': {
            const { query } = payload;
            const results = [];
            for (const user of users.values()) {
                if (user.userData.username.includes(query) || String(user.userData.shortId).includes(query)) {
                    results.push(user.userData);
                }
            }
            ws.send(JSON.stringify({ type: 'search-results', payload: results }));
            break;
        }

        case 'get-user-profile': {
            const user = users.get(payload.uid);
            if (user) {
                ws.send(JSON.stringify({ type: 'user-profile-data', payload: user.userData }));
            }
            break;
        }

        case 'send-friend-request': {
            const { fromUid, toUid } = payload;
            const sender = users.get(fromUid);
            const recipient = users.get(toUid);

            if (sender && recipient) {
                // Добавляем в исходящие отправителю
                if (!sender.userData.outgoingRequests.includes(toUid)) {
                    sender.userData.outgoingRequests.push(toUid);
                }
                // Добавляем во входящие получателю
                if (!recipient.userData.incomingRequests.includes(fromUid)) {
                    recipient.userData.incomingRequests.push(fromUid);
                }
                // Отправляем уведомление получателю, если он онлайн
                sendToUser(toUid, { type: 'friend-request-received', payload: { from: sender.userData } });
                // Отправляем подтверждение отправителю
                sendToUser(fromUid, { type: 'friend-request-sent', payload: { to: recipient.userData } });
            }
            break;
        }

        case 'accept-friend-request': {
            const { fromUid, toUid } = payload; // from - кто принял, to - кто отправил
            const acceptor = users.get(fromUid);
            const sender = users.get(toUid);

            if (acceptor && sender) {
                // Обновляем списки заявок
                acceptor.userData.incomingRequests = acceptor.userData.incomingRequests.filter(uid => uid !== toUid);
                sender.userData.outgoingRequests = sender.userData.outgoingRequests.filter(uid => uid !== fromUid);

                // Добавляем в друзья
                if (!acceptor.userData.friends.includes(toUid)) acceptor.userData.friends.push(toUid);
                if (!sender.userData.friends.includes(fromUid)) sender.userData.friends.push(fromUid);

                // Отправляем обновления обоим пользователям
                sendToUser(fromUid, { type: 'friend-list-update', payload: acceptor.userData });
                sendToUser(toUid, { type: 'friend-list-update', payload: sender.userData });
                sendToUser(toUid, { type: 'notification', payload: { type: 'success', message: `${acceptor.userData.nickname} принял(а) вашу заявку.` } });
            }
            break;
        }

        case 'decline-friend-request':
        case 'cancel-friend-request': {
            const { fromUid, toUid } = payload;
            const userA = users.get(fromUid);
            const userB = users.get(toUid);

            if (userA && userB) {
                userA.userData.outgoingRequests = userA.userData.outgoingRequests.filter(uid => uid !== toUid);
                userA.userData.incomingRequests = userA.userData.incomingRequests.filter(uid => uid !== toUid);
                userB.userData.outgoingRequests = userB.userData.outgoingRequests.filter(uid => uid !== fromUid);
                userB.userData.incomingRequests = userB.userData.incomingRequests.filter(uid => uid !== fromUid);

                sendToUser(fromUid, { type: 'friend-list-update', payload: userA.userData });
                sendToUser(toUid, { type: 'friend-list-update', payload: userB.userData });
            }
            break;
        }

        case 'remove-friend': {
            const { fromUid, toUid } = payload;
            const userA = users.get(fromUid);
            const userB = users.get(toUid);

            if (userA && userB) {
                userA.userData.friends = userA.userData.friends.filter(uid => uid !== toUid);
                userB.userData.friends = userB.userData.friends.filter(uid => uid !== fromUid);

                sendToUser(fromUid, { type: 'friend-list-update', payload: userA.userData });
                sendToUser(toUid, { type: 'friend-list-update', payload: userB.userData });
            }
            break;
        }

        case 'update-status': {
            const user = users.get(currentUserUid);
            if (user) {
                user.userData.status = payload.status;
                user.userData.friends.forEach(friendUid => {
                    sendToUser(friendUid, { type: 'friend-status-update', payload: { uid: currentUserUid, status: payload.status } });
                });
            }
            break;
        }

        // --- Старая логика для плейлиста ---
        case 'addTrack':
          console.log(`[Server] Получен новый трек: ${payload.track.name}`);
          if (!serverPlaylist.some(p => p.url === payload.track.url)) {
              serverPlaylist.push(payload.track);
              broadcast({ type: 'addTrack', payload: { track: payload.track, user: payload.user }}, ws);
          }
          break;
      }
    } catch (error) {
      console.error('[Server] Ошибка обработки сообщения:', error);
    }
  });

  ws.on('close', () => {
    if (currentUserUid) {
        const user = users.get(currentUserUid);
        if (user) {
            console.log(`[Server] Пользователь ${user.userData.nickname} отключился.`);
            user.ws = null; // Помечаем, что ws неактивен, но сохраняем данные
            user.userData.status = 'offline';
            user.userData.friends.forEach(friendUid => sendToUser(friendUid, { type: 'friend-status-update', payload: { uid: currentUserUid, status: 'offline' } }));
        }
    } else {
        console.log('[Server] Участник отключился.');
    }
  });

  ws.on('error', (error) => {
    console.error('[Server] Ошибка WebSocket:', error);
  });

  // Отправляем текущий плейлист при подключении
  try {
    ws.send(JSON.stringify({
      type: 'fullPlaylist',
      playlist: serverPlaylist
    }));
  } catch (err) {
    console.error('[Server] Ошибка отправки полного плейлиста:', err);
  }
});
