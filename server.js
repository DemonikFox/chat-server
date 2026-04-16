const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 3000;
const server = http.createServer();
const wss = new WebSocket.Server({ server });

// Хранилище данных в памяти сервера
let users = [];
let groups = [];
let userSessions = new Map(); // nick -> { ws, lastSeen }

// Рассылка всем
function broadcast(data, excludeNick = null) {
    const message = JSON.stringify(data);
    for (const [nick, session] of userSessions) {
        if (session.ws.readyState === WebSocket.OPEN && nick !== excludeNick) {
            session.ws.send(message);
        }
    }
}

// Отправка конкретному пользователю
function sendToUser(nick, data) {
    const session = userSessions.get(nick);
    if (session && session.ws.readyState === WebSocket.OPEN) {
        session.ws.send(JSON.stringify(data));
    }
}

wss.on('connection', (ws, req) => {
    let currentUser = null;
    
    ws.on('message', async (data) => {
        try {
            const msg = JSON.parse(data);
            console.log('📨 Получено:', msg.type, msg.nick || '');
            
            switch(msg.type) {
                case 'register':
                case 'login':
                    // Регистрация или вход
                    const existingUser = users.find(u => u.nick === msg.nick);
                    
                    if (msg.action === 'register') {
                        if (existingUser) {
                            ws.send(JSON.stringify({ type: 'error', text: 'Никнейм уже занят' }));
                            return;
                        }
                        users.push({
                            nick: msg.nick,
                            name: msg.name,
                            phone: msg.phone,
                            email: msg.email || '',
                            registeredAt: new Date().toISOString()
                        });
                    }
                    
                    currentUser = msg.nick;
                    userSessions.set(currentUser, { ws, lastSeen: Date.now() });
                    
                    // Отправляем данные пользователя
                    ws.send(JSON.stringify({
                        type: 'auth_success',
                        user: users.find(u => u.nick === msg.nick),
                        allUsers: users.filter(u => u.nick !== msg.nick),
                        groups: groups.filter(g => g.members.includes(msg.nick))
                    }));
                    
                    // Уведомляем всех об онлайн статусе
                    broadcast({ type: 'user_online', nick: currentUser }, currentUser);
                    break;
                    
                case 'get_users':
                    ws.send(JSON.stringify({
                        type: 'users_list',
                        users: users.filter(u => u.nick !== currentUser)
                    }));
                    break;
                    
                case 'send_friend_request':
                    // Сохраняем заявку в памяти
                    const requestKey = `request_${msg.fromNick}_${msg.toNick}`;
                    sendToUser(msg.toNick, {
                        type: 'friend_request',
                        fromNick: msg.fromNick,
                        fromName: msg.fromName,
                        fromPhone: msg.fromPhone
                    });
                    ws.send(JSON.stringify({ type: 'request_sent', toNick: msg.toNick }));
                    break;
                    
                case 'accept_friend':
                    // Уведомляем отправителя что заявка принята
                    sendToUser(msg.toNick, {
                        type: 'friend_accepted',
                        byNick: currentUser,
                        byName: msg.byName
                    });
                    break;
                    
                case 'private_message':
                    // Отправляем личное сообщение
                    sendToUser(msg.toNick, {
                        type: 'private_message',
                        from: currentUser,
                        text: msg.text,
                        time: new Date().toLocaleTimeString()
                    });
                    ws.send(JSON.stringify({
                        type: 'message_sent',
                        to: msg.toNick,
                        text: msg.text
                    }));
                    break;
                    
                case 'create_group':
                    const newGroup = {
                        id: 'group_' + Date.now(),
                        name: msg.groupName,
                        creator: currentUser,
                        members: [currentUser, ...(msg.members || [])],
                        messages: [],
                        createdAt: new Date().toISOString()
                    };
                    groups.push(newGroup);
                    
                    // Уведомляем всех участников
                    newGroup.members.forEach(member => {
                        sendToUser(member, {
                            type: 'group_created',
                            group: newGroup
                        });
                    });
                    break;
                    
                case 'group_message':
                    const group = groups.find(g => g.id === msg.groupId);
                    if (group) {
                        const message = {
                            type: 'group_message',
                            from: currentUser,
                            text: msg.text,
                            groupId: msg.groupId,
                            groupName: group.name,
                            time: new Date().toLocaleTimeString()
                        };
                        group.members.forEach(member => {
                            sendToUser(member, message);
                        });
                    }
                    break;
                    
                case 'add_to_group':
                    const targetGroup = groups.find(g => g.id === msg.groupId);
                    if (targetGroup && !targetGroup.members.includes(msg.newMember)) {
                        targetGroup.members.push(msg.newMember);
                        sendToUser(msg.newMember, {
                            type: 'added_to_group',
                            group: targetGroup
                        });
                        broadcast({
                            type: 'group_updated',
                            group: targetGroup
                        });
                    }
                    break;
                    
                case 'leave_group':
                    const leaveGroup = groups.find(g => g.id === msg.groupId);
                    if (leaveGroup) {
                        leaveGroup.members = leaveGroup.members.filter(m => m !== currentUser);
                        broadcast({
                            type: 'group_updated',
                            group: leaveGroup
                        });
                    }
                    break;
                    
                case 'ping':
                    ws.send(JSON.stringify({ type: 'pong', time: Date.now() }));
                    break;
            }
        } catch(e) {
            console.error('Ошибка обработки:', e);
        }
    });
    
    ws.on('close', () => {
        if (currentUser) {
            userSessions.delete(currentUser);
            broadcast({ type: 'user_offline', nick: currentUser });
            console.log(`👋 ${currentUser} отключился`);
        }
    });
});

// Heartbeat проверка
setInterval(() => {
    const now = Date.now();
    for (const [nick, session] of userSessions) {
        if (now - session.lastSeen > 60000) {
            session.ws.terminate();
            userSessions.delete(nick);
            broadcast({ type: 'user_offline', nick });
        }
    }
}, 30000);

server.listen(PORT, () => {
    console.log(`
╔══════════════════════════════════════════════════════╗
║     🚀 ЧАТ СЕРВЕР ЗАПУЩЕН!                          ║
╠══════════════════════════════════════════════════════╣
║  📡 WebSocket: ws://localhost:${PORT}                 ║
║  👥 Готов к подключению!                             ║
╚══════════════════════════════════════════════════════╝
    `);
});
