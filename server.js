// server.js
// Бэкенд «Умного буфера обмена».
// Стек: Node.js + Express (раздача статики) + Socket.io (реалтайм-обмен).
// Все данные хранятся ТОЛЬКО в оперативной памяти процесса (Map) и удаляются,
// как только последний участник покидает комнату.

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');
const path = require('path');

const app = express();
const server = http.createServer(app);

// Разрешаем передавать большие base64-файлы через сокет (по умолчанию лимит маленький)
const io = new Server(server, {
  maxHttpBufferSize: 25 * 1024 * 1024 // 25 МБ на одно сообщение/файл
});

const PORT = process.env.PORT || 3000;

// Раздаём статические файлы фронтенда
app.use(express.static(path.join(__dirname, 'public')));

/**
 * Хранилище комнат в оперативной памяти.
 * Структура одной комнаты:
 * {
 *   id: string,
 *   items: [ { id, type: 'text'|'file', ...данные, ts } ], // история сообщений комнаты
 *   users: Set<socket.id>
 * }
 */
const rooms = new Map();

// Генерация короткого случайного ID комнаты (например: "a1b2c3")
function generateRoomId() {
  let id;
  do {
    id = crypto.randomBytes(3).toString('hex'); // 6 символов
  } while (rooms.has(id));
  return id;
}

// Простая проверка на существование комнаты — используется REST-эндпоинтом
app.get('/api/room/:id/exists', (req, res) => {
  const exists = rooms.has(req.params.id);
  res.json({ exists });
});

io.on('connection', (socket) => {
  console.log(`[connect] ${socket.id}`);

  // Создание новой комнаты
  socket.on('room:create', (_payload, callback) => {
    const roomId = generateRoomId();
    rooms.set(roomId, {
      id: roomId,
      items: [],
      users: new Set()
    });
    console.log(`[room:create] ${roomId}`);
    callback({ ok: true, roomId });
  });

  // Присоединение к комнате (по ID)
  socket.on('room:join', (roomId, callback) => {
    const room = rooms.get(roomId);
    if (!room) {
      callback({ ok: false, error: 'Комната не найдена. Проверьте ID или ссылку.' });
      return;
    }

    socket.join(roomId);
    socket.data.roomId = roomId;
    room.users.add(socket.id);

    console.log(`[room:join] ${socket.id} -> ${roomId} (участников: ${room.users.size})`);

    // Отдаём новому участнику всю историю сообщений комнаты
    callback({ ok: true, roomId, items: room.items, usersCount: room.users.size });

    // Сообщаем остальным участникам об изменении числа онлайн
    io.to(roomId).emit('room:users', { usersCount: room.users.size });
  });

  // Новое текстовое сообщение в буфер
  socket.on('clip:text', (text) => {
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    if (!room || typeof text !== 'string' || !text.trim()) return;

    const item = {
      id: crypto.randomUUID(),
      type: 'text',
      content: text.trim(),
      ts: Date.now()
    };
    room.items.push(item);

    io.to(roomId).emit('clip:new', item);
  });

  // Новый файл/изображение в буфер (приходит как base64 dataURL)
  socket.on('clip:file', (file) => {
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    if (!room || !file || !file.data || !file.name) return;

    const item = {
      id: crypto.randomUUID(),
      type: 'file',
      name: file.name,
      mime: file.mime || 'application/octet-stream',
      size: file.size || 0,
      isImage: (file.mime || '').startsWith('image/'),
      data: file.data, // dataURL: "data:<mime>;base64,...."
      ts: Date.now()
    };
    room.items.push(item);

    io.to(roomId).emit('clip:new', item);
  });

  // Выход из комнаты по кнопке «Выйти»
  socket.on('room:leave', () => {
    leaveCurrentRoom(socket);
  });

  socket.on('disconnect', () => {
    console.log(`[disconnect] ${socket.id}`);
    leaveCurrentRoom(socket);
  });

  function leaveCurrentRoom(socket) {
    const roomId = socket.data.roomId;
    if (!roomId) return;

    const room = rooms.get(roomId);
    if (!room) return;

    room.users.delete(socket.id);
    socket.leave(roomId);
    socket.data.roomId = null;

    console.log(`[room:leave] ${socket.id} <- ${roomId} (осталось: ${room.users.size})`);

    if (room.users.size === 0) {
      // Комната пуста — полностью удаляем её из памяти вместе со всеми данными
      rooms.delete(roomId);
      console.log(`[room:destroy] ${roomId} (все данные очищены)`);
    } else {
      io.to(roomId).emit('room:users', { usersCount: room.users.size });
    }
  }
});

server.listen(PORT, () => {
  console.log(`Умный буфер обмена запущен: http://localhost:${PORT}`);
});
