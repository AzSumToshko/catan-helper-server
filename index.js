import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import Database from 'better-sqlite3';
import cors from 'cors';
import { randomUUID } from 'crypto';

const app = express();
app.use(cors());
app.use(express.json());

const httpServer = createServer(app);
const io = new Server(httpServer, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    }
});

// Database Setup
const db = new Database('trades.db');
db.pragma('journal_mode = WAL');

// Initialize Schema
db.exec(`
  CREATE TABLE IF NOT EXISTS rooms (
    id TEXT PRIMARY KEY,
    pin TEXT UNIQUE,
    created_at INTEGER
  );

  CREATE TABLE IF NOT EXISTS players (
    id TEXT PRIMARY KEY,
    room_id TEXT,
    name TEXT,
    color TEXT,
    socket_id TEXT,
    is_turn INTEGER DEFAULT 0,
    FOREIGN KEY(room_id) REFERENCES rooms(id)
  );
  
  CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY,
    room_id TEXT,
    from_player_id TEXT,
    offer TEXT, -- JSON
    want TEXT, -- JSON
    status TEXT DEFAULT 'pending', 
    timestamp INTEGER,
    FOREIGN KEY(room_id) REFERENCES rooms(id),
    FOREIGN KEY(from_player_id) REFERENCES players(id)
  );

  CREATE TABLE IF NOT EXISTS history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id TEXT,
    description TEXT,
    timestamp INTEGER,
    FOREIGN KEY(room_id) REFERENCES rooms(id)
  );
`);

// Helpers
const getRoomPlayers = (roomId) => {
    return db.prepare('SELECT * FROM players WHERE room_id = ?').all(roomId).map(p => ({
        id: p.id,
        name: p.name,
        color: p.color,
        isTurn: !!p.is_turn
    }));
};

const getRoomTrades = (roomId) => {
    return db.prepare(`
        SELECT t.*, p.name as from_player_name
        FROM trades t
        LEFT JOIN players p ON t.from_player_id = p.id
        WHERE t.room_id = ? AND t.status = 'pending'
    `).all(roomId).map(t => {
        try {
            return {
                id: t.id,
                fromPlayerId: t.from_player_id,
                fromPlayerName: t.from_player_name || 'Unknown',
                offer: JSON.parse(t.offer),
                want: JSON.parse(t.want),
                status: t.status
            };
        } catch (e) {
            console.error('Failed to parse trade data:', t.id, e);
            return null;
        }
    }).filter(t => t !== null);
};

const getRoomHistory = (roomId) => {
    return db.prepare('SELECT description FROM history WHERE room_id = ? ORDER BY timestamp DESC LIMIT 50').all(roomId).map(h => h.description);
};

const broadcastRoomState = (roomId) => {
    const players = getRoomPlayers(roomId);
    const trades = getRoomTrades(roomId);
    const history = getRoomHistory(roomId);

    console.log(`Broadcasting to room ${roomId}: ${players.length} players, ${trades.length} trades`);

    io.to(roomId).emit('player_update', players);
    io.to(roomId).emit('trade_update', trades);
    io.to(roomId).emit('history_update', history);
};

const addHistory = (roomId, description) => {
    db.prepare('INSERT INTO history (room_id, description, timestamp) VALUES (?, ?, ?)').run(roomId, description, Date.now());
};

io.on('connection', (socket) => {
    console.log('Client connected:', socket.id);

    socket.on('create_room', ({ name, color }) => {
        const roomId = randomUUID();
        const pin = Math.floor(1000 + Math.random() * 9000).toString();
        const playerId = randomUUID();

        try {
            db.prepare('INSERT INTO rooms (id, pin, created_at) VALUES (?, ?, ?)').run(roomId, pin, Date.now());
            db.prepare('INSERT INTO players (id, room_id, name, color, socket_id, is_turn) VALUES (?, ?, ?, ?, ?, 0)').run(playerId, roomId, name, color, socket.id);

            socket.join(roomId);
            socket.emit('room_joined', {
                room: { id: roomId, pin },
                player: { id: playerId, name, color, isTurn: false },
                players: getRoomPlayers(roomId)
            });

            addHistory(roomId, `Room created. PIN: ${pin}`);
            broadcastRoomState(roomId);
        } catch (err) {
            console.error(err);
            socket.emit('error', 'Failed to create room');
        }
    });

    socket.on('join_room', ({ pin, name, color }) => {
        try {
            const room = db.prepare('SELECT * FROM rooms WHERE pin = ?').get(pin);
            if (!room) {
                return socket.emit('error', 'Room not found');
            }

            // Check for existing player with same name/color in this room to "reconnect"
            const existingPlayer = db.prepare('SELECT * FROM players WHERE room_id = ? AND name = ? AND color = ?').get(room.id, name, color);

            let playerId;
            if (existingPlayer) {
                // Reconnect: Update socket_id
                playerId = existingPlayer.id;
                db.prepare('UPDATE players SET socket_id = ? WHERE id = ?').run(socket.id, playerId);
                addHistory(room.id, `${name} reconnected`);
            } else {
                // Check if color is taken by someone else (different name)
                const colorTaken = db.prepare('SELECT * FROM players WHERE room_id = ? AND color = ?').get(room.id, color);
                if (colorTaken) {
                    return socket.emit('error', 'Color already taken');
                }

                playerId = randomUUID();
                db.prepare('INSERT INTO players (id, room_id, name, color, socket_id, is_turn) VALUES (?, ?, ?, ?, ?, 0)').run(playerId, room.id, name, color, socket.id);
                addHistory(room.id, `${name} joined as ${color}`);
            }

            socket.join(room.id);
            socket.emit('room_joined', {
                room: { id: room.id, pin: room.pin },
                player: { id: playerId, name, color, isTurn: !!existingPlayer?.is_turn },
                players: getRoomPlayers(room.id)
            });

            broadcastRoomState(room.id);

            // Send current state
            socket.emit('trade_update', getRoomTrades(room.id));
            socket.emit('history_update', getRoomHistory(room.id));

        } catch (err) {
            console.error('Error joining room:', err);
            socket.emit('error', 'Failed to join room');
        }
    });

    socket.on('claim_turn', () => {
        try {
            const player = db.prepare('SELECT * FROM players WHERE socket_id = ?').get(socket.id);
            if (!player) return;

            db.transaction(() => {
                db.prepare('UPDATE players SET is_turn = 0 WHERE room_id = ?').run(player.room_id);
                db.prepare('UPDATE players SET is_turn = 1 WHERE id = ?').run(player.id);
            })();

            addHistory(player.room_id, `${player.name} started their turn`);
            broadcastRoomState(player.room_id);
        } catch (err) {
            console.error('Error claiming turn:', err);
            socket.emit('error', 'Failed to claim turn');
        }
    });

    socket.on('create_offer', ({ offer, want }) => {
        try {
            const player = db.prepare('SELECT * FROM players WHERE socket_id = ?').get(socket.id);
            if (!player) {
                console.error('Player not found for socket:', socket.id);
                return;
            }

            // Validation
            if (!offer || !want) {
                console.error('Invalid offer data:', { offer, want });
                return;
            }

            const tradeId = randomUUID();
            db.prepare('INSERT INTO trades (id, room_id, from_player_id, offer, want, status, timestamp) VALUES (?, ?, ?, ?, ?, ?, ?)').run(
                tradeId, player.room_id, player.id, JSON.stringify(offer), JSON.stringify(want), 'pending', Date.now()
            );

            addHistory(player.room_id, JSON.stringify({ text: `${player.name} posted an offer`, by: player.name, offer, want }));
            broadcastRoomState(player.room_id);
        } catch (err) {
            console.error('Error creating offer:', err);
            socket.emit('error', 'Failed to create offer');
        }
    });

    socket.on('respond_offer', ({ offerId, status }) => {
        try {
            const player = db.prepare('SELECT * FROM players WHERE socket_id = ?').get(socket.id);
            if (!player) return;

            const trade = db.prepare('SELECT * FROM trades WHERE id = ?').get(offerId);
            if (!trade) return;

            const fromPlayer = db.prepare('SELECT name FROM players WHERE id = ?').get(trade.from_player_id);
            const fromName = fromPlayer ? fromPlayer.name : 'someone';
            const tradeOffer = JSON.parse(trade.offer);
            const tradeWant = JSON.parse(trade.want);

            if (status === 'accepted') {
                io.to(player.room_id).emit('trade_resolved', {
                    type: 'accepted',
                    fromPlayerName: fromName,
                    resolvedBy: player.name
                });
                addHistory(player.room_id, JSON.stringify({ text: `${player.name} accepted ${fromName}'s offer`, type: 'accepted', by: player.name, from: fromName, offer: tradeOffer, want: tradeWant }));
                db.prepare('DELETE FROM trades WHERE id = ?').run(offerId);
            } else if (status === 'rejected' && trade.from_player_id === player.id) {
                io.to(player.room_id).emit('trade_resolved', {
                    type: 'cancelled',
                    fromPlayerName: player.name,
                    resolvedBy: player.name
                });
                addHistory(player.room_id, JSON.stringify({ text: `${player.name} cancelled their offer`, type: 'cancelled', by: player.name, offer: tradeOffer, want: tradeWant }));
                db.prepare('DELETE FROM trades WHERE id = ?').run(offerId);
            } else if (status === 'countered') {
                io.to(player.room_id).emit('trade_resolved', {
                    type: 'countered',
                    fromPlayerName: fromName,
                    resolvedBy: player.name
                });
                addHistory(player.room_id, JSON.stringify({ text: `${player.name} countered ${fromName}'s offer`, type: 'countered', by: player.name, from: fromName, offer: tradeOffer, want: tradeWant }));
                db.prepare('DELETE FROM trades WHERE id = ?').run(offerId);
            }

            broadcastRoomState(player.room_id);
        } catch (err) {
            console.error('Error responding to offer:', err);
            socket.emit('error', 'Failed to respond to offer');
        }
    });

    socket.on('leave_room', () => {
        try {
            const player = db.prepare('SELECT * FROM players WHERE socket_id = ?').get(socket.id);
            if (!player) return;

            const roomId = player.room_id;

            // Delete player's pending trades
            db.prepare("DELETE FROM trades WHERE from_player_id = ? AND status = 'pending'").run(player.id);
            // Delete the player
            db.prepare('DELETE FROM players WHERE id = ?').run(player.id);

            socket.leave(roomId);

            addHistory(roomId, `${player.name} left the room`);
            broadcastRoomState(roomId);

            // Clean up empty rooms
            const remaining = db.prepare('SELECT COUNT(*) as count FROM players WHERE room_id = ?').get(roomId);
            if (remaining.count === 0) {
                db.prepare('DELETE FROM rooms WHERE id = ?').run(roomId);
                db.prepare('DELETE FROM history WHERE room_id = ?').run(roomId);
                db.prepare('DELETE FROM trades WHERE room_id = ?').run(roomId);
            }
        } catch (err) {
            console.error('Error leaving room:', err);
        }
    });

    socket.on('disconnect', () => {
        console.log('Client disconnected:', socket.id);
        try {
            const player = db.prepare('SELECT * FROM players WHERE socket_id = ?').get(socket.id);
            if (player) {
                addHistory(player.room_id, `${player.name} disconnected`);
                broadcastRoomState(player.room_id);
            }
        } catch (err) {
            console.error('Error on disconnect:', err);
        }
    });
});

const PORT = 3000;
httpServer.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});
