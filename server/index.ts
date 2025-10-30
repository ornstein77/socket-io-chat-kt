import express, {Application} from "express";
import http,{ Server } from "http";
import { Server  as IOServer} from "socket.io";
import cors from "cors";
import { PrismaClient } from "@prisma/client";

class SocketServer{
    private app: Application
    private httpServer: Server
    private io: IOServer
    private readonly port: number = 3000
    private prisma: PrismaClient
    private userSocketMap: Map<string, string> = new Map(); 

    constructor(port?: number){
        this.port = port || Number(process.env.PORT)
        this.app = express()
        this.httpServer = http.createServer(this.app)
        this.io = new IOServer(this.httpServer,{
            cors:{
                origin: "*",
                methods: ["GET","POST"]
            }
        })
        this.app.use(cors())
        this.prisma = new PrismaClient();
        this.configureRouter()
        this.configureSocketEvents()
    }

    private configureRouter(){
        this.app.get("/", (req,res) => res.send("hello"))
    }

    private configureSocketEvents(){
        this.io.on("connection", (socket)=>{
            console.log("connection:",socket.id)

            const sendOnlineCount = async () => {
                try {
                    const onlineCount = await this.prisma.user.count({ where: { online: true } })
                    socket.volatile.emit('onlineCountUpdate', { count: onlineCount, timestamp: new Date() })
                } catch (error) {
                    console.error(error)
                }
            }

            sendOnlineCount();
            const interval = setInterval(sendOnlineCount, 5000)

            socket.on("login", async (data: { userId: string; name: string; room: string }) => { 
                const { userId, name, room } = data
                
                let user = await this.prisma.user.findUnique({
                    where: { id: userId }
                });
                
                if (!user) {
                    user = await this.prisma.user.create({
                        data: { 
                            id: userId,
                            name: name,
                            room: room,
                            online: true
                        }
                    });
                } else {
                    user = await this.prisma.user.update({
                        where: { id: userId },
                        data: { 
                            online: true,
                            name: name,
                            room: room
                        } 
                    });
                }
                
                
                this.userSocketMap.set(userId, socket.id)
                socket.data.userId = userId
                socket.data.userName = name
                
                socket.emit('login-success', {
                    message: 'Вы успешно вошли в систему',
                    user: user
                });
                
                console.log(`Пользователь ${name} (${userId}) вошел в комнату ${room}`)
            });
            
            socket.on("joinRoom", async (data: { userId: string; name: string; room: string }) => {
                const { userId, name, room } = data;
                
                const rooms = Array.from(socket.rooms)
                rooms.forEach(roomName => {
                    if (roomName !== socket.id) {
                        socket.leave(roomName)
                    }
                });
                
                socket.join(room);
                
                let user = await this.prisma.user.findUnique({
                    where: { id: userId }
                });
                
                if (!user) {
                    user = await this.prisma.user.create({
                        data: { 
                            id: userId,
                            name: name,
                            room: room,
                            online: true
                        }
                    });
                } else {
                    user = await this.prisma.user.update({
                        where: { id: userId },
                        data: { 
                            online: true,
                            name: name,
                            room: room
                        } 
                    });
                }
                
            
                this.userSocketMap.set(userId, socket.id)
                socket.data.userId = userId
                socket.data.userName = name
                socket.data.room = room
                
                socket.broadcast.to(room).emit('user-joined-room', {
                    user: user,
                    message: `Пользователь ${name} присоединился к комнате`,
                    room: room,
                    timestamp: new Date()
                });
                
                const roomUsers = await this.prisma.user.findMany({
                    where: { 
                        room: room,
                        online: true 
                    }
                });
                
                socket.emit('room-joined', {
                    room: room,
                    users: roomUsers,
                    message: `Вы присоединились к комнате "${room}"`,
                    userCount: roomUsers.length
                });
                
                console.log(`Пользователь ${name} (${userId}) присоединился к комнате ${room}`)
            });

            socket.on("send-to-room", (data: { room: string; message: string; userName: string }) => {
                const { room, message, userName } = data
                
                this.io.to(room).emit('room-message', {
                    room: room,
                    message: message,
                    userName: userName,
                    userId: socket.data.userId,
                    timestamp: new Date()
                });
                
                console.log(`Сообщение в комнате ${room} от ${userName}: ${message}`)
            });

            socket.on("private-message", async (data: { toUserId: string; message: string }) => {
                const { toUserId, message } = data
                const fromUserId = socket.data.userId
                const fromUserName = socket.data.userName
                
                try {
                    
                    const targetUser = await this.prisma.user.findUnique({
                        where: { 
                            id: toUserId,
                            online: true
                        }
                    })
                    
                    if (!targetUser) {
                        socket.emit('private-message-error', {
                            error: `Пользователь с ID ${toUserId} не найден или не в сети`
                        })
                        return;
                    }
                    
                    const targetSocketId = this.userSocketMap.get(toUserId)
                    
                    if (!targetSocketId) {
                        socket.emit('private-message-error', {
                            error: `Пользователь ${targetUser.name} не в сети`
                        })
                        return;
                    }
                    this.io.to(targetSocketId).emit('private-message-received', {
                        fromUserName: fromUserName,
                        fromUserId: fromUserId,
                        message: message,
                        timestamp: new Date(),
                        isPrivate: true
                    });
                    
                    socket.emit('private-message-sent', {
                        toUserId: toUserId,
                        toUserName: targetUser.name,
                        message: message,
                        timestamp: new Date()
                    });
                    
                    console.log(`Личное сообщение от ${fromUserName} (${fromUserId}) к ${targetUser.name} (${toUserId}): ${message}`)
                    
                } catch (error) {
                    console.error('Ошибка отправки личного сообщения:', error)
                    socket.emit('private-message-error', {
                        error: 'Ошибка отправки сообщения'
                    })
                }
            });

            socket.on("broadcast-message", (data: { message: string; userName: string }) => {
                const { message, userName } = data
                
                this.io.emit('broadcast-message-received', {
                    userName: userName,
                    message: message,
                    timestamp: new Date()
                });
                
                console.log(`Broadcast сообщение от ${userName}: ${message}`)
            });

            socket.on("get-room-users", async (room: string) => {
                const roomUsers = await this.prisma.user.findMany({
                    where: { 
                        room: room,
                        online: true 
                    }
                });
                
                socket.emit('room-users', {
                    room: room,
                    users: roomUsers
                });
            });

            socket.on("logout", async (userId: string) => {
                try {
                    const user = await this.prisma.user.update({
                        where: { id: userId },
                        data: { online: false }
                    });
                    
                    this.userSocketMap.delete(userId);
                    
                    if (user.room) {
                        socket.broadcast.to(user.room).emit('user-left-room', {
                            user: user,
                            message: `Пользователь ${user.name} покинул комнату`,
                            room: user.room
                        })
                    }

                    socket.emit('logout-success', {
                        message: 'Вы вышли из системы',
                        user: user
                    });

                    console.log(`Пользователь ${userId} вышел из системы`);
                    
                } catch (error) {
                    console.error('Ошибка при выходе:', error);
                    socket.emit('error', 'Ошибка при выходе из системы');
                }
            });

            socket.on("disconnect", () => {    
                console.log("disconnected: ", socket.id)
                if (socket.data.userId) {
                    this.userSocketMap.delete(socket.data.userId)
                }
                
                clearInterval(interval)
            });
        });
    }

    public start(){
        this.httpServer.listen(
        this.port,
        () => console.log(`Listening at :${this.port}`))
    }
}

new SocketServer(3000).start();