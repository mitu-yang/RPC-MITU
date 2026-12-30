# 一、v1-->v2.1

    v1版本：
                  main 线程
                      │
                  建立连接
                      │
                  发送请求
                      │
                 readObject()
                      │
                 阻塞等待……
                      │
                  接收数据
                      │
                  反序列化
                      │
                  返回结果
    
    
    
    
    v2.1
    main 线程                    Netty IO 线程
         │                              │
     发起连接                           │
         │                              │
     创建 future                        │
         │                              │
     发送请求 ──────────────────────► 编码、发送
         │                              │
     future.get()                  监听多个连接
         │                              │
      阻塞等待                      处理其他连接
         │                              │
      阻塞等待                      处理其他连接
         │                              │
      阻塞等待                      收到响应数据
         │                              │
         │                          RpcDecoder
         │                              │
         │                         channelRead0()
         │                              │
      拿到结果 ◄───────────────── future.complete()
         │                              │
      返回结果                      继续监听
| 对比项         | v1 BIO                       | v2.1 Netty NIO              |
| -------------- | ---------------------------- | --------------------------- |
| 底层协议       | TCP                          | TCP                         |
| 序列化方式     | Java 原生序列化              | Java 原生序列化             |
| 通信工具       | Socket                       | Channel                     |
| 数据载体       | Stream 流                    | ByteBuf 缓冲区              |
| 数据读取方式   | 主动调用 readObject          | 事件驱动，回调处理          |
| 数据没有到达   | 工作线程阻塞等待             | IO 线程可以处理其他就绪连接 |
| 线程与连接关系 | 一个工作线程同时处理一个连接 | 一个 IO 线程管理多个连接    |
| 客户端调用方式 | 同步阻塞                     | 同步阻塞                    |
| 响应获取方式   | readObject                   | CompletableFuture           |
| 连接方式       | 短连接                       | 目前仍然是短连接            |

**第一，BIO 是一个线程守着一个连接等数据，NIO 多路复用是一个线程管理多个连接，哪个就绪就处理哪个。**

**第二，Netty 是对 Java NIO 的封装，帮我们管理连接、监听网络事件、读写数据以及调用对应的 Handler。**

**第三，你的 v2.1 将网络 IO 和业务调用线程分离了，通过 CompletableFuture 将异步的网络响应转换成同步的方法返回值。**



**v1 是一个线程负责一个连接的网络等待；v2.1 是少量 EventLoop 管理多个连接的网络通信，但业务线程仍然同步等待结果。**

```
客户端业务线程A      客户端IO线程        服务端Boss       服务端Worker
      │                   │                 │                 │
      │ getUserByUserId   │                 │                 │
      │                   │                 │                 │
      │ ClientProxy       │                 │                 │
      │ invoke()          │                 │                 │
      │                   │                 │                 │
      │ 创建RpcRequest    │                 │                 │
      │                   │                 │                 │
      │ connect() ───────►│                 │                 │
      │                   │ 建立TCP连接 ───►│                 │
      │ sync()等待        │                 │ 分配Channel ───►│
      │                   │                 │                 │
      │ 连接成功 ◄────────│                 │                 │
      │                   │                 │                 │
      │ 创建Future        │                 │                 │
      │ 保存到Channel     │                 │                 │
      │                   │                 │                 │
      │ writeAndFlush ───►│                 │                 │
      │                   │ RpcEncoder      │                 │
      │                   │                 │                 │
      │ future.get()      │ 发送请求 ────────────────────────►│
      │                   │                 │                 │
      │ 阻塞等待          │                 │           RpcDecoder
      │                   │                 │                 │
      │ 阻塞等待          │                 │        NettyServerHandler
      │                   │                 │                 │
      │ 阻塞等待          │                 │         ServiceProvider
      │                   │                 │                 │
      │ 阻塞等待          │                 │          method.invoke
      │                   │                 │                 │
      │ 阻塞等待          │                 │         UserServiceImpl
      │                   │                 │                 │
      │ 阻塞等待          │                 │          RpcResponse
      │                   │                 │                 │
      │ 阻塞等待          │                 │           RpcEncoder
      │                   │                 │                 │
      │ 阻塞等待          │◄─────────────────────── 返回响应 ──│
      │                   │                 │                 │
      │ 阻塞等待          │ RpcDecoder      │                 │
      │                   │                 │                 │
      │ 阻塞等待          │ ClientHandler   │                 │
      │                   │                 │                 │
      │ 获得结果 ◄────────│ future.complete │                 │
      │                   │                 │                 │
      │ channel.close()   │                 │                 │
      │                   │                 │                 │
      │ response.getData()│                 │                 │
      │                   │                 │                 │
      ▼                   ▼                 ▼                 ▼
    返回User           继续工作          继续接收连接        继续工作
```

# 二、下一步计划