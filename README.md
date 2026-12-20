# RPC-MITU

手写 RPC 框架（从 v1 开始，单模块演进到 v6）。

- 包名：`com.mitu.rpc`
- JDK：17（pom 中 `maven.compiler.release=17`）
- 构建：Maven

## 版本进度

| 版本 | 内容 | 状态 |
|---|---|---|
| v1 | 原生 Socket + 线程池 + 反射 + JDK 动态代理 | ✅ 已完成（commit `458e430`） |
| v2.1 | 只换传输层：Netty 替换 Socket，仍用 Java 原生序列化 | ✅ 已完成 |

## v1 调用链（已跑通）

```
Consumer 调用代理接口
   → ClientProxy(InvocationHandler) 组装 RpcRequest
   → SimpleSocketRpcClient 通过 Socket + ObjectOutputStream 发送
   → SimpleRpcServer 接收连接，交给线程池中的 RequestHandler
   → 反射 invoke 目标方法，RpcResponse 写回
   → 客户端拿到 RpcResponse.getData() 返回
```

## v2.1 结构（当前）

```
src/main/java/com/mitu/rpc/
├── common/
│   ├── message/      RpcRequest、RpcResponse（仍是 Serializable）
│   ├── pojo/         User
│   ├── service/      UserService、impl/UserServiceImpl
│   └── codec/
│       ├── RpcEncoder.java       序列化 + 写 4 字节长度（已实现）
│       └── RpcDecoder.java       先读长度再反序列化，处理半包（已实现）
├── server/
│   ├── RpcServer.java                 服务端接口
│   ├── SimpleRpcServer.java           v1 实现（保留对照）
│   ├── NettyRpcServer.java            Netty 服务端 start/stop
│   ├── ServiceProvider.java           本地服务注册表
│   ├── handler/RequestHandler.java    v1 单个连接的处理线程（保留对照）
│   ├── netty/NettyServerInitializer.java  服务端 Pipeline 装配（已实现）
│   ├── netty/NettyServerHandler.java       处理 RpcRequest
│   └── TestServer.java                服务端入口（已切到 NettyRpcServer）
└── client/
    ├── rpcclient/RpcClient.java               客户端通信接口
    ├── rpcclient/SimpleSocketRpcClient.java   v1 实现（保留对照）
    ├── rpcclient/NettyRpcClient.java          Netty 发送并同步等待响应
    ├── netty/NettyClientInitializer.java      客户端 Pipeline 装配（已实现）
    ├── netty/NettyClientHandler.java          接收 RpcResponse、唤醒 future（已实现）
    ├── proxy/ClientProxy.java                 JDK 动态代理（不用改）
    └── TestClient.java                        客户端入口（已切到 NettyRpcClient）
```

### v2.1 协议格式（简化版）

```
[4 字节 int：数据体长度][数据体：Java 原生序列化后的字节]
```

- 长度字段是为了解决 TCP 粘包/拆包：对端先读长度，收满一帧再解析
- 序列化仍是 `ObjectOutputStream`，所以 `RpcRequest` / `RpcResponse` / `User` 仍须实现 `Serializable`

### 核心实现位置

1. `NettyRpcServer#start/#stop` —— `ServerBootstrap` + `NioEventLoopGroup` + `bind`
2. `NettyServerHandler#channelRead0/#getResponse` —— 反射调用服务方法并写回响应
3. `NettyRpcClient#sendRequest` —— `connect` + 挂 `CompletableFuture` + `writeAndFlush` + `future.get(超时)`

编解码器 `RpcEncoder` / `RpcDecoder` 和两端 Initializer、`NettyClientHandler` 同样已完成，可对照注释阅读。

### 运行方式

1. 先运行 `com.mitu.rpc.server.TestServer`（Netty 监听 9999）
2. 再运行 `com.mitu.rpc.client.TestClient`
3. 期望日志与 v1 一致：服务端打印插入/查询日志，客户端打印 id 和查到的 `User`
4. `TestClient` 的 `finally` 里调用了 `NettyRpcClient.shutdown()`，否则 EventLoop 线程不退出

> 想切回 v1：把 `TestServer` / `TestClient` 里注释掉的 `SimpleRpcServer` / `SimpleSocketRpcClient` 那行取消注释即可。

## 常见坑

1. Netty 编解码器必须处理半包：`ByteToMessageDecoder` 里没收全就 `resetReaderIndex()` 后 `return`，等下次数据
2. Pipeline 顺序：`Decoder` / `Encoder` 要在业务 Handler 前面
3. 客户端 `EventLoopGroup` / `Bootstrap` 用静态共用，不要每次调用 new
4. Netty 异步，接口同步：用 `CompletableFuture` 挂在 Channel 属性上，handler 里 `complete()`，发请求方 `get(超时)`
5. 服务端在 `channelRead0` 里做耗时业务会阻塞 EventLoop，后面版本再交给业务线程池
6. 用完客户端记得 `shutdown()`，否则 JVM 不退出

## 后续版本规划（待实现）

- v2.2：自定义协议头（消息类型 + 序列化器类型 + 长度）+ 多序列化器（Json / Kryo / Hessian / Protostuff）
- v2.3：ZooKeeper 注册中心（Curator）
- v3：本地缓存 + Watcher、负载均衡（随机/轮询/一致性哈希）、超时重试 + 白名单
- v4：令牌桶限流、熔断器（CLOSED/OPEN/HALF_OPEN）
- v5：拆分多模块、SPI、配置文件
- v6：Zipkin 链路追踪、心跳检测、优雅关闭、方法级重试白名单
