# RPC-MITU

手写 RPC 框架（从 v1 开始，单模块演进到 v6）。

- 包名：`com.mitu.rpc`
- JDK：17（pom 中 `maven.compiler.release=17`）
- 构建：Maven

## v1 目标

基于原生 Socket + 线程池 + 反射 + JDK 动态代理，实现一个最小可用的 RPC：

```
Consumer 调用代理接口
   → ClientProxy(InvocationHandler) 组装 RpcRequest
   → SimpleSocketRpcClient 通过 Socket + ObjectOutputStream 发送
   → SimpleRpcServer 接收连接，交给线程池中的 RequestHandler
   → 反射 invoke 目标方法，RpcResponse 写回
   → 客户端拿到 RpcResponse.getData() 返回
```

## 目录结构

```
src/main/java/com/mitu/rpc/
├── common/
│   ├── message/      RpcRequest、RpcResponse（可序列化协议对象）
│   ├── pojo/         User
│   └── service/      UserService、impl/UserServiceImpl
├── server/
│   ├── RpcServer.java          服务端接口
│   ├── SimpleRpcServer.java    [TODO] 接收连接 + 线程池
│   ├── ServiceProvider.java    本地服务注册表
│   ├── handler/RequestHandler.java [TODO] 单个连接的处理线程
│   └── TestServer.java         服务端启动入口
└── client/
    ├── rpcclient/RpcClient.java                客户端通信接口
    ├── rpcclient/SimpleSocketRpcClient.java   [TODO] Socket 收发
    ├── proxy/ClientProxy.java                 [TODO] JDK 动态代理
    └── TestClient.java                        客户端启动入口
```

已实现：消息对象、`User`/`UserService`/`UserServiceImpl`、`ServiceProvider`、接口定义与两个启动入口。
待实现：4 个带 `TODO` 的类（`SimpleRpcServer`、`RequestHandler`、`SimpleSocketRpcClient`、`ClientProxy`）。

## 运行方式

1. 先运行 `com.mitu.rpc.server.TestServer`，监听 9999 端口（注意：不要用「Run As Java Application」重复启动多个实例占用端口）。
2. 再运行 `com.mitu.rpc.client.TestClient`。
3. 期望日志：服务端打印「查询用户 / 新增用户」，客户端打印插入 id 与查询到的 `User`。

## 常见坑（手写时留意）

1. 两端 `ObjectOutputStream` / `ObjectInputStream` 的创建顺序要一致：先 out 后 in，否则会互相等待。
2. `RpcRequest`、`RpcResponse`、`User` 必须实现 `Serializable`。
3. 反射调用要用 `method.invoke(service, params)`，注意 `getMethod(name, paramTypes)` 的第二个参数必须传类型数组。
4. 每个连接处理完要关闭 socket/流，否则客户端会一直阻塞。
5. 代理的 `invoke` 里要正确处理 `code != 200` 和返回值为 `void` 的情况。

## 后续版本规划（待实现）

- v2：引入 Netty + 自定义编解码器 + 多序列化器（fastjson、Kryo、Hessian、Protostuff）+ ZooKeeper 注册中心
- v3：本地缓存 + Watcher、负载均衡（随机/轮询/一致性哈希）、超时重试 + 白名单
- v4：令牌桶限流、熔断器（CLOSED/OPEN/HALF_OPEN）
- v5：拆分多模块、SPI、配置文件
- v6：Zipkin 链路追踪、心跳检测、优雅关闭、方法级重试白名单
