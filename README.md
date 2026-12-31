# RPC-MITU ｜我手写 RPC 的学习记录

我一直用同一句代码看每次改动到底改了哪里。

```java
User user = userService.getUserByUserId(1);
```

假设服务端已经存了 ID 为 1 的用户。从客户端按下回车，到拿到这个 User，中间谁在等？谁在执行方法？结果怎么回到原来那个线程？

下面按当时的版本记，代码链接指向现在的文件。想看某一步刚写完的样子，可以用每节末尾的提交号对照。想直接跑现在的示例，可以先看第十七节的两个 Spring 进程，再回来看最后一张调用图。

## 一、v1 · 我先用 Socket 把一次调用跑通

我在客户端只拿到了 UserService 接口，真正的 UserServiceImpl 在服务端。能把方法名和参数发过去，让服务端替我调用，再把结果发回来吗？

```text
客户端 main 线程              服务端接收线程          服务端工作线程
      │                            │                       │
 getUserByUserId(1)                │                       │
 ClientProxy.invoke()              │                       │
 组装 RpcRequest                   │                       │
 new Socket() ───────────────► accept()                    │
      │                       提交任务 ──────────────────► RequestHandler
 writeObject + flush ────────────────────────────────────► readObject()
      │                       等下一个连接                  │
 readObject() 阻塞等待             │                   找到 UserServiceImpl
      │                            │                   method.invoke()
      │                            │                   得到 User
      │                            │                   包成 RpcResponse
 收到响应 ◄────────────────────────────────────────────── writeObject + flush
 取出 User                         │                       │
```

[ClientProxy](src/main/java/com/mitu/rpc/client/proxy/ClientProxy.java) 把接口名、方法名、参数类型和参数值装进请求。参数类型也得传，因为有重载时，只看方法名不一定知道要调哪一个。

我最初以为 `writeObject()` 可以直接把 Java 对象送到另一台机器。其实 [SimpleSocketRpcClient](src/main/java/com/mitu/rpc/client/rpcclient/SimpleSocketRpcClient.java) 用对象流把对象变成字节，TCP 传的是字节，对面再把字节还原成对象。

**接下来遇到的问题**是客户端连上后迟迟没发完整请求，服务端负责这个 Socket 的工作线程就会卡在读取上。这样的连接一多，线程池里的线程都在等数据。

[当时画的 v1 调用图](images/RPC_v1_调用与数据流转图.html) · 对照提交 `458e430`

## 二、v2.1 · 换成 Netty，为什么还有阻塞等待？

这次我把客户端调用方法的线程和负责收发数据的线程分开看。图里只画一次新连接，建连两端的事件可能交错发生。

```text
客户端调用线程 A       客户端 IO 线程       服务端 Boss       服务端 Worker
      │                     │                   │                  │
 ClientProxy.invoke()       │                   │                  │
 创建 RpcRequest            │                   │                  │
 connect() ──────────────► 发起 TCP 连接 ───► 接收新连接           │
 sync() 等建连              │               注册子 Channel ────► 绑定 EventLoop
 拿到 Channel ◄────────── 连接成功              │                  │
 创建 Future                │                继续接收连接          │
 挂到 Channel 上            │                   │                  │
 writeAndFlush() ────────► RpcEncoder ─────────────────────────► RpcDecoder
 future.get()               │                   │           NettyServerHandler
      │ 等响应          处理其他就绪连接         │            找到服务对象
      │                     │                   │            method.invoke()
      │                     │                   │            得到 RpcResponse
      │                RpcDecoder ◄────────────────────────── RpcEncoder
      │                NettyClientHandler       │                  │
 拿到响应 ◄─────────── future.complete()        │                  │
 关闭本次连接               │                   │                  │
 返回 User                  ▼                   ▼                  ▼
```

我之前把两种等待混在了一起。

- v1 调用线程自己去 `readObject()`，数据没到就等在这里。
- v2.1 调用线程等的是 Future 里的结果。客户端 IO 线程可以先处理其他连接，等响应到了再把结果填进去。对调用方来说，这个方法仍然是同步的。

**为什么先挂 Future 再发送？** 如果先发，服务端回得很快，客户端 Handler 处理响应时可能还找不到要唤醒的线程。

再看图的最右边，Worker 还要亲自执行 `method.invoke()`。假设这一步查数据库用了 5 秒，同一个 Worker 管的其他连接也得等。这就是我下一步要改的地方。

[当时画的 Netty 改造图](images/RPC_v21_Netty_替换点流程图.html) · 对照提交 `738adf7`

## 三、v2.2 · 如果 A 查了 5 秒，B 和 C 还能进来吗？

我让 A、B、C 三个请求都落在同一个 Worker 上。先只看服务端，把执行方法的工作交给独立的业务线程池。

```text
服务端 Worker              业务线程 1           业务线程 2        业务线程 3
     │                         │                    │                 │
 解码 A，提交任务 ─────────► 执行 A，耗时 5 秒      │                 │
 解码 B，提交任务 ──────────────────────────────► 执行 B              │
 解码 C，提交任务 ───────────────────────────────────────────────► 执行 C
     │                         │                    │                 │
 编码并发送 B ◄──────────────────────────────── ctx.writeAndFlush(B)  │
 编码并发送 C ◄───────────────────────────────────────────────── 回写 C
     │                         │
 编码并发送 A ◄──────────── ctx.writeAndFlush(A)
```

[NettyServerHandler](src/main/java/com/mitu/rpc/server/netty/NettyServerHandler.java) 提交的任务里保留了这次的 `ctx`。业务线程做完后通过它回写，Netty 再把编码和网络写入交给这条连接所属的 Worker。即使 A 很慢，B 和 C 也有机会先返回。

我在 [NettyRpcServer](src/main/java/com/mitu/rpc/server/NettyRpcServer.java) 里用了 3 个核心线程、最多 5 个线程、容量为 10 的队列。假设从空池开始，前面的任务都没结束。

```text
第  1～3  个   创建核心线程执行
第  4～13 个   进入队列，排满 10 个位置
第 14～15 个   队列已满，再创建 2 个线程执行
第 16     个   AbortPolicy 抛出拒绝异常 → Handler 回「服务端繁忙」
```

之前我想用 `CallerRunsPolicy`，觉得每个任务都能执行。后来发现这里提交任务的恰好是 Worker，池满后又得让 Worker 自己干慢活。现在我选择明确返回失败。

还有一点，A 能在服务端执行 5 秒，客户端却只等响应 3 秒。客户端超时退出，服务端的 A 仍可能执行完。

对照提交 `5d10c5a`

## 四、v2.3 · TCP 传来一串字节，我怎么知道一条消息到哪结束？

v2.1 已经用长度分帧了。现在我还想区分请求和响应，知道该用 JDK 还是 JSON 解码，并且让每次调用有自己的编号。我把这些信息放进固定的消息头。

```text
客户端调用线程         客户端 IO 线程             服务端 Worker          服务端业务线程
     │                      │                         │                       │
 RpcRequest                 │                         │                       │
 包成 RpcMessage ─────► RpcEncoder                    │                       │
     │                 序列化请求体                    │                       │
     │                 17 字节头 + 请求体 ───────► RpcDecoder                 │
     │                      │                    读头，等完整消息体            │
     │                      │                    反序列化 RpcRequest ───► 还原参数类型
     │                      │                         │                  method.invoke()
     │                      │                         │                  包装 RpcResponse
     │                      │                    RpcEncoder ◄─────────── 带回原编号和序列化方式
     │                 RpcDecoder ◄───────────── 17 字节头 + 响应体           │
 拿到响应 ◄─────────── 完成 Future                    │                       │
 还原返回值类型             │                         │                       │
```

[RpcEncoder](src/main/java/com/mitu/rpc/common/codec/RpcEncoder.java) 怎么写，[RpcDecoder](src/main/java/com/mitu/rpc/common/codec/RpcDecoder.java) 就得按相同顺序读。下面是补完 v2.5 心跳后的约定。

| 按顺序读 | 字节数 | 普通 RPC | 心跳 |
|---|---:|---|---|
| Magic | 2 | `0x4D54` | 相同 |
| Version | 1 | `1`，协议版本 | 相同 |
| MessageType | 1 | 1 请求，2 响应 | 3 PING，4 PONG |
| SerializerType | 1 | 0 JDK，1 JSON | 0 占位，跳过序列化 |
| RequestId | 8 | 每次调用的编号 | 0 |
| BodyLength | 4 | 1 字节至 8 MiB | 0 |
| Body | N | 序列化后的请求或响应 | 无 |

比如头里写了消息体长 100 字节，这次只收到 40 字节，解码器会把读指针退回这条消息的开头，下次再读。一次收到两条完整消息，就按各自的长度依次拆开。

**换成 JSON 后，为什么有时拿到的是 LinkedHashMap？** 我用插入和查询分别看了两个方向。

- 插入用户时，服务端看到的是 `Object[] params`，里面的用户可能被解析成 Map。反射找到方法后，用 `getGenericParameterTypes()` 确认参数应该是 User，再转换。
- 查询用户时，客户端拿到的是 `Object data`。代理用 `method.getGenericReturnType()` 找到返回类型。如果以后返回 `List<User>`，只用 `getReturnType()` 就只能看到 List。

对照提交 `dd09537`

## 五、v2.4 · 把 finally 里的 channel.close() 删了，下次就会复用吗？

我回头看了 [NettyRpcClient.sendRequest()](src/main/java/com/mitu/rpc/client/rpcclient/NettyRpcClient.java)。原来每次进来都执行 `connect()`，只删掉关闭那行，下次还是会新建连接。要复用，得先把连接存起来，下次先查。

### 1. 三个线程第一次同时访问 127.0.0.1:9999

```text
调用线程 A、B、C       ChannelProvider          客户端 IO          服务端 Boss       服务端 Worker
      │                      │                      │                   │                 │
 A 查地址 ───────────► 缓存为空，connect() ──────► 建立连接 ────────► accept()            │
      │                缓存 ChannelFuture           │              注册 Channel A′ ───► 初始化流水线
 B 查同一地址 ───────► 取到同一个 Future            │                   │                 │
 C 查同一地址 ───────► 取到同一个 Future            │                   │                 │
 A、B、C 在锁外等建连                               │                   │                 │
 都拿到 Channel A ◄────────────────────────────── 建连成功              │                 │
```

[ChannelProvider](src/main/java/com/mitu/rpc/client/netty/ChannelProvider.java) 把检查缓存、发起建连、存入缓存放在同一个同步方法里。存 ChannelFuture 的好处是，连接还在建立时，B 和 C 已经能找到 A 发起的这次建连了。它们仍然需要等连接成功。

我以前以为 Boss 每次都要分配请求。现在把连接两端画出来就清楚了。

```text
客户端进程                                           服务端进程
Channel A   ═════════════ 一条 TCP 连接 ═════════════ Channel A′
  写请求 ───────────────────────────────────────────► 读请求
  读响应 ◄─────────────────────────────────────────── 写响应
```

A 和 A′ 是两边各自的 Java 对象，日志里的 ChannelId 可以不同。服务端 Handler 拿到的 `ctx.channel()` 就是 A′。业务线程只要用任务里保存的 `ctx` 回写，数据就沿原连接回到 A。连接建好后，后续请求直接由对应的 Worker 处理。

### 2. 三个线程都查用户 1，先回来的是 C，怎么知道唤醒谁？

用户 ID 都是 1，但每次调用有独立的 requestId。假设这三次分别拿到了 101、102、103。

```text
调用线程             Channel A 上的 PendingRequests       客户端 IO           服务端
    │                             │                          │                 │
 A 注册 101 ──────────────► 101 → Future A ──────────────► 发送 101 ───────► 任务 A
 B 注册 102 ──────────────► 102 → Future B ──────────────► 发送 102 ───────► 任务 B
 C 注册 103 ──────────────► 103 → Future C ──────────────► 发送 103 ───────► 任务 C
 各自 future.get()                │                          │                 │
 C 拿到 User ◄──────────── 取走并完成 Future C ◄───────── 解码 103 ◄─────── C 先完成
 A、B 还在等                      │                          │                 │
 B 拿到 User ◄──────────── 取走并完成 Future B ◄───────── 解码 102 ◄─────── B 完成
 A 拿到 User ◄──────────── 取走并完成 Future A ◄───────── 解码 101 ◄─────── A 完成
    ▼                         等待表为空                 连接继续保留          ▼
```

这里的乱序发生在业务任务完成时。服务端先写回 103，客户端就先读到 103。TCP 仍然按发送的字节顺序传输。

我把最容易混的两个 Future 分开记。

| 我在等什么 | 存在哪里 | 查找用什么 |
|---|---|---|
| 连接建好了吗？ | ChannelProvider 里的 ChannelFuture | 服务端地址 |
| 我的查询结果到了吗？ | 每条 Channel 自己的 [PendingRequests](src/main/java/com/mitu/rpc/client/netty/PendingRequests.java) 里的 CompletableFuture | requestId |

如果只有 A 等了 3 秒超时，`finally` 只清理 A 的记录，B、C 还可以继续等。A 的响应后来才到，找不到记录就忽略。代理拿到超时失败结果会抛出 RuntimeException，示例里由 TestClient 的 catch 接住。

对照提交 `8ffbc38`

## 六、v2.5 · 连接一直留着，怎么知道对面还在？

v2.4 已经能处理明确的断开事件。可如果网络突然中断，本地暂时没收到断开通知，`isActive()` 仍可能返回 true。上一次查询成功，也说明不了现在还能收到回应。

我给两端的流水线都加了 IdleStateHandler。先记住它在什么位置。

```text
入站   网络字节 → RpcDecoder → IdleStateHandler → 客户端或服务端 Handler
出站   网络字节 ← RpcEncoder ← Handler 调用 ctx.writeAndFlush()
```

[客户端](src/main/java/com/mitu/rpc/client/netty/NettyClientInitializer.java) 和 [服务端](src/main/java/com/mitu/rpc/server/netty/NettyServerInitializer.java) 都先解码，再检测读空闲。这样看的是有没有完整消息传到这里。IdleStateHandler 负责触发事件，发心跳和关连接的逻辑写在各自的 `userEventTriggered()` 里。

### 1. 没人调用 getUserByUserId，谁在发心跳？

```text
客户端调用线程       客户端 IO 线程                服务端 Worker             业务线程池
      │                    │                            │                        │
 上次调用已返回       约 5 秒没读到消息                  │                        │
      │               READER_IDLE                       │                        │
      │               readerIdleCount = 1               │                        │
      │               创建 PING                         │                        │
      │               RpcEncoder ── 17 字节 ─────────► RpcDecoder                │
      │                    │                       识别 HEARTBEAT_REQUEST        │
      │                    │                       直接写回 PONG                 │
      │               RpcDecoder ◄─ 17 字节 ────────── RpcEncoder                │
      │               识别 HEARTBEAT_RESPONSE           │                        │
      │               readerIdleCount = 0               │                        │
      ▼               继续监听                          ▼                  没有收到任务
```

[RpcMessage](src/main/java/com/mitu/rpc/common/protocol/RpcMessage.java) 里的 PING 和 PONG 都只有消息头。解码时得先识别心跳，再校验普通消息体长度，否则合法的 0 字节心跳也会被拒绝。

- [NettyClientHandler](src/main/java/com/mitu/rpc/client/netty/NettyClientHandler.java) 直接在原连接发 PING，不登记业务 Future，也不用 `future.get()`。如果 IO 线程在这里等 PONG，它自己就没法及时处理 PONG 了。
- [NettyServerHandler](src/main/java/com/mitu/rpc/server/netty/NettyServerHandler.java) 收到 PING 就回 PONG，然后 return。即使业务线程池满了，Worker 也可能正常回心跳。所以收到 PONG 只能说明这次往返成功，不能保证查询一定成功。
- 客户端收到普通 RPC 响应也会清零。比如第 4 秒收到查询结果，下一次读空闲大约在第 9 秒才触发。只往外发请求不会重置读空闲。

### 2. 连续收不到回应，到底发几次 PING？

从客户端最后收到一条完整响应开始算，假设写操作成功，也一直没有收到断开通知。[HeartbeatConfig](src/main/java/com/mitu/rpc/common/protocol/HeartbeatConfig.java) 配的是 5 秒、3 次、20 秒。

```text
时间           客户端 IO 线程                         对端
 0 秒          收到最后一条响应，计数清零               │
 5 秒          第一次读空闲，计数 1 ─── PING ────────► │ 没有回应到达客户端
10 秒          第二次读空闲，计数 2 ─── PING ────────► │ 仍然没有回应
15 秒          第三次读空闲，计数 3                    │
               ctx.close()，关掉 Channel A            │
                    │
                    ├─ channelInactive → failAll()，让这条连接上还在等的调用失败
                    └─ closeFuture 回调 → remove(address, created)，清理旧连接缓存

下次调用        查不到可用连接 → 重新 connect() → 在新连接上发新请求
```

**三次读空闲只发两次 PING。** 第三次先判断达到阈值，直接关闭。心跳写失败也会提前关闭。这里的时间是近似值。关闭后不会自动重发上次失败的请求，比如插入用户超时了，服务端可能已经插入成功。

### 3. 服务端的 20 秒从什么时候算？

这是另一条独立的计时线。假设同一个 Worker 管着两条连接，A′ 能收到心跳，B′ 建好后一句话都没发。

```text
时间          服务端 Channel A′              服务端 Channel B′
 0 秒              建连                           建连
 5 秒          收到 PING，回 PONG                 没消息
10 秒          收到 PING，回 PONG                 没消息
15 秒          收到 PING，回 PONG                 没消息
约 20 秒       仍可正常收发                       READER_IDLE → ctx.close()
                   │                              只关 B′
                   ▼
               继续处理请求，Boss 也继续接收新连接
```

服务端只要读到普通请求或 PING，都会重新计算读空闲。假如 PING 能到服务端，PONG 却回不来，两边计时就不同。客户端可能先关闭，服务端一直没有触发读空闲。

### 4. 我怎么从日志里看出这次改动生效了？

在 v2.5 这次提交里，我用 JDK 17 和 Maven，先运行 TestServer，再运行 TestClient。先插入用户，再拿返回的 ID 查询。默认走 JDK 序列化，想对照 JSON 时可以用 `new NettyRpcClient("127.0.0.1", 9999, SerializerType.JSON)`。我只在可信的本机环境做原生反序列化实验。后面接入 ZooKeeper 后，[TestServer](src/main/java/com/mitu/rpc/server/TestServer.java) 和 [TestClient](src/main/java/com/mitu/rpc/client/TestClient.java) 的启动条件变了，TestClient 也改成调用 sayHello 观察端口。

普通示例两次调用后就进入 finally，`NettyRpcClient.shutdown()` 会关掉所有共享连接和客户端 IO 线程组。要观察心跳，我得让 main 线程在查询后、shutdown 前多等一会儿，IO 线程继续运行。

这次在临时副本里做了三组观察，心跳实验没有加进仓库。

| 做了什么 | 看到什么 |
|---|---|
| 插入后等约 6 秒再查询 | 先看到一次 PING、PONG，查询仍复用客户端连接 `d2581d37` |
| 查询后在客户端解码器和空闲检测器之间拦掉后续 PONG | 连续读空闲 3 次，旧连接关闭。再次查询用的是 `308d846f`，取到了原来的用户 |
| 同时另建一条只连接、不发数据的 Socket | 约 20 秒后被服务端单独关闭，另一条连接仍能独立处理心跳 |

最后我用三个问题区分这些时间。

- **3 秒**，我这次调用等到结果了吗？从等待响应开始算，建连时间另计。
- **5 秒 × 3**，客户端连续多久没收到服务端消息了？
- **20 秒**，服务端在这条连接上多久没听到客户端的消息了？

对照提交 `ad4c8e2`

## 七、v3 · 不写死 9999，只给接口名能找到服务端吗？

前面我在客户端写死了 `127.0.0.1:9999`。现在把 UserService 换到 8888，服务端明明已经启动，客户端却一直连旧端口。我想让服务端自己报出地址，客户端调用之前再去查。

我先分清楚代码里两次「注册」的区别。

| 在哪里注册 | 用什么查 | 查到什么 |
|---|---|---|
| 服务端 JVM 里的 [ServiceProvider](src/main/java/com/mitu/rpc/server/ServiceProvider.java) | 接口全限定名 | 本机负责执行方法的对象 |
| ZooKeeper 上的 [ZkRegistry](src/main/java/com/mitu/rpc/common/registry/zk/ZkRegistry.java) | 接口全限定名 | 提供这个接口的实例地址 |

```text
服务端启动线程                    ZooKeeper                     客户端调用线程
     │                               │                                │
 注册 UserServiceImpl 到本地表        │                                │
 bind(8888)，等端口绑定成功           │                                │
 registerService() ───────────► 记录 UserService → 8888                │
     │                               │                    getUserByUserId(1)
     │                               │ ◄────────── queryForInstances(接口名)
     │                               └────────────► 拿到 127.0.0.1:8888
     │                                                    查 ChannelProvider
 服务端 Worker ◄══════════════ 直接通过 TCP 发请求 ═══════════ 客户端 IO 线程
     └─ 提交业务任务 → 查本地表 → 调用 UserServiceImpl
```

我在 [NettyRpcServer](src/main/java/com/mitu/rpc/server/NettyRpcServer.java) 里先等绑定成功，再遍历本地服务名注册。这样能拿到真正监听的端口。ZooKeeper 只帮我找地址，用户的查询参数和结果走两端之间的 TCP 连接。

**服务端突然断电，地址多久才消失？** Curator 用 `ServiceType.DYNAMIC` 注册实例，在 `/rpc-mitu/services/接口全限定名/实例ID` 下创建临时节点。它跟着注册方的 ZooKeeper 会话走。关掉一条 RPC 连接不影响这个会话。短暂断网后如果原会话仍有效，节点还在。会话过期后 ZooKeeper 才会清理它。代码请求的会话超时是 15 秒，实际以协商结果为准，不能按断电时刻精确倒数 15 秒。

这时每查一次用户，我都要让 Curator 查一次实例。连续查 100 次，地址可能一次都没变。

对照提交 `f7b2f22`

## 八、v3.1 · 连接都复用了，为什么还在查 ZooKeeper？

我把 `discover()` 和 `getChannel()` 按执行顺序排了一下，**先有地址，才能拿地址去查连接**。复用了后面的 Channel，前面找地址的过程还在。

这次我在 [ZkRegistry](src/main/java/com/mitu/rpc/common/registry/zk/ZkRegistry.java) 里给每个服务名保存一份 Curator 的 `ServiceCache`。

```text
客户端调用线程 A                Curator 缓存和监听                 ZooKeeper
      │                                │                              │
 首次查询 UserService                   │                              │
 加锁后再查一次，仍为空                 │                              │
 startImmediate() ──────────────► 启动缓存，读取初始实例 ─────────────► │
 等 initialized                         │ ◄──────────────────── [8888]
 初始化完成，保存缓存 ◄─────────────────┘                              │
 取出 [8888]，去选连接                                                │
                                       │                              │
 另一台服务上线                         │ ◄───────────── 新增实例 9999
                                       ├─ 更新本地实例列表
                                       └─ cacheChanged() 打印变化
 下次查询 → 命中缓存 → getInstances() → [8888, 9999]
```

这里有两个地方我一开始没想明白。

- `startImmediate()` 返回时，第一次读取可能还没完成。所以我等它返回的门闩，再把缓存放进 Map。线程 B 如果也第一次查 UserService，拿到锁后再查一遍就能复用 A 建好的缓存。当前锁加在这一份 ZkRegistry 上，两个新服务同时首次初始化也会互相等待。
- 如果两台服务都下线了，这次查询会失败。我仍然保留已经初始化好的缓存和监听。等 9999 重新出现，Curator 能继续更新列表。自己写的 `cacheChanged()` 只负责打日志。

地址列表变化后，下一次选址才会用到新列表。已经发出的请求还在原连接等响应，心跳也继续走原连接。**从候选列表里去掉 8888 和立刻关掉它的 Channel 是两件事。**

对照提交 `ed3e0b5`

## 九、v3.2 · 查到了三台服务，为什么请求都去了第一台？

v3 的代码拿到列表就用 `addresses.get(0)`。我把三个实例放在同一台机器的 7777、8888、9999 端口，改用 [HelloServiceImpl](src/main/java/com/mitu/rpc/common/service/impl/HelloServiceImpl.java) 做实验。它会在返回值里带上实际执行方法的端口。

```text
客户端调用线程          服务发现             负载均衡                    连接缓存
     │                     │                    │                           │
 sayHello("mitu") ───► 去重、按地址排序 ───► [7777, 8888, 9999]              │
 第 1 次调用                                 0 % 3 = 0 ───────────────► 7777，建连
 第 2 次调用                                 1 % 3 = 1 ───────────────► 8888，建连
 第 3 次调用                                 2 % 3 = 2 ───────────────► 9999，建连
 第 4 次调用                                 3 % 3 = 0 ───────────────► 7777，复用
```

[随机](src/main/java/com/mitu/rpc/common/loadbalance/impl/RandomLoadBalance.java) 每次用 `ThreadLocalRandom` 抽一个下标，连续两次选中同一台很正常。[轮询](src/main/java/com/mitu/rpc/common/loadbalance/impl/RoundRobinLoadBalance.java) 给每个接口名分配一个 `AtomicInteger`。Map 负责并发取出同一个计数器，计数器自己负责原子地取值并递增。这样中间穿插一次 UserService 调用，不会占掉 HelloService 的下一次轮询机会。

如果候选列表一直不变，从 0 开始轮询 100 次，三个地址分别被选中 34、33、33 次。这里数的是选中次数，多个线程的返回顺序仍可能不同。

**为什么我换成 sayHello 做这个实验？** [UserServiceImpl](src/main/java/com/mitu/rpc/common/service/impl/UserServiceImpl.java) 把用户放在本进程的 Map 里。往 7777 插入用户，再去 8888 查，完全可能得到 null。注册中心能告诉我哪几台机器提供接口，不能替三个进程同步用户数据。

对照提交 `f97f708`

## 十、v3.3 · 选中的 7777 连不上，能不能换一台再试？

我先拿查询和插入各想了一遍。查询超时，再查一次通常没关系。插入超时，可能是服务端已经生成了用户 ID，只是响应没回来。再插一次就可能多出一个用户。

我在 [UserService 接口](src/main/java/com/mitu/rpc/common/service/UserService.java) 的查询方法上标了 `@RpcIdempotent`。[ClientProxy](src/main/java/com/mitu/rpc/client/proxy/ClientProxy.java) 拿到的就是接口上的 Method，所以能在发请求前判断这个方法允不允许重试。

```text
调用线程                     7777 的等待表              8888 的等待表
    │                              │                          │
 查询用户 1，允许重试                │                          │
 第一次选 7777，记下地址 ──────► 101 → Future A                 │
 等响应超时                         │                          │
 finally 清掉 101 ─────────────► 空                            │
 再取地址，排除 7777                                           │
 第二次选 8888，重新编号 ────────────────────────────────► 102 → Future B
 7777 迟到的 101 ─────────────► 找不到，忽略                    │
 拿到第二次的结果 ◄─────────────────────────────────────── 完成 Future B
```

[NettyRpcClient](src/main/java/com/mitu/rpc/client/rpcclient/NettyRpcClient.java) 里 `attemptedAddresses` 只活到这次 `sendRequest()` 结束。每次尝试由同一个调用线程依次发起，所以用普通 HashSet 就够了。下一次用户查询又从空集合开始。

- 幂等方法遇到 `RpcTransportException` 才有机会换地址，最多首次 1 次加重试 2 次。如果只有两个不同地址，试完就没有第三台了。
- 没标注解的插入最多尝试 1 次。服务端明确返回业务失败也不会触发故障转移。代理检查响应码后把失败抛给调用方。

这时我又发现，即使这次绕开了 7777，下一次调用仍然可能选中它。后来我在 v4.2 才把跨调用的失败记录加进来。

对照提交 `07346ae`

## 十一、v4.1 · 线程池满了才拒绝，能不能早点挡住一部分请求？

v2.2 的有界队列限制了同时能排多少任务。我还想限制一段时间内能放进去多少次调用，所以在 Worker 提交业务任务之前加了[令牌桶](src/main/java/com/mitu/rpc/server/ratelimit/impl/TokenBucketRateLimiter.java)。

```text
服务端 Worker 收到消息
    ├─ PING → 直接回 PONG
    └─ 普通请求
          ├─ 业务池已关闭 → 返回 503
          └─ tryAcquire()
                ├─ 不够 1 个令牌 → 返回 429，结束
                └─ 扣掉 1 个令牌 → 提交业务线程池
                                      ├─ 入池成功 → 执行业务
                                      └─ 池满被拒绝 → 返回繁忙
```

图里把后来 v4.4 加的停机判断也画上了。当前 [application.yml](src/main/resources/application.yml) 配的是容量 10，每秒补 5 个令牌。假设开始时满桶，先一口气取完 10 个。

| 距上次取完的时间 | 这次请求进来时 | 结果 |
|---|---|---|
| 100 ms | 补 0.5 个，桶里有 0.5 个 | 拒绝，保留 0.5 个 |
| 200 ms | 又过了 100 ms，再补 0.5 个 | 凑够 1 个，放行 |
| 10 秒 | 按经过时间计算，最多存 10 个 | 放行 1 个，还剩 9 个 |

我没有专门开线程补令牌。请求到来时用 `System.nanoTime()` 算时间差，用 double 保留小数。业务做完也不用归还令牌。多个 Worker 可能同时来取最后一个令牌，所以补充、判断、扣减都在同一个同步方法里完成。

桶由服务端创建，再传给各条连接的 Handler。如果在 `initChannel()` 里各自 new 一个桶，客户端多连几条 TCP 就能多拿几份额度。现在同一个服务端实例上的 UserService 和 HelloService 也共用这份额度。

对照提交 `356b97a`

## 十二、v4.2 · 上一次已经知道 7777 连不上，下一次还要等它超时吗？

这回我把失败记录放到了客户端对象里。以同一个 `NettyRpcClient` 为例，有两个接口都部署在 7777、8888、9999，并且都访问过这些地址。

```text
这一次 sendRequest()              这个客户端的 breakers
attemptedAddresses                UserService  + 7777 → 熔断器 1
    └─ 7777 已试过                 UserService  + 8888 → 熔断器 2
                                   UserService  + 9999 → 熔断器 3
调用结束后丢掉这份集合             HelloService + 7777 → 熔断器 4
                                   HelloService + 8888 → 熔断器 5
下一次调用重新建集合               HelloService + 9999 → 熔断器 6
```

我刚开始把熔断器理解成了每条 Channel 一个。按 v2.4 每个地址一条连接算，上面最多复用三条连接，却有六个熔断器。UserService 在 7777 熔断，HelloService 仍有机会访问 7777。

我单独拿出 UserService 在 7777 上的 [CircuitBreaker](src/main/java/com/mitu/rpc/client/breaker/CircuitBreaker.java)，从连续失败次数为 0 开始看。

```text
CLOSED  正常放行
   │    通信失败 → 1 → 再失败 → 2 → 收到 429 → 清零
   │    接下来连续 3 次通信失败
   ▼
OPEN    先跳过这个接口下的这个地址
   │    过了 10 秒，有新的幂等请求选中它并拿到许可
   ▼
HALF_OPEN  只放一个请求试探
   ├─ 收到有效响应 → CLOSED，清零
   └─ 探测失败     → OPEN，重新计时
```

**为什么收到 429 也清零？** 客户端收到了完整响应，说明这次通信成功了。业务层仍然会收到限流失败。心跳 PONG 不走 `sendRequest()`，也不会帮熔断器恢复。

线程 A 和 B 可能同时通过 `canSelect()`。选完地址后还要用 `tryAcquire()` 争取许可，没拿到就移除这个候选地址再选。另一个细节是许可带有 `generation`，旧一轮请求再晚回来，也不能把刚打开的熔断器关掉。

对照提交 `50a3692`

## 十三、v4.3 · 单次等 3 秒，试三台会不会等 9 秒？

我之前只限制了每次等响应的时间。现在希望一次查询从进入 `sendRequest()` 开始，共用 5 秒预算。服务发现、建连、重试前的等待、等响应都要看同一份 [RpcDeadline](src/main/java/com/mitu/rpc/common/timeout/RpcDeadline.java)。

假设第一次找地址加建连用了 100 ms，第一次退避随机到了 60 ms。为了方便计算，先忽略其他开销。

```text
客户端调用线程                                  剩余预算
 0 ms     进入 sendRequest()，创建 deadline        5000 ms
 100 ms   发出请求 101                             4900 ms
3100 ms   等了 3000 ms，单次响应超时                1900 ms
3160 ms   退避 60 ms 后准备换地址                   1840 ms
3200 ms   找地址、拿连接又花了 40 ms，发出 102       1800 ms
          这次 future.get 最多等 min(3000, 1800)
5000 ms   仍没响应，总预算耗尽，结束调用                  0 ms
```

[ExponentialBackoff](src/main/java/com/mitu/rpc/client/retry/ExponentialBackoff.java) 先算等待上限，再从 0 到上限随机取一个毫秒数。第一次重试选 0～100 ms，第二次选 0～200 ms。虽然策略上限设置到了 1000 ms，目前最多重试两次，实际只用到前两档。这样一批同时失败的调用有机会错开发往下一台的时间。

- 退避时睡眠的是客户端调用线程，IO 线程照常收其他响应。如果退避时间已经大于等于剩余预算，就直接结束。
- 等连接最多 1 秒，等响应最多 3 秒，都要和剩余时间取较小值。某个线程等不及了，只结束它自己的等待，不能顺手关掉共享连接。
- 这 5 秒限制客户端继续等待和尝试的时间。它无法让服务端正在执行的插入回滚，也不能保证线程调度后恰好在第 5000 ms 返回。

对照提交 `7103d87`

## 十四、v4.4 · 服务端准备退出，刚才那笔查询还能回来吗？

假设 A 在执行业务，B 已经进了队列。现在我停掉服务端，C 还想通过原来的长连接发请求。只把 ZooKeeper 上的地址删掉，C 仍可能在缓存更新前发过来。

这次我把调用 [stop()](src/main/java/com/mitu/rpc/server/NettyRpcServer.java) 的线程单独画一列。运行 [TestServer](src/main/java/com/mitu/rpc/server/TestServer.java) 时，JVM 关闭钩子里的 `rpc-shutdown` 就可以扮演这个角色。

```text
停机线程                         服务端 Worker                 业务线程
    │                                │                            │
 businessPool.shutdown()             │                       A 继续执行
 关监听 Channel，不接新连接            │                            │
 逐个注销服务实例                     │                            │
 awaitTermination，最多等 5 秒       收到旧连接上的 C → 回 503        │
    │                                │ ◄────── writeAndFlush(A) ──┤
    │                            编码、写回 A                  从队列取 B
    │                                │ ◄────── writeAndFlush(B) ──┤
 业务池已结束                         │                        业务线程退出
 tracker.awaitWrites() ─────────► 等待已登记的业务写操作完成
 关闭已有客户端连接                    │
 关闭 Boss 和 Worker 线程组           ▼
```

我在这里分清了两次等待。

1. `awaitTermination()` 等业务线程池结束。`shutdown()` 已经让池子停止接新任务，原来排队的任务仍有机会执行。Worker 检查完状态到提交之间也可能刚好停机，所以捕获拒绝异常时还要再判断一次。
2. 业务线程调用 `writeAndFlush()` 后，数据可能还在等 Worker 写出。正常结束后，[DrainTracker](src/main/java/com/mitu/rpc/server/netty/DrainTracker.java) 给已登记的业务写操作合计再留最多 1 秒。写操作结束也不能证明客户端已经读到了结果。

**如果 5 秒到了，A 还没执行完呢？** 这条分支调用 `shutdownNow()`，取回队列里尚未开始的任务，并尝试中断正在执行的线程，然后进入连接清理。A 如果忽略中断，仍可能继续执行，等它回写时连接却已经关了。所以这里的 5 秒只是等业务池的上限。

对照提交 `b7dc705`

## 十五、v5.0 · 新增一个序列化器，为什么还要回去改工厂？

前面已经有 JDK 和 JSON 两种实现。假设我再写一个序列化器，能不能只实现接口、告诉程序去哪里加载它？这次我用 Java 自带的 `ServiceLoader` 加载实现类。

```text
第一次使用工厂
    │
    └─ SpiLoader.load(接口, 如何取标识)
          ├─ 找 META-INF/services/接口全限定名
          ├─ 按文件里写的实现类全限定名加载实例
          ├─ 取标识，检查空值、重复标识和空列表
          └─ 返回只读 Map，交给工厂保存

SerializerFactory                         LoadBalanceFactory
  0 → JdkSerializer 实例                    random     → RandomProvider
  1 → JsonSerializer 实例                   roundRobin → RoundRobinProvider
             │                                          │
  客户端 A 和 B 取到同一个 JSON 实例          各调一次 create()，各有一份轮询计数器
```

我对着 [序列化器配置文件](src/main/resources/META-INF/services/com.mitu.rpc.common.serializer.Serializer) 和 [负载均衡配置文件](src/main/resources/META-INF/services/com.mitu.rpc.common.loadbalance.LoadBalanceProvider) 才看懂为什么右边多了一层 Provider。

- [SerializerFactory](src/main/java/com/mitu/rpc/common/serializer/SerializerFactory.java) 按 `Serializer.type()` 返回的编号找实例。同一个 JVM、同一个类加载器里的多个客户端可以共享它。服务端如果单独启动在另一个 JVM，会加载自己的一份。两端得对同一编号使用相同的编码方式。
- [LoadBalanceFactory](src/main/java/com/mitu/rpc/common/loadbalance/LoadBalanceFactory.java) 按名字找到 Provider，再创建策略。这样客户端 A 的第 1 次轮询不会改变客户端 B 的起点。同一个客户端要一直复用自己的策略，每次请求都重新创建，计数器就总从 0 开始。

[SpiLoader](src/main/java/com/mitu/rpc/common/spi/SpiLoader.java) 在工厂初始化时读取配置。新实现加进文件后要重新启动，运行中的 Map 不会自己刷新。

对照提交 `18015b5`

## 十六、v5.1 · Spring 启动时，谁替我创建客户端和服务端？

前面两个 main 方法里要自己创建注册中心、服务端、客户端和代理。这次我用同一个 [RpcApplication](src/main/java/com/mitu/demo/RpcApplication.java) 启动两个进程，用 `mitu.rpc.role` 区分它们。先看谁依赖谁。

```text
SpringApplication.run()
    └─ 读取 AutoConfiguration.imports → RpcAutoConfiguration
          ├─ 绑定 mitu.rpc 下的配置 → RpcProperties
          ├─ 创建 ZkRegistry，连接 ZooKeeper
          │
          ├─ provider
          │    ├─ 准备 ServiceProvider，放入 Spring 管理的服务对象
          │    └─ 创建 NettyRpcServer → startServing() → 绑定端口、注册实例
          │
          └─ consumer
               └─ ClientTransport → NettyRpcClient → ClientProxy → 接口代理
```

Spring 通过 [自动配置入口](src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports) 找到 [RpcAutoConfiguration](src/main/java/com/mitu/rpc/spring/RpcAutoConfiguration.java)。沿着 `@Bean` 方法的参数往回找，就能看出这些对象怎么组装起来。

我原来在 main 里用 `server.start()`，它会等监听 Channel 关闭。创建 Bean 时如果也在这里一直等，Spring 就没法完成启动。现在 `startServing()` 等绑定和注册成功就返回，后续由 Netty 线程处理连接。容器正常关闭时，再通过 Bean 的销毁方法执行 `stop()` 或 `close()`。

**客户端启动时已经连上谁了？** 创建 ZkRegistry 时已经连接 ZooKeeper。仅仅创建 UserService 代理，还没有向用户服务的 9999 端口建连。调用代理方法时才会进入 `sendRequest()`。

这个版本我还得给每个服务手写 `@Bean`，在服务端逐个 `register()`，客户端逐个 `getProxy()`。多一个接口，两边都得记得补。

对照提交 `fc9a9b8`

## 十七、v5.2 · UserDemo 里的 userService 没有 new，什么时候有了值？

### 1. 服务端先把哪个对象放进本地表？

```java
@RpcService(interfaceClass = UserService.class)
public class UserServiceImpl implements UserService {
    // ...
}
```

启动类在 `com.mitu.demo`，实现类却在 `com.mitu.rpc.common.service.impl`。我在 [ProviderConfig](src/main/java/com/mitu/demo/ProviderConfig.java) 里单独指定扫描包，只找带 `@RpcService` 的类。

```text
Spring 创建服务端 Bean
    ├─ 读取 @RpcService 上的 interfaceClass → UserService.class
    ├─ context.getBean(name)               → Spring 管理的 UserServiceImpl
    ├─ services.register(接口, 对象)         → 放进本地服务表
    └─ rpcServer(services, zk, p)           → 绑定端口后将服务地址注册到 ZooKeeper
```

一个实现类可能实现多个接口，我用注解明确要暴露哪个。还要先把本地表填好，因为启动服务时要遍历这张表，才知道往 ZooKeeper 注册哪些服务名。

### 2. 客户端构造方法里能直接用 userService 吗？

```java
@RpcReference
private UserService userService;
```

我顺着 [UserDemo](src/main/java/com/mitu/demo/UserDemo.java) 的创建过程看了一遍。

```text
Spring 启动线程                         RpcReferenceBeanPostProcessor
    │                                               │
 执行 UserDemo 构造方法，字段还是 null                 │
 填充属性 ──────────────────────────► postProcessProperties()
    │                                    找到 @RpcReference
    │                                    读字段类型 UserService.class
    │                                    查代理缓存，缺少时才 getProxy()
    │ ◄───────────────────────────────── 把代理写入字段
 Bean 初始化完成                                     │
 执行 UserDemo.run()                                 │
    ├─ insertUserId(user) → 通过代理发出第一次请求，拿到 id
    └─ getUserByUserId(id) → 用刚才的 id 查询
```

所以在构造方法里调用还太早。[后置处理器](src/main/java/com/mitu/rpc/spring/RpcReferenceBeanPostProcessor.java) 只给标了注解的非 static、非 final 接口字段赋值。同一个处理器按接口缓存代理，两个 Bean 都引用 UserService 时可以拿到同一个代理。

注册后置处理器的时候用 `ObjectProvider<ClientProxy>` 先留一个获取入口。等真的遇到需要注入的字段、缓存里还没有代理时，再取 ClientProxy，避免注册后置处理器期间就提前创建它依赖的一串 Bean。

### 3. 我现在怎么跑通开头那句查询？

1. 本机启动 ZooKeeper，确认地址与 [application.yml](src/main/resources/application.yml) 一致，默认 `127.0.0.1:2181`。先只启动一个服务实例，避免插入和查询落到不同进程。
2. 在 IDEA 中运行 `com.mitu.demo.RpcApplication`，程序参数填 `--mitu.rpc.role=provider`。看到 9999 端口对应的服务注册成功后，让这个进程继续运行。
3. 用另一个运行配置启动同一个类，程序参数填 `--mitu.rpc.role=consumer`。看控制台里的 `远程查询结果 = ...`。UserDemo 会自己插入再查询，所以我用实际返回的 ID，不假定每次都是 1。
4. 想看每次收发和心跳，在对应进程的程序参数里加 `--logging.level.com.mitu.rpc=DEBUG`。保持两个进程运行，等连接读空闲。观察完再正常停止进程。

对照提交 `8d8aa49`

## 十八、v6.0 · 控制台打印了两个 User，就能证明响应没串吗？

开头一直查用户 1，到这里反而成了问题。A 和 B 都查 1，就算两个结果拿反了，我看着也一样。于是我让 A 查 1、B 查 2，再用门闩控制业务完成的顺序。

```text
测试线程                        服务端业务线程                客户端 PendingRequests
   │                                  │                                  │
 发出 A，等它进入业务 ───────────► A 暂停，等放行                    {A}
 发出 B，等它进入业务 ───────────► B 暂停，等放行                    {A, B}
 只放行 B ─────────────────────► B 返回用户 2 ─────────────────► {A}
 检查 B 拿到 2，A 仍没完成             │
 再放行 A ─────────────────────► A 返回用户 1 ─────────────────► 空
 关闭连接前先检查等待表                 │
```

[RpcMultiplexingTest](src/test/java/com/mitu/rpc/server/RpcMultiplexingTest.java) 里暂停的是业务线程，Worker 还能继续接收 B。检查也得放在关连接之前，否则 `channelInactive()` 清空了等待表，就看不出来正常调用有没有漏清理。

我又把顺序换了一次，让 A 先超时、B 开始等、A 的旧响应才到。等客户端 Handler 确实处理完旧响应，再确认 B 还没结束。这才验证了 v2.4 的 `requestId` 匹配和超时清理能一起工作。

当时 7 个测试类共 28 个用例，包含限流、熔断、故障转移和停机。每个文件为什么测、怎么控制并发、最后看到了什么，都记在 [v6.0 并发与故障测试记录](V6.0-并发与故障测试.md) 里。在项目根目录执行 `mvn test` 就能跑，测试用本机随机端口和测试用的服务发现，不需要先启动 ZooKeeper。

对照提交 `cae5840`、`98cdd55`

## 十九、v6.1 · 加了一倍调用线程，为什么每秒只多查了几千次？

正确性测试里，我故意让请求停在指定位置。这次我要看请求连续进来时，最先在哪儿开始等。我在仓库外单独写了压测程序，用 `sayHello` 返回的小字符串校验每次结果。

```text
本机客户端 JVM                                       本机服务端 JVM
 N 个调用线程，共用代理                                  固定一个地址
    │                                                     │
 预热，先把连接建好 ───────────────────────────────────► 接收连接
    │                                                     │
 记开始时间 → 调代理 → 编码 ─────── TCP ───────────────► 解码，记录提交时刻
    │                                                业务线程记录开始时刻
    │                                                调用 sayHello
 校验结果，记录耗时 ◄────────────── TCP ─────────────── 返回响应或拒绝
    └─ 当前线程再发下一次，直到本轮结束
```

我用固定地址，测试限流器全部放行。否则按默认每秒补 5 个令牌，测到的大部分会是限流响应。两个 JVM 跑在同一台 i7-12700 上，JDK 25、JSON、单条长连接、关闭逐请求日志。每档预热 5 秒，测 3 轮，每轮 4 秒。

| 调用线程 | 成功 QPS | 成功率 | 成功请求 P99 | 三轮繁忙拒绝合计 |
|---:|---:|---:|---:|---:|
| 1 | 15,176 | 100% | 0.1854 ms | 0 |
| 8 | 67,303 | 100% | 0.2765 ms | 0 |
| 16 | 79,414 | 99.754% | 0.4226 ms | 2,370 |
| 32 | 83,201 | 99.166% | 0.6520 ms | 8,348 |

每轮只把返回内容正确的调用计入成功 QPS。P99 是把成功调用按耗时从小到大排，约 99% 的调用能在这个时间内完成。上表这两列分别取三轮中位数。

从 16 加到 32，成功 QPS 只多了 3,787，P99 和拒绝次数却都上去了。快速返回一次「服务端繁忙」，调用线程马上能发起下一笔，光看一共完成多少次很容易高估性能。

我又把业务换成模拟阻塞。8 个调用线程时，任务从提交到开始平均要等约 9 ms。这段时间包含排队和线程调度。我先回头查 v2.2 配的业务池，再看轻业务下单条连接的 IO 线程。

压测时的代码基线 `98cdd55`。压测程序和原始 CSV 放在本机独立目录 `RPC-MITU-V6.1-bench`，这里记录当时的实验条件和结果，`mvn test` 不包含这些压测。

## 二十、v6.2 · 最大线程数写了 5，为什么只有 3 个线程在干活？

我重新按线程池接收任务的顺序数了一遍。假设线程池从空开始，8 个调用一起进来，前面的业务都没结束。

```text
核心 / 最大 / 队列         正在执行业务               在队列里等
     3 / 5 / 10             A B C                     D E F G H
     8 / 8 / 10             A B C D E F G H           空
```

第一组的队列还能放下 5 个任务，根本走不到创建第 4、5 个线程那一步。这次我把三个参数放进 [BusinessPoolConfig](src/main/java/com/mitu/rpc/server/BusinessPoolConfig.java)。旧构造方法和 Spring 没配业务池时保留 `3/5/10`，当前 Spring 示例在 `mitu.rpc` 下面显式配置了另一组值。

```yaml
business-pool:
  core-threads: 8
  max-threads: 8
  queue-capacity: 10
```

这次我还踩了一个坑。模拟慢业务写的是 `Thread.sleep(5)`，两批结果相差很大。反过来换顺序重测时，我把实际睡了多久也记了下来。下面是单连接、16 并发这组复测。

| 核心 / 最大 / 队列 | 实际平均休眠 | 提交到开始 | 成功 QPS | 成功率 | 成功 P99 |
|---|---:|---:|---:|---:|---:|
| 3 / 5 / 10 | 15.53 ms | 30.75 ms | 320 | 5.99% | 50.05 ms |
| 8 / 8 / 10 | 15.54 ms | 14.22 ms | 513 | 99.96% | 33.39 ms |

每个任务占用线程约 15.5 ms。忽略其他开销，5 个线程每秒大约完成 `5 ÷ 0.0155 ≈ 323` 次，8 个大约完成 516 次，和实测接近。第一组一旦挤满，调用线程收到拒绝后马上再发，短时间里累积了很多次失败。

这说明增加线程帮到了这组阻塞任务。换回只拼接字符串的业务，还得单独看 IO 和 CPU。队列仍然有界，满载时仍然用 `AbortPolicy`。

对照提交 `d4d3fcc`

## 二十一、v6.3 · 一条连接已经能同时等 32 个结果，为什么还要第二条？

我把 v2.4 的图又看了一遍。等待表可以同时存 32 个 Future，但同一条 Channel 的读写和这里的编解码仍由绑定的一个 EventLoop 处理。组里即使还有空闲线程，也不会一起处理这条 Channel 的读事件。

### 1. 先选服务地址，再选这个地址下的连接

```text
调用线程 A、B、C、D → 同一个代理 → 同一个 NettyRpcClient
                                      │
                         服务发现、过滤候选、负载均衡
                                      │
                             假设都选中 9999
                                      ▼
                 ClientTransport → ChannelProvider
                                      │
                           9999 的 AddressPool
                      nextIndex() 依次取 0、1、0、1
                          ┌───────────┴───────────┐
                        槽位 0                   槽位 1
                   ChannelFuture A          ChannelFuture B
                          │                       │
                   Channel A                Channel B
                   等待表 {101,103}          等待表 {102,104}
                          │                       │
                 ┌────────┴───────────────────────┴────────┐
                 │ 同一个客户端 EventLoopGroup             │
                 │      EventLoop 1          EventLoop 2  │
                 └────────┬───────────────────────┬────────┘
                         TCP                     TCP
                    服务端 Worker 1          服务端 Worker 2
                          └───────────┬───────────┘
                               同一个业务线程池
```

我在 [ClientTransport](src/main/java/com/mitu/rpc/client/rpcclient/ClientTransport.java) 里只创建一组 IO 线程。图里两条连接分到了不同线程，实际还取决于组内有多少线程。`connections-per-address` 省略时为 1，当前 Spring 客户端配置为 2。第一次用到某个槽位才发起建连。

[ChannelProvider](src/main/java/com/mitu/rpc/client/netty/ChannelProvider.java) 对当前地址的池加锁，轮询选位置、检查旧连接、保存新 Future，再到锁外等连接完成。这样第三个请求轮回槽位 0 时，就算第一条还没连好，也能等同一个 Future。

假设 A 断了，A 的等待表里 101 和 103 会失败，B 上的 102 和 104 还可以正常返回。清理槽位前还要检查里面是否仍然是原来的 Future，避免旧连接迟到的关闭回调把新连接删掉。下次选到空槽位再补建。

### 2. 怎么证明四条连接真的都在干活？

旧压测程序每加一条连接还会多建一份 ClientTransport。我改成所有调用线程共享一个代理、一份 transport，检查每条 Channel 的 `eventLoop().parent()` 都是同一个对象。服务端分别统计每条连接收到的普通请求，排除心跳。

其中一轮 32 并发的结果让我印象很深。

```text
服务端共收到 364,572 次业务请求
    ├─ A  91,143 次
    ├─ B  91,143 次
    ├─ C  91,143 次
    └─ D  91,143 次

364,572 次到达 = 363,850 次正确返回 + 722 次业务池拒绝
```

轮询分得很均匀，业务池仍会满。所以后面我把成功率也放进对照表。

### 3. 两条还是四条？

本机双 JVM、JSON、`sayHello` 小字符串、业务池 `8/8/10`、固定一个地址、关闭逐请求日志、测试限流器放行。先测 1 → 2 → 4 条，再反过来测 4 → 2 → 1 条。每批每档预热 3 秒，测 3 轮，每轮 3 秒。下面只摘出 32 并发的结果。

| 每地址连接数 | 成功 QPS | 成功率 | 成功 P99 | 两端合计 CPU 核数 |
|---:|---:|---:|---:|---:|
| 1 | 84,467 | 99.483% | 0.618 ms | 2.59 |
| 2 | 115,844 | 99.254% | 0.811 ms | 4.96 |
| 4 | 121,666 | 99.729% | 0.719 ms | 8.59 |

成功率按六轮正确返回总数除以请求总数，其余列取六轮中位数。我还单独取出 v6.2 的代码用同样的单连接条件复测，成功 QPS 为 84,541，和这次的 84,467 很接近。

从 1 条到 2 条，成功 QPS 提高约 37.1%，但 P99 变长了，拒绝比例也上升了。从 2 条到 4 条，成功 QPS 再增加约 5%，两端合计 CPU 占用却增加约 73%。所以我在学习配置里先留 2 条。假如要求成功率至少 99.9%，这三组 32 并发都没达标。

对照提交 `85827cf`

## 二十二、v6.4 · 连查一万次用户 1，哪些工作真的需要做一万次？

### 1. 查找方法的工作能提前到什么时候？

以前每个业务任务都会根据方法名和参数类型查 Method，再取一次泛型参数类型。我试着把这两步移到注册时。回到 [ServiceProvider](src/main/java/com/mitu/rpc/server/ServiceProvider.java)，现在本地表里多了一张只读方法表。

```text
服务注册时，做一次
 UserService → RegisteredService
                 ├─ instance → Spring 管理的 UserServiceImpl
                 └─ methods
                      ├─ getUserByUserId + [Integer] → Method 和 Type[]
                      └─ insertUserId    + [User]    → Method 和 Type[]

每次请求，业务线程各自执行
 线程 A  查询 1 ─┐
                 ├─ 查到同一份方法信息 ─┬─ A 用自己的参数 [1] 调用 → 用户 1
 线程 B  查询 2 ─┘                     └─ B 用自己的参数 [2] 调用 → 用户 2
```

`MethodKey` 里要有参数类型才能区分重载。两次网络请求反序列化出的 Class 数组可能是两个对象，用 List 按元素比较才匹配得上。注册时只收录接口公开的实例方法，旧 BIO 和 Netty 都通过 `serviceProvider.invoke()` 查表。**缓存的是怎么调用这个方法，每次仍然要执行 `Method.invoke()` 读取当时的用户数据。**

### 2. JSON 已经解出了 Integer，还要再转一次吗？

我拿开头的查询跟了一遍 [JsonSerializer.convert()](src/main/java/com/mitu/rpc/common/serializer/impl/JsonSerializer.java)。

| 走到哪一步 | 实际拿到 | 需要的类型 | 我怎么处理 |
|---|---|---|---|
| 服务端收到查询参数 | Integer | Integer | 类型已经匹配，直接返回 |
| 服务端收到插入参数 | LinkedHashMap | User | 交给 Jackson 还原 |
| 客户端收到插入结果 | Integer | Integer | 直接返回 |
| 客户端收到查询结果 | LinkedHashMap | User | 交给 Jackson 还原 |
| 假设以后批量查询 | `List<LinkedHashMap>` | `List<User>` | 保留泛型信息，继续转换里面的元素 |

这里省掉的是解码以后多余的类型转换。网络上的 JSON 字节仍然需要反序列化。基本类型也要先看对应的包装类，例如 Integer 可以直接给 int 用，但目标是 long 时仍要转换。

### 3. 一次 sayHello 原来会打几条日志？

以前客户端准备发送、服务端收到、业务线程开始执行、HelloServiceImpl 执行，各打一条 INFO。每秒 1 万次调用就要处理约 4 万条这样的日志。现在把逐请求细节和正常心跳放在 DEBUG，保留启动、注册、停机以及异常日志。日志格式里已有线程名，调试时再对照 requestId 看同一笔请求跨了哪些线程。

我又在同一次实验里对照了改动前后两版，8 并发，每组 3 轮，每轮 3 秒。压测程序把控制台输出重定向到空输出流，下面只比较这批短测的成功 QPS 中位数。

| 本机 JSON 轻业务 | 改动前 | 改动后 |
|---|---:|---:|
| 单连接，INFO | 20,901 | 22,819 |
| 单连接，关闭日志 | 23,571 | 23,451 |
| 四连接，关闭日志 | 20,589 | 18,512 |

INFO 这组高了约 9.2%，关日志的单连接组变化很小，四连接组反而低了。这批实验的单连接基线也跟上次不同，不能拿两批绝对值直接比较。我能从代码确认减少了重复查找、转换和日志输出，单靠这几轮还分不出每一项分别节省了多少时间。

改完后我又检查了一遍重载方法的匹配、接口以外的方法能不能被调用、`List<User>` 往返后元素的类型，还有 Integer 传给 int 和 long 的区别。v6.0 的 28 项加上 v6.3 的 6 项、这次本地新增的 4 项，当时共跑了 38 项，全部通过。

### 4. 最后再走一遍 getUserByUserId(1)

假设 Spring 已经启动，用户 1 存在，这次查到了可用实例，选中的连接也已建立。

```text
客户端调用线程             客户端 IO 线程             服务端 Worker             服务端业务线程
      │                          │                          │                         │
 userService.getUserByUserId(1)  │                          │                         │
 ClientProxy 组装请求             │                          │                         │
 读地址缓存、过滤和选址            │                          │                         │
 取得熔断许可，生成 101           │                          │                         │
 轮询选 Channel A                │                          │                         │
 登记 101 → Future               │                          │                         │
 writeAndFlush ────────────► 编码并发送 ──────────────► 解码出请求 101               │
 future.get 等待                 │                     检查停机、取令牌               │
      │                          │                     提交任务 ──────────────► 查方法表
      │                          │                          │                   复用 Integer
      │                          │                          │                   调用实现类
      │                          │                     编码 ◄───────────────── 在原 ctx 回写
      │                     解码响应 101 ◄────────────── 发回 Channel A              │
      │ ◄────────────────── 取走并完成 Future                │                         │
 校验响应，更新熔断器              │                          │                         │
 代理检查响应码，还原 User         │                          │                         │
 返回 User，保留连接               ▼                          ▼                         ▼
```

回到最开始的三个问题。等结果的是发起查询的调用线程，执行查询的是服务端业务线程。服务端靠任务里保留的 `ctx` 沿原连接回写，客户端靠这条连接的等待表和 `requestId` 找到对应的 Future。三个人同时查用户 1，最后也能各自拿到自己那次调用的结果。

对照提交 `608b3b2`
