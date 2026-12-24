# RPC-MITU ｜我手写 RPC 的学习记录

我一直用同一句代码看每次改动到底改了哪里。

```java
User user = userService.getUserByUserId(1);
```

假设服务端已经存了 ID 为 1 的用户。从客户端按下回车，到拿到这个 User，中间谁在等？谁在执行方法？结果怎么回到原来那个线程？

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

本地用 JDK 17 和 Maven，先运行 [TestServer](src/main/java/com/mitu/rpc/server/TestServer.java)，再运行 [TestClient](src/main/java/com/mitu/rpc/client/TestClient.java)。先插入用户，再拿返回的 ID 查询。默认走 JDK 序列化，想对照 JSON 时可以用 `new NettyRpcClient("127.0.0.1", 9999, SerializerType.JSON)`。我只在可信的本机环境做原生反序列化实验。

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

## 下一步 · v3

现在我还要在客户端写死 `127.0.0.1:9999`。如果 UserService 换了端口，或者同时启动两台服务，我怎么只凭接口名找到可用地址？下一步再学 ZooKeeper 和 Curator，先把找到地址和拿地址复用连接这两件事分开。
