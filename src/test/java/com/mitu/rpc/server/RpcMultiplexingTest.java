package com.mitu.rpc.server;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.netty.PendingRequests;
import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.loadbalance.impl.RoundRobinLoadBalance;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import com.mitu.rpc.common.serializer.SerializerType;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.server.netty.DrainTracker;
import com.mitu.rpc.server.netty.NettyServerHandler;
import com.mitu.rpc.server.netty.NettyServerInitializer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

public class RpcMultiplexingTest {

    private static final int WIDTH = 10;
    private static final int ROUNDS = 10;

    // 1. 只在测试中替换查询逻辑。public 让另一个包里的 NettyServerHandler 能反射调用。
    public static class ControlledUsers extends UserServiceImpl {
        final CountDownLatch aEntered = new CountDownLatch(1);
        final CountDownLatch bEntered = new CountDownLatch(1);
        final CountDownLatch releaseA = new CountDownLatch(1);
        final CountDownLatch releaseB = new CountDownLatch(1);
        final CountDownLatch releaseBatch = new CountDownLatch(1);

        @Override
        public User getUserByUserId(Integer id) {
            if (id == 1) {
                aEntered.countDown();
                waitForRelease(releaseA);
            } else if (id == 2) {
                bEntered.countDown();
                waitForRelease(releaseB);
            } else {
                // 批量用例的第一轮先暂停。放行后门一直开着，后九轮无需再等。
                waitForRelease(releaseBatch);
            }
            return User.builder().id(id).userName("user-" + id).build();
        }

        private void waitForRelease(CountDownLatch gate) {
            try {
                // 比客户端的单次响应超时（3 秒）长，让超时用例由客户端先结束等待。
                if (!gate.await(8, SECONDS)) {
                    throw new IllegalStateException("测试未按时放行");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("测试业务线程被中断", e);
            }
        }
    }

    // 2. JUnit 默认每次测试都创建新实例。每个用例有自己独立的客户端、服务器和计数器。
    private final ControlledUsers users = new ControlledUsers();
    private final ClientTransport transport = new ClientTransport();
    private final ExecutorService callers = Executors.newFixedThreadPool(WIDTH);
    private final NioEventLoopGroup boss = new NioEventLoopGroup(1);
    private final NioEventLoopGroup workers = new NioEventLoopGroup(2);
    private final DrainTracker tracker = new DrainTracker();
    private final ExecutorService business = new ThreadPoolExecutor(
            3, 5, 60, SECONDS, new ArrayBlockingQueue<>(10),
            new ThreadPoolExecutor.AbortPolicy());

    private final AtomicInteger accepted = new AtomicInteger();
    private final AtomicInteger received = new AtomicInteger();
    private final Set<Long> ids = ConcurrentHashMap.newKeySet();
    private final CountDownLatch firstTenDecoded = new CountDownLatch(WIDTH);
    private Channel listener;
    private InetSocketAddress address;

    // 3. Worker 在解码后观察请求，只计数并向下传递，不在 IO 线程等待。
    private class RequestProbe extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof RpcMessage rpc && rpc.getMessageType() == MessageType.REQUEST) {
                received.incrementAndGet();
                ids.add(rpc.getRequestId());
                firstTenDecoded.countDown();
            }
            ctx.fireChannelRead(msg);
        }
    }

    // 4. 真实的本机 TCP，复用项目的服务端 Pipeline。只替换启动外壳，便于观测连接。
    @BeforeEach
    void startServer() throws Exception {
        ServiceProvider services = new ServiceProvider();
        services.register(UserService.class, users);

        NettyServerInitializer initializer =
                new NettyServerInitializer(services, business, tracker, () -> true) {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        accepted.incrementAndGet();
                        super.initChannel(ch);
                        String handler = ch.pipeline().context(NettyServerHandler.class).name();
                        ch.pipeline().addBefore(handler, "requestProbe", new RequestProbe());
                    }
                };

        listener = new ServerBootstrap()
                .group(boss, workers)
                .channel(NioServerSocketChannel.class)
                .childHandler(initializer)
                .bind("127.0.0.1", 0).sync().channel();
        address = (InetSocketAddress) listener.localAddress();
    }

    private UserService createApi(byte serializer) {
        NettyRpcClient client = new NettyRpcClient(
                name -> List.of(address), serializer, new RoundRobinLoadBalance(), transport);
        return new ClientProxy(client).getProxy(UserService.class);
    }

    // 5. 必须等服务端已收到请求再调用。提前取 Channel 会掩盖多个线程首次建连的竞争。
    private Channel currentChannel() throws InterruptedException {
        return transport.getChannel(address, new RpcDeadline(1000));
    }

    private PendingRequests pending(Channel channel) {
        PendingRequests table = channel.attr(NettyClientHandler.PENDING_REQUESTS).get();
        assertNotNull(table);
        return table;
    }

    private void checkUser(int expected, User actual) {
        assertNotNull(actual);
        assertEquals(Integer.valueOf(expected), actual.getId(), "用户 ID 匹配错误");
        assertEquals("user-" + expected, actual.getUserName(), "用户名匹配错误");
    }

    private void checkFinished(Channel original, PendingRequests table, int total)
            throws InterruptedException {
        assertTrue(original.isActive(), "原连接不应提前关闭");
        assertSame(original, currentChannel(), "应复用原始客户端 Channel");
        assertSame(table, pending(original), "等待表不应被替换");
        assertEquals(0, table.size(), "仍有未清理的请求");
        assertEquals(1, accepted.get(), "服务端累计接收的连接数应为 1");
        assertEquals(1, tracker.clients().size(), "当前应有一条活跃连接");
        assertEquals(total, received.get(), "业务请求数不正确");
        assertEquals(total, ids.size(), "requestId 应互不重复");
        System.out.printf("connections=%d requests=%d uniqueIds=%d pending=%d%n",
                accepted.get(), received.get(), ids.size(), table.size());
    }

    // 6. 先发 A 再发 B。B 已经拿到正确结果，才允许 A 返回。
    @ParameterizedTest
    @ValueSource(bytes = {SerializerType.JDK, SerializerType.JSON})
    void secondResponseArrivesFirst(byte serializer) throws Exception {
        UserService api = createApi(serializer);
        // 完成队列按实际结束顺序放入 Future，成功和异常结束都会进入队列。
        CompletionService<User> done = new ExecutorCompletionService<>(callers);
        Future<User> a = done.submit(() -> api.getUserByUserId(1));
        assertTrue(users.aEntered.await(3, SECONDS), "A 未进入服务端业务方法");
        Channel channel = currentChannel();
        PendingRequests table = pending(channel);
        assertEquals(1, table.size());

        Future<User> b = done.submit(() -> api.getUserByUserId(2));
        assertTrue(users.bEntered.await(2, SECONDS), "B 未进入服务端业务方法");
        assertEquals(1, accepted.get());
        assertEquals(2, table.size(), "同一条连接应同时有两个未完成请求");

        users.releaseB.countDown();
        Future<User> first = done.poll(2, SECONDS);
        assertNotNull(first, "放行 B 后没有调用完成");
        assertSame(b, first, "先放行了 B，先结束的调用却是 A，请检查 requestId 匹配");
        checkUser(2, b.get(2, SECONDS));
        assertFalse(a.isDone(), "A 尚未放行，不能提前完成");
        assertEquals(1, table.size(), "应该只剩 A 在等待");

        users.releaseA.countDown();
        checkUser(1, a.get(2, SECONDS));
        checkFinished(channel, table, 2);
    }

    // 7. 10 个并发调用者，10 轮共 100 次。第一轮从没有连接开始。
    @ParameterizedTest
    @ValueSource(bytes = {SerializerType.JDK, SerializerType.JSON})
    void concurrentFirstUseAndReuse(byte serializer) throws Exception {
        UserService api = createApi(serializer);
        CountDownLatch ready = new CountDownLatch(WIDTH);
        CountDownLatch start = new CountDownLatch(1);
        Channel original = null;
        PendingRequests table = null;

        for (int round = 0; round < ROUNDS; round++) {
            int base = 101 + round * WIDTH;
            List<Future<User>> futures = new ArrayList<>();
            for (int i = 0; i < WIDTH; i++) {
                int id = base + i;
                futures.add(callers.submit(() -> {
                    ready.countDown();
                    if (!start.await(5, SECONDS)) {
                        throw new IllegalStateException("未收到开始信号");
                    }
                    return api.getUserByUserId(id);
                }));
            }

            if (round == 0) {
                assertTrue(ready.await(3, SECONDS), "调用线程未就绪");
                assertEquals(0, accepted.get(), "第一轮不能预建连接");
                start.countDown();
                assertTrue(firstTenDecoded.await(3, SECONDS), "首轮 10 个请求未全部到达");
                original = currentChannel();
                table = pending(original);
                assertEquals(1, accepted.get());
                assertEquals(WIDTH, table.size(), "首轮应有 10 个请求同时等待");
                users.releaseBatch.countDown();
            }

            for (int i = 0; i < WIDTH; i++) {
                checkUser(base + i, futures.get(i).get(4, SECONDS));
            }
            assertEquals(0, table.size(), "第 " + (round + 1) + " 轮结束仍有残留");
        }
        checkFinished(original, table, WIDTH * ROUNDS);
    }

    // 8. A 先超时。等 B 正在使用同一条连接时才放行 A，检查迟到的响应是否影响 B。
    @ParameterizedTest
    @ValueSource(bytes = {SerializerType.JDK, SerializerType.JSON})
    void lateResponseCannotCompleteAnotherCall(byte serializer) throws Exception {
        UserService api = createApi(serializer);
        Future<User> a = callers.submit(() -> api.getUserByUserId(1));
        assertTrue(users.aEntered.await(3, SECONDS), "A 未进入业务方法");
        Channel channel = currentChannel();
        PendingRequests table = pending(channel);
        assertEquals(1, table.size());
        long requestA = ids.iterator().next();

        // 测试线程给 6 秒上限。期望的是 RPC 自己抛出失败，而非测试线程 get 超时。
        checkCallFailure(a, "等待RPC响应超时");
        assertEquals(0, table.size(), "A 超时后必须清理自己的记录");
        assertTrue(channel.isActive(), "单个请求超时不能关闭共享连接");

        Future<User> b = callers.submit(() -> api.getUserByUserId(2));
        assertTrue(users.bEntered.await(2, SECONDS), "B 未进入业务方法");
        assertEquals(1, table.size());

        // 等客户端真正处理完 A 的迟到响应再检查 B，避免在 A 还没回来时误判通过。
        CountDownLatch lateHandled = new CountDownLatch(1);
        String handler = channel.pipeline().context(NettyClientHandler.class).name();
        channel.pipeline().addBefore(handler, "lateResponseProbe", new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                boolean late = msg instanceof RpcMessage rpc
                        && rpc.getMessageType() == MessageType.RESPONSE
                        && rpc.getRequestId() == requestA;
                ctx.fireChannelRead(msg);
                if (late) {
                    lateHandled.countDown();
                }
            }
        });
        users.releaseA.countDown();
        assertTrue(lateHandled.await(2, SECONDS), "没有观察到 A 的迟到响应");
        assertFalse(b.isDone(), "A 的迟到响应不能唤醒 B");
        assertEquals(1, table.size(), "只能剩下 B");

        users.releaseB.countDown();
        checkUser(2, b.get(2, SECONDS));
        checkFinished(channel, table, 2);
    }

    // 9. 服务端主动断开这条连接，监听端口仍然开放。先检查旧请求失败，再验证新请求重连。
    @ParameterizedTest
    @ValueSource(bytes = {SerializerType.JDK, SerializerType.JSON})
    void disconnectClearsOldRequestsAndAllowsReconnect(byte serializer) throws Exception {
        UserService api = createApi(serializer);
        Future<User> a = callers.submit(() -> api.getUserByUserId(1));
        Future<User> b = callers.submit(() -> api.getUserByUserId(2));
        assertTrue(users.aEntered.await(3, SECONDS));
        assertTrue(users.bEntered.await(2, SECONDS));
        Channel old = currentChannel();
        PendingRequests oldTable = pending(old);
        assertEquals(2, oldTable.size());
        assertEquals(1, tracker.clients().size());

        tracker.clients().iterator().next().close().sync();
        checkCallFailure(a, "连接已关闭");
        checkCallFailure(b, "连接已关闭");
        assertFalse(old.isActive());
        assertEquals(0, oldTable.size(), "断开的连接不能残留等待请求");

        // 仍有一个空闲核心线程可以处理新请求，旧 A、B 在清理阶段才放行。
        users.releaseBatch.countDown();
        checkUser(3, api.getUserByUserId(3));
        Channel replacement = currentChannel();
        assertNotSame(old, replacement);
        assertTrue(replacement.isActive());
        assertNotSame(oldTable, pending(replacement));
        assertEquals(0, pending(replacement).size());
        assertEquals(2, accepted.get(), "应只新增一条连接");
        assertEquals(3, received.get());
        assertEquals(3, ids.size());
    }

    // V6.3 多连接首次创建、断线隔离与轮询。
    @ParameterizedTest
    @ValueSource(bytes = {SerializerType.JDK, SerializerType.JSON})
    void twoChannelsShareTenCalls(byte serializer) throws Exception {
        try (var multi = new ClientTransport(2)) {
            var client = new NettyRpcClient(name -> List.of(address), serializer,
                    new RoundRobinLoadBalance(), multi);
            UserService api = new ClientProxy(client).getProxy(UserService.class);
            CountDownLatch ready = new CountDownLatch(WIDTH);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<User>> calls = new ArrayList<>();
            for (int i = 0; i < WIDTH; i++) {
                int id = 101 + i;
                calls.add(callers.submit(() -> {
                    ready.countDown();
                    assertTrue(go.await(5, SECONDS));
                    return api.getUserByUserId(id);
                }));
            }
            assertTrue(ready.await(3, SECONDS));
            go.countDown();
            assertTrue(firstTenDecoded.await(2, SECONDS));
            assertEquals(2, accepted.get());
            // 已经有十个请求通过服务端解码，两个槽位均已建好。
            Channel a = multi.getChannel(address, new RpcDeadline(1000));
            Channel b = multi.getChannel(address, new RpcDeadline(1000));
            assertNotSame(a, b);
            assertSame(a.eventLoop().parent(), b.eventLoop().parent());
            assertNotSame(pending(a), pending(b));
            assertEquals(5, pending(a).size());
            assertEquals(5, pending(b).size());
            users.releaseBatch.countDown();
            for (int i = 0; i < WIDTH; i++) {
                checkUser(101 + i, calls.get(i).get(3, SECONDS));
            }
            assertEquals(0, pending(a).size());
            assertEquals(0, pending(b).size());
            assertEquals(10, ids.size());
            assertEquals(2, accepted.get());
        }
    }

    @Test
    void fourSlotsRotateWithinOneEventLoopGroup() throws Exception {
        try (var multi = new ClientTransport(4)) {
            List<Channel> first = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                Channel c = multi.getChannel(address, new RpcDeadline(2000));
                assertFalse(first.contains(c));
                first.add(c);
                assertSame(first.get(0).eventLoop().parent(), c.eventLoop().parent());
            }
            for (int i = 0; i < 12; i++) {
                assertSame(first.get(i % 4), multi.getChannel(address, new RpcDeadline(1000)));
            }
        }
    }

    @Test
    void reconnectOneSlotAndStop() throws Exception {
        var multi = new ClientTransport(2);
        Channel a, b, replacement;
        try {
            a = multi.getChannel(address, new RpcDeadline(2000));
            b = multi.getChannel(address, new RpcDeadline(2000));
            assertNotSame(a, b);
            assertSame(a, multi.getChannel(address, new RpcDeadline(1000)));
            assertSame(b, multi.getChannel(address, new RpcDeadline(1000)));

            a.close().sync();
            replacement = multi.getChannel(address, new RpcDeadline(2000));
            assertNotSame(a, replacement);
            assertNotSame(b, replacement);
            assertTrue(replacement.isActive());
            assertSame(b, multi.getChannel(address, new RpcDeadline(1000)));
            assertSame(replacement, multi.getChannel(address, new RpcDeadline(1000)));
        } finally {
            multi.close();
        }
        assertTrue(b.closeFuture().await(2, SECONDS));
        assertTrue(replacement.closeFuture().await(2, SECONDS));
        assertThrows(IllegalStateException.class, () ->
                multi.getChannel(address, new RpcDeadline(1000)));
    }

    @Test
    void twoConnectionsFailIndependently() throws Exception {
        try (var multi = new ClientTransport(2)) {
            var client = new NettyRpcClient(name -> List.of(address), SerializerType.JSON,
                    new RoundRobinLoadBalance(), multi);
            UserService api = new ClientProxy(client).getProxy(UserService.class);
            Future<User> first = callers.submit(() -> api.getUserByUserId(1));
            assertTrue(users.aEntered.await(2, SECONDS));
            Future<User> second = callers.submit(() -> api.getUserByUserId(2));
            assertTrue(users.bEntered.await(2, SECONDS));
            Channel a = multi.getChannel(address, new RpcDeadline(1000));
            Channel b = multi.getChannel(address, new RpcDeadline(1000));
            assertEquals(1, pending(a).size());
            assertEquals(1, pending(b).size());
            a.close().sync();
            assertThrows(ExecutionException.class, () -> first.get(2, SECONDS));
            assertEquals(0, pending(a).size());
            assertTrue(b.isActive());
            assertEquals(1, pending(b).size());
            users.releaseB.countDown();
            checkUser(2, second.get(2, SECONDS));
            assertEquals(0, pending(b).size());
            users.releaseA.countDown();
        }
    }

    @Test
    void connectionCountConfig() {
        var source = new org.springframework.boot.context.properties.source.MapConfigurationPropertySource();
        source.put("mitu.rpc.role", "consumer");
        var binder = new org.springframework.boot.context.properties.bind.Binder(source);
        var type = com.mitu.rpc.spring.RpcProperties.class;
        assertEquals(1, binder.bind("mitu.rpc", type).get().connectionsPerAddress());
        source.put("mitu.rpc.connections-per-address", "2");
        assertEquals(2, binder.bind("mitu.rpc", type).get().connectionsPerAddress());
        source.put("mitu.rpc.connections-per-address", "0");
        assertThrows(org.springframework.boot.context.properties.bind.BindException.class,
                () -> binder.bind("mitu.rpc", type));
        assertThrows(IllegalArgumentException.class, () -> new ClientTransport(0));
    }

    private void checkCallFailure(Future<User> call, String expected) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> call.get(6, SECONDS));
        RuntimeException cause = assertInstanceOf(RuntimeException.class, failure.getCause());
        assertTrue(cause.getMessage().contains(expected), () -> "实际失败原因：" + cause);
    }

    // 10. 即使中途断言失败，JUnit 也会执行这里。先放行，再回收资源。
    @AfterEach
    void stopServer() throws InterruptedException {
        users.releaseA.countDown();
        users.releaseB.countDown();
        users.releaseBatch.countDown();
        callers.shutdownNow();
        if (listener != null) {
            listener.close().awaitUninterruptibly(2, SECONDS);
        }
        transport.close();
        business.shutdown();
        try {
            // 断线用例里仍有旧业务需要退出。让它们先提交写操作，再关闭 Worker。
            if (business.awaitTermination(2, SECONDS)) {
                tracker.awaitWrites();
            }
            callers.awaitTermination(2, SECONDS);
        } finally {
            business.shutdownNow();
            tracker.clients().close().awaitUninterruptibly(2, SECONDS);
            boss.shutdownGracefully(0, 2, SECONDS).awaitUninterruptibly(3, SECONDS);
            workers.shutdownGracefully(0, 2, SECONDS).awaitUninterruptibly(3, SECONDS);
        }
    }
}
