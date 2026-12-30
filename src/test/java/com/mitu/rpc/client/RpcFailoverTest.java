package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.codec.RpcDecoder;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import com.mitu.rpc.common.serializer.SerializerType;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import com.mitu.rpc.support.LocalRpcServer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static com.mitu.rpc.support.LocalRpcServer.query;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

public class RpcFailoverTest {
    private final ClientTransport transport = new ClientTransport();
    private final NioEventLoopGroup io = new NioEventLoopGroup(2);
    private final List<Channel> listeners = new ArrayList<>();
    private final List<InetSocketAddress> choices = new ArrayList<>();
    private final ConcurrentLinkedQueue<Long> droppedIds = new ConcurrentLinkedQueue<>();

    // 故障节点读完一个真实 RPC 帧就断开，不回响应。用动态端口避免依赖某个端口恰好空闲。
    private InetSocketAddress droppingNode() throws InterruptedException {
        Channel listener = new ServerBootstrap().group(io).channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new RpcDecoder(), new SimpleChannelInboundHandler<RpcMessage>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, RpcMessage msg) {
                                if (msg.getMessageType() == MessageType.REQUEST) {
                                    droppedIds.add(msg.getRequestId());
                                    ctx.close();
                                }
                            }
                        });
                    }
                }).bind("127.0.0.1", 0).sync().channel();
        listeners.add(listener);
        return (InetSocketAddress) listener.localAddress();
    }

    // 每次发现都返回同一份完整列表。固定选择第一个候选，让测试能验证客户端自己排除了谁。
    private NettyRpcClient client(InetSocketAddress... nodes) {
        return new NettyRpcClient(name -> List.of(nodes), SerializerType.JDK, (candidates, request) -> {
            InetSocketAddress chosen = candidates.get(0);
            choices.add(chosen);
            return chosen;
        }, transport);
    }

    private UserService proxy(InetSocketAddress... nodes) {
        return new ClientProxy(client(nodes)).getProxy(UserService.class);
    }

    public static class BackupUsers extends UserServiceImpl {
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger writes = new AtomicInteger();

        @Override
        public User getUserByUserId(Integer id) {
            reads.incrementAndGet();
            return User.builder().id(id).userName("backup-" + id).build();
        }

        @Override
        public Integer insertUserId(User user) {
            return writes.incrementAndGet();
        }
    }

    @Test
    void idempotentReadSwitchesNodeAndEventuallySkipsOpenCircuit() throws Exception {
        InetSocketAddress a = droppingNode();
        BackupUsers users = new BackupUsers();
        try (LocalRpcServer b = new LocalRpcServer(users, () -> true)) {
            UserService api = proxy(a, b.address);
            for (int id = 1; id <= 4; id++) {
                assertEquals("backup-" + id, api.getUserByUserId(id).getUserName());
            }
            // 同一个客户端，A 连续三次通信失败。第 4 次调用应该直接选 B。
            assertEquals(List.of(a, b.address, a, b.address, a, b.address, b.address), choices);
            assertEquals(3, droppedIds.size());
            assertEquals(4, users.reads.get());
        }
    }

    @Test
    void nonIdempotentInsertIsNotReplayed() throws Exception {
        InetSocketAddress a = droppingNode();
        BackupUsers users = new BackupUsers();
        try (LocalRpcServer b = new LocalRpcServer(users, () -> true)) {
            UserService api = proxy(a, b.address);
            RuntimeException failure = assertThrows(RuntimeException.class,
                    () -> api.insertUserId(User.builder().userName("mitu").build()));
            assertTrue(failure.getMessage().contains("连接已关闭"), failure::getMessage);
            assertEquals(1, droppedIds.size());
            assertEquals(List.of(a), choices);
            assertEquals(0, users.writes.get(), "未收到响应不能证明第一次写入没有执行");
        }
    }

    @Test
    void retriesStopAfterThreeDistinctAttempts() throws Exception {
        InetSocketAddress a = droppingNode();
        InetSocketAddress b = droppingNode();
        InetSocketAddress c = droppingNode();
        BackupUsers users = new BackupUsers();
        try (LocalRpcServer d = new LocalRpcServer(users, () -> true)) {
            UserService api = proxy(a, b, c, d.address);
            RuntimeException failure = assertThrows(RuntimeException.class, () -> api.getUserByUserId(1));
            assertTrue(failure.getMessage().contains("已尝试3个实例"), failure::getMessage);
            assertEquals(List.of(a, b, c), choices);
            assertEquals(3, droppedIds.size());
            assertEquals(3L, droppedIds.stream().distinct().count(), "同一调用的各次尝试必须分配新 ID");
            assertEquals(0, users.reads.get(), "超过重试上限，不能请求第 4 个节点");
        }
    }

    public static class FailingUsers extends UserServiceImpl {
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public User getUserByUserId(Integer id) {
            calls.incrementAndGet();
            throw new IllegalArgumentException("模拟业务查询失败");
        }
    }

    @Test
    void rateLimitedAndBusinessErrorsNeverTriggerFailover() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        FailingUsers primary = new FailingUsers();
        BackupUsers backup = new BackupUsers();
        // 前四次返回 429，之后放行一次，由真实业务异常触发 500。
        try (LocalRpcServer a = new LocalRpcServer(primary, () -> checks.incrementAndGet() > 4);
             LocalRpcServer b = new LocalRpcServer(backup, () -> true)) {
            NettyRpcClient client = client(a.address, b.address);
            for (int i = 0; i < 4; i++) {
                assertEquals(429, client.sendRequest(query(i), true).getCode());
            }
            assertEquals(0, primary.calls.get());
            assertEquals(500, client.sendRequest(query(5), true).getCode());
            assertEquals(1, primary.calls.get());
            assertEquals(List.of(a.address, a.address, a.address, a.address, a.address), choices);
            assertEquals(5, checks.get(), "429 不应把 A 熔断");
            assertEquals(0, backup.reads.get());
        }
    }

    @AfterEach
    void close() {
        transport.close();
        for (Channel listener : listeners) {
            listener.close().awaitUninterruptibly(2, SECONDS);
        }
        io.shutdownGracefully(0, 2, SECONDS).awaitUninterruptibly(3, SECONDS);
    }
}
