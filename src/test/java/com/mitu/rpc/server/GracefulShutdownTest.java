package com.mitu.rpc.server;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.support.LocalRpcServer;
import io.netty.channel.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;

import static com.mitu.rpc.support.LocalRpcServer.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

public class GracefulShutdownTest {
    public static class BlockingUsers extends UserServiceImpl {
        final CountDownLatch running = new CountDownLatch(3);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(3);
        final Set<Integer> entered = ConcurrentHashMap.newKeySet();
        final Set<Integer> cancelled = ConcurrentHashMap.newKeySet();

        @Override
        public User getUserByUserId(Integer id) {
            entered.add(id);
            running.countDown();
            try {
                if (!release.await(12, SECONDS)) {
                    throw new IllegalStateException("测试没有放行业务");
                }
            } catch (InterruptedException e) {
                cancelled.add(id);
                interrupted.countDown();
                Thread.currentThread().interrupt();
                throw new IllegalStateException("业务收到停机中断", e);
            }
            return User.builder().id(id).build();
        }
    }

    private final BlockingUsers users = new BlockingUsers();
    private final CountDownLatch fourReceived = new CountDownLatch(4);
    private final ClientTransport transport = new ClientTransport();
    // 4 个客户端调用线程，留第 5 个线程独立执行 stop，避免和客户端互相等待。
    private final ExecutorService tasks = Executors.newFixedThreadPool(5);
    private final List<Future<RpcResponse>> calls = new ArrayList<>();
    private LocalRpcServer server;
    private NettyRpcClient client;
    private Channel channel;

    @BeforeEach
    void startWithThreeRunningAndOneQueued() throws Exception {
        server = new LocalRpcServer(users, () -> {
            fourReceived.countDown();
            return true;
        });
        client = server.client(transport);
        channel = transport.getChannel(server.address, new RpcDeadline(2000));
        for (int id = 1; id <= 3; id++) {
            int userId = id;
            calls.add(tasks.submit(() -> client.sendRequest(query(userId))));
        }
        assertTrue(users.running.await(2, SECONDS), "三个核心线程应该全部在执行业务");
        calls.add(tasks.submit(() -> client.sendRequest(query(4))));
        assertTrue(fourReceived.await(2, SECONDS));
        // 限流检查发生在提交前。同一连接随后收到 PONG，确保 Worker 已处理完第四次提交。
        ping(channel);
        assertEquals(Set.of(1, 2, 3), users.entered);
        assertEquals(4, channel.attr(NettyClientHandler.PENDING_REQUESTS).get().size());
    }

    @Test
    void drainsAcceptedWorkRejectsNewRequestsAndStopsOnlyOnce() throws Exception {
        Future<?> stopping = tasks.submit(server::close);
        server.awaitDeregistration();
        assertFalse(stopping.isDone(), "有未完成的业务时应继续等待");

        // 客户端仍然知道旧地址。已有 TCP 连接上的新业务必须得到 503。
        RpcResponse rejected = client.sendRequest(query(5));
        assertEquals(503, rejected.getCode());
        assertEquals("服务正在下线", rejected.getMessage());
        assertSame(channel, transport.getChannel(server.address, new RpcDeadline(1000)));
        assertEquals(Set.of(1, 2, 3), users.entered);

        users.release.countDown();
        for (int i = 0; i < calls.size(); i++) {
            RpcResponse result = calls.get(i).get(3, SECONDS);
            assertEquals(200, result.getCode(), result::getMessage);
            assertEquals(i + 1, ((User) result.getData()).getId());
        }
        stopping.get(5, SECONDS);
        assertEquals(Set.of(1, 2, 3, 4), users.entered, "队列中的第 4 个请求也应完成");
        assertTrue(users.cancelled.isEmpty());
        assertTrue(channel.closeFuture().await(2, SECONDS));
        server.close();
        assertEquals(1, server.deregistrations(), "重复 stop 不能重复注销服务");
        try (ServerSocket rebound = new ServerSocket()) {
            rebound.bind(server.address);
            assertTrue(rebound.isBound(), "停机后应可重新绑定原端口");
        }
    }

    @Test
    void gracePeriodExpiresInterruptsWorkersAndDiscardsQueuedTask() throws Exception {
        // 不打开 release，让客户端 3 秒响应超时和服务端 5 秒停机等待分别生效。
        Future<?> stopping = tasks.submit(server::close);
        server.awaitDeregistration();
        for (Future<RpcResponse> call : calls) {
            RpcResponse response = call.get(7, SECONDS);
            assertEquals(500, response.getCode());
            assertTrue(response.getMessage().contains("等待RPC响应超时"), response::getMessage);
        }
        assertFalse(stopping.isDone(), "客户端超时后服务端仍有未完成业务");
        assertEquals(0, channel.attr(NettyClientHandler.PENDING_REQUESTS).get().size());
        assertTrue(users.interrupted.await(5, SECONDS), "shutdownNow 应中断正在等待的业务");
        stopping.get(6, SECONDS);
        assertEquals(Set.of(1, 2, 3), users.cancelled);
        assertEquals(Set.of(1, 2, 3), users.entered, "第 4 个排队任务不应执行");
        assertTrue(channel.closeFuture().await(2, SECONDS));
        assertEquals(1, server.deregistrations());
    }

    @AfterEach
    void cleanUp() {
        users.release.countDown();
        if (server != null) {
            server.close();
        }
        transport.close();
        tasks.shutdownNow();
    }
}
