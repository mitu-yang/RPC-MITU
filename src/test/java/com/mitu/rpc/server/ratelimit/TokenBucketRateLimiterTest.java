package com.mitu.rpc.server.ratelimit;

import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.server.ratelimit.impl.TokenBucketRateLimiter;
import com.mitu.rpc.support.LocalRpcServer;
import io.netty.channel.Channel;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.mitu.rpc.support.LocalRpcServer.*;
import static java.util.concurrent.TimeUnit.*;
import static org.junit.jupiter.api.Assertions.*;

public class TokenBucketRateLimiterTest {
    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(1, 0));
    }

    @Test
    void refillsFractionalTokensButNeverExceedsCapacity() throws Exception {
        TokenBucketRateLimiter bucket = new TokenBucketRateLimiter(2, 5);
        assertTrue(bucket.tryAcquire());
        assertTrue(bucket.tryAcquire());
        assertFalse(bucket.tryAcquire());

        // 每 10ms 尝试一次，单次补充约 0.05 个令牌，累计足够后才能再次通过。
        long start = System.nanoTime();
        boolean acquired = false;
        while (!acquired && System.nanoTime() - start < SECONDS.toNanos(2)) {
            MILLISECONDS.sleep(10);
            acquired = bucket.tryAcquire();
        }
        assertTrue(acquired, "不足 1 的补充量应被保留");
        MILLISECONDS.sleep(700); // 理论补充 3.5 个，但容量上限只有 2
        assertTrue(bucket.tryAcquire());
        assertTrue(bucket.tryAcquire());
        assertFalse(bucket.tryAcquire());
    }

    @Test
    void concurrentBurstCannotOverspend() throws Exception {
        int callers = 20;
        CountDownLatch ready = new CountDownLatch(callers);
        CompletableFuture<TokenBucketRateLimiter> start = new CompletableFuture<>();
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            List<Future<Boolean>> tasks = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                tasks.add(pool.submit(() -> {
                    ready.countDown();
                    return start.get(5, SECONDS).tryAcquire();
                }));
            }
            assertTrue(ready.await(3, SECONDS));
            // 等线程全部就绪后才创建桶，避免启动线程的时间干扰统计。
            start.complete(new TokenBucketRateLimiter(5, 1));
            int passed = 0;
            for (Future<Boolean> task : tasks) {
                if (task.get(2, SECONDS)) {
                    passed++;
                }
            }
            assertEquals(5, passed, "20 个调用者争用 5 个令牌，不能重复消费");
        } finally {
            pool.shutdownNow();
        }
    }

    public static class CountingUsers extends UserServiceImpl {
        final AtomicInteger calls = new AtomicInteger();

        @Override
        public User getUserByUserId(Integer id) {
            calls.incrementAndGet();
            return User.builder().id(id).build();
        }
    }

    @Test
    void twoConnectionsShareOneBucketAndHeartbeatBypassesIt() throws Exception {
        CountingUsers users = new CountingUsers();
        TokenBucketRateLimiter bucket = new TokenBucketRateLimiter(1, 1);
        AtomicInteger checks = new AtomicInteger();
        try (LocalRpcServer server = new LocalRpcServer(users, () -> {
            checks.incrementAndGet();
            return bucket.tryAcquire();
        }); ClientTransport t1 = new ClientTransport(); ClientTransport t2 = new ClientTransport()) {
            NettyRpcClient first = server.client(t1);
            NettyRpcClient second = server.client(t2);
            Channel a = t1.getChannel(server.address, new RpcDeadline(2000));
            Channel b = t2.getChannel(server.address, new RpcDeadline(2000));
            assertNotEquals(a.localAddress(), b.localAddress());

            ping(a);
            assertEquals(0, checks.get(), "心跳不参与限流");
            assertEquals(200, first.sendRequest(query(1), true).getCode());
            assertEquals(429, second.sendRequest(query(2), true).getCode());
            ping(b);
            assertEquals(2, checks.get());
            assertEquals(1, users.calls.get(), "限流请求不能进入业务方法");
        }
    }
}
