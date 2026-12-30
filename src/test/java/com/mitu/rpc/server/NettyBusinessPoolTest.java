package com.mitu.rpc.server;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.loadbalance.impl.RoundRobinLoadBalance;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.serializer.SerializerType;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 验证服务端业务线程池过载行为：
 * 核心 3、最大 5、队列 10 → 同时来 15 个请求刚好装满，第 16 个会被拒绝并返回「服务端繁忙」
 */
public class NettyBusinessPoolTest {

    // 会卡住的服务实现：用来制造「5 个正在运行、10 个排队」的场景
    public static class BlockingUserService extends UserServiceImpl {
//        java.util.concurrent 下的一个并发同步工具类，可以理解成“倒计时门闩”：创建时给一个初始数字，两个核心方法：
//
//        方法	作用
//        countDown()	把计数减 1（任何线程都能调）
//        await() / await(超时)	阻塞等待，直到计数变成 0 才放行；带超时的话到点还没归零也返回
        final CountDownLatch fiveRunning = new CountDownLatch(5); // 5 个业务任务都已进入
        final CountDownLatch release = new CountDownLatch(1);     // 放行开关
        final Set<String> threadNames = ConcurrentHashMap.newKeySet();

        @Override
        public User getUserByUserId(Integer id) {
            // 记录是哪个线程在执行真正的业务方法
            threadNames.add(Thread.currentThread().getName());
            fiveRunning.countDown();
            try {
                if (!release.await(8, SECONDS)) {
                    throw new IllegalStateException("测试没有按时放行业务");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待放行时被中断", e);
            }
            return super.getUserByUserId(id);
        }
    }

    @Test
    void testPoolOverload() throws Exception {
        BlockingUserService service = new BlockingUserService();

        // 1. 直接准备测试数据，保证第一批查询到来前业务池还没有创建任何线程。
        Integer id = service.insertUserId(User.builder().userName("mitu").gender(true).build());
        ServiceProvider provider = new ServiceProvider();
        provider.register(UserService.class, service);
        // 用本地回调记录系统分配的端口，不依赖外部 ZooKeeper。
        CompletableFuture<InetSocketAddress> registered = new CompletableFuture<>();
        NettyRpcServer server = new NettyRpcServer(provider, (name, address) -> {
            registered.complete(address);
            return () -> {};
        }, "127.0.0.1");

        //这是模拟 15 个同时调用接口的客户端。创建一个固定 15 条线程的线程池，池子里的线程可以重复使用。
        ExecutorService callers = Executors.newFixedThreadPool(15);

        try (ClientTransport transport = new ClientTransport()) {
            // 2. 绑定端口、注册服务完成后 startServing 才返回，不用 sleep 猜启动时间。
            server.startServing(0);
            InetSocketAddress address = registered.get(1, SECONDS);
            NettyRpcClient client = new NettyRpcClient(
                    name -> List.of(address), SerializerType.JDK, new RoundRobinLoadBalance(), transport);
            UserService api = new ClientProxy(client).getProxy(UserService.class);

            // 3. 15 个线程同时查询：5 个进入业务方法阻塞，10 个进入队列
            //Future<User>列表里每个元素都是“未来会产出一个 User 的异步结果”
            List<Future<User>> futures = new ArrayList<>();
            for (int i = 0; i < 15; i++) {
                //submit 提交后立刻返回 Future，存进列表，先不管结果
                futures.add(callers.submit(() -> api.getUserByUserId(id)));
            }
            //3 秒到了还没数到 0 → false → 测试在这里失败，提示「应有 5 个业务任务并行执行」
            assertTrue(service.fiveRunning.await(3, SECONDS), "应有 5 个业务任务并行执行");
            // 前三个任务一直阻塞。只有 10 个队列位置都满了，才会创建第 4、5 个线程。
            assertTrue(futures.stream().noneMatch(Future::isDone), "前 15 个请求都应在等待");

            // 4. 确认执行业务的是业务线程池线程（pool-x-thread-y），不是 Netty Worker 线程
            System.out.println("正在执行业务的线程：" + service.threadNames);
            assertEquals(5, service.threadNames.size());
            assertTrue(service.threadNames.stream().allMatch(n -> n.startsWith("pool-")));

            // 5. 第 16 个请求：5 运行 + 10 排队已满，AbortPolicy 拒绝 → 立即返回繁忙
            RuntimeException ex = assertThrows(RuntimeException.class,
                    () -> api.getUserByUserId(id));
            System.out.println("第 16 个请求被拒绝：" + ex.getMessage());
            assertEquals("服务端繁忙，请稍后再试", ex.getMessage());

            // 6. 放行：前 15 个请求应全部成功返回
            service.release.countDown();
            for (Future<User> f : futures) {
                assertEquals(id, f.get(5, SECONDS).getId());
            }
            // 7. 队列清空后恢复正常调用
            assertEquals("mitu", api.getUserByUserId(id).getUserName());
            System.out.println("验证通过：5 并发执行 + 10 排队，第 16 个被拒绝，放行后恢复");
        } finally {
            service.release.countDown(); // 防止断言失败时业务线程卡住
            callers.shutdownNow();
            server.stop();               // 关闭监听端口、业务线程池、EventLoop
        }
    }
}
