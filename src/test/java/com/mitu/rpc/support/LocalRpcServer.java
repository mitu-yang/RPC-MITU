package com.mitu.rpc.support;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.loadbalance.impl.RoundRobinLoadBalance;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import com.mitu.rpc.common.serializer.SerializerType;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.server.NettyRpcServer;
import com.mitu.rpc.server.ServiceProvider;
import com.mitu.rpc.server.ratelimit.RateLimiter;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 测试专用。用本地注册回调记录动态端口和注销事件，网络和业务处理仍走项目代码。 */
public final class LocalRpcServer implements AutoCloseable {
    private final NettyRpcServer server;
    private final CountDownLatch deregistered = new CountDownLatch(1);
    private final AtomicInteger closeCount = new AtomicInteger();
    public final InetSocketAddress address;

    public LocalRpcServer(UserService users, RateLimiter limiter) throws Exception {
        ServiceProvider services = new ServiceProvider();
        services.register(UserService.class, users);
        CompletableFuture<InetSocketAddress> bound = new CompletableFuture<>();
        server = new NettyRpcServer(services, (name, endpoint) -> {
            bound.complete(endpoint);
            return () -> {
                closeCount.incrementAndGet();
                deregistered.countDown();
            };
        }, "127.0.0.1", limiter);
        server.startServing(0);
        // startServing 同步完成注册。如果注册逻辑回归，直接失败，避免无限等待。
        address = bound.getNow(null);
        if (address == null) {
            server.stop();
            throw new IllegalStateException("服务启动后没有注册地址");
        }
    }

    public NettyRpcClient client(ClientTransport transport) {
        return new NettyRpcClient(name -> List.of(address), SerializerType.JDK,
                new RoundRobinLoadBalance(), transport);
    }

    // 需要检查响应码时用这个请求，避免动态代理把所有错误统一转换成 RuntimeException。
    public static RpcRequest query(int id) {
        return RpcRequest.builder().interfaceName(UserService.class.getName())
                .methodName("getUserByUserId").paramTypes(new Class<?>[]{Integer.class})
                .params(new Object[]{id}).build();
    }

    // 等待原连接收到真实的 PONG。观察器仍然把消息交给客户端 Handler。
    public static void ping(Channel channel) throws Exception {
        CountDownLatch pong = new CountDownLatch(1);
        ChannelInboundHandlerAdapter observer = new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object message) {
                if (message instanceof RpcMessage rpc
                        && rpc.getMessageType() == MessageType.HEARTBEAT_RESPONSE) {
                    pong.countDown();
                }
                ctx.fireChannelRead(message);
            }
        };
        String handler = channel.pipeline().context(NettyClientHandler.class).name();
        channel.pipeline().addBefore(handler, "pongObserver", observer);
        try {
            channel.writeAndFlush(RpcMessage.heartbeatRequest()).sync();
            assertTrue(pong.await(2, SECONDS), "未收到心跳响应");
        } finally {
            channel.pipeline().remove(observer);
        }
    }

    public void awaitDeregistration() throws InterruptedException {
        assertTrue(deregistered.await(2, SECONDS), "停机后未收到服务注销通知");
    }

    public int deregistrations() {
        return closeCount.get();
    }

    @Override
    public void close() {
        server.stop();
    }
}
