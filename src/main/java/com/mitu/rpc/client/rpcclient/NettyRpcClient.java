package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.netty.NettyClientInitializer;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * v2.1：基于 Netty 的客户端通信实现，替代 v1 的 SimpleSocketRpcClient
 *
 * 和 v1 的区别：
 *  - 不再自己 new Socket / ObjectOutputStream / ObjectInputStream
 *  - 通过 Bootstrap.connect() 建立连接，写数据用 channel.writeAndFlush(request)
 *  - 响应由 NettyClientHandler 回调，通过 Channel 上挂的 CompletableFuture 拿回来
 *
 * 和 v1 相同的地方：
 *  - 仍然实现 RpcClient 接口，所以 ClientProxy 一行都不用改
 *  - 仍然是"一次调用新建一条连接、收到响应就关闭"（连接复用/长连接放到后面版本）
 *
 * 发送流程：
 *  1. BOOTSTRAP.connect(host, port).sync() 建立连接，拿到本次连接的 Channel
 *  2. 创建 CompletableFuture 并挂到 Channel 属性上（必须在 writeAndFlush 之前挂好，否则响应先回来就取不到了）
 *  3. channel.writeAndFlush(request) 发送请求
 *  4. future.get(3, TimeUnit.SECONDS) 同步等待 NettyClientHandler 回调写入的响应
 *  5. finally 中关闭 Channel，避免连接泄漏
 *  6. 出错时不抛异常，返回 RpcResponse.fail("...")，让上层 ClientProxy 统一按 code 判断
 */
@Slf4j
public class NettyRpcClient implements RpcClient {

    // EventLoopGroup 和 Bootstrap 创建开销较大、线程安全，
    // 整个客户端共用一个即可（不要每次 new，否则每次调用都会泄漏一组线程）
    //可以将 EventLoopGroup 理解为一个专门负责网络通信的线程组，但它与普通的业务线程池不同，其中的每个 EventLoop 都负责持续处理网络事件。
    private static final EventLoopGroup GROUP = new NioEventLoopGroup();
    //Bootstrap 中文可以理解为客户端启动器、客户端引导器。相当于创建网络连接的工厂。
    //
    //它主要负责配置客户端的网络通信方式，并根据这些配置创建 Channel、建立网络连接。
    //与Socket socket = new Socket(host, port)类似。
    private static final Bootstrap BOOTSTRAP = new Bootstrap();

    static {
        // 指定线程组、Channel 类型（NIO 客户端用 NioSocketChannel）、每条连接的 Pipeline 初始化器
        BOOTSTRAP.group(GROUP)//使用哪个线程组？
                .channel(NioSocketChannel.class)//基于 Java NIO 的 TCP 客户端通道
                .handler(new NettyClientInitializer());//数据应该如何处理？
    }

    private final String host;
    private final int port;

    public NettyRpcClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    @Override
    public RpcResponse sendRequest(RpcRequest request) {
        Channel channel = null;
        try {
            // 建立连接
            ChannelFuture connectFuture = BOOTSTRAP.connect(host, port).sync();
            // 获取本次连接对应的 Channel
            channel = connectFuture.channel();
            // 准备接收响应的容器，CompletableFuture就是 Java 用来做异步编程的核心类
            CompletableFuture<RpcResponse> future = new CompletableFuture<>();
            //channel的属性表.put("rpcResponseFuture", future);
            channel.attr(NettyClientHandler.RESPONSE_FUTURE).set(future);
            // 发送请求
            channel.writeAndFlush(request);
            // 同步等待结果
            return future.get(3, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.error("NettyRpcClient sendRequest exception", e);
            return RpcResponse.fail(e.getMessage());
        } finally {
            if (channel != null) {
                channel.close();
            }
        }
    }
    /**
     * 关闭客户端线程组：Netty 的 EventLoop 线程默认不是守护线程，
     * 不关闭的话 main 方法跑完 JVM 也不会退出（测试结束记得调一次）
     */
    public static void shutdown() {
        GROUP.shutdownGracefully();
    }
}


/**
 * Channel A
 * │
 * ├── Pipeline
 * │   ├── RpcDecoder
 * │   ├── RpcEncoder
 * │   └── NettyClientHandler
 * │
 * └── 属性
 *     └── RESPONSE_FUTURE ──► CompletableFuture A（空盒子）
 */