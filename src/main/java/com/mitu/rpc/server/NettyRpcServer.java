package com.mitu.rpc.server;

import com.mitu.rpc.server.netty.NettyServerInitializer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import lombok.extern.slf4j.Slf4j;

//V2.2引入独立的业务线程池，使用有界队列和AbortPolicy
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;


import com.mitu.rpc.common.registry.ServiceRegistry;

import java.net.InetSocketAddress;

import com.mitu.rpc.server.ratelimit.RateLimiter;

import java.util.Objects;
@Slf4j
public class NettyRpcServer implements RpcServer {

    // 服务提供者：负责保存和获取已经注册的服务对象
    private final ServiceProvider serviceProvider;

    // 远程服务注册中心
    private final ServiceRegistry serviceRegistry;

    // 对外提供服务的IP地址
    private final String host;

    // 当前服务端实例共享的限流器
    private final RateLimiter rateLimiter;

    // Boss 线程组：负责监听端口、接收客户端连接
    private EventLoopGroup bossGroup;

    // Worker 线程组：负责已建立连接的数据读写
    private EventLoopGroup workerGroup;

    // 服务端监听通道，用于监听端口、接收连接，它不是每个客户端对应的 Channel，而是服务端专门用于监听新连接的 Channel。
    private Channel serverChannel;

    // 独立的业务线程池，所有客户端连接共享
    private ThreadPoolExecutor businessPool;

    // 1. 原有直连模式，默认不限流
    public NettyRpcServer(
            ServiceProvider serviceProvider
    ) {

        this(
                serviceProvider,
                null,
                "127.0.0.1"
        );
    }


    // 2. 原有注册中心模式，默认不限流
    public NettyRpcServer(
            ServiceProvider serviceProvider,
            ServiceRegistry serviceRegistry,
            String host
    ) {

        this(
                serviceProvider,
                serviceRegistry,
                host,
                //只要接口只有一个抽象方法，就可以使用 Lambda 表达式实现它。@FunctionalInterface注解
                () -> true //() -> true 是 Java 的 Lambda 表达式，表示创建一个不需要参数、始终返回 true 的函数。
        );
    }


    // 3. 支持自定义限流策略
    public NettyRpcServer(
            ServiceProvider serviceProvider,
            ServiceRegistry serviceRegistry,
            String host,
            RateLimiter rateLimiter
    ) {

        this.serviceProvider = serviceProvider;
        this.serviceRegistry = serviceRegistry;
        this.host = host;
        this.rateLimiter = Objects.requireNonNull(
                rateLimiter,
                "限流器不能为空"
        );
    }

    @Override
    public void start(int port) {

        // 1. 创建两个事件循环线程组
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        // 创建独立的业务线程池
        businessPool = new ThreadPoolExecutor(
                3,                  // 核心线程数
                5,                              // 最大线程数
                60L,                            // 非核心线程空闲存活时间
                TimeUnit.SECONDS,               // 时间单位
                new ArrayBlockingQueue<>(10), // 有界阻塞队列
                new ThreadPoolExecutor.AbortPolicy() // 拒绝策略
        );
        //阻塞队列：
//        - offer()：队列满了，立即告诉线程池入队失败。
//        - put()：队列满了，提交任务的线程一直等待，直到队列有空位。

        try {
            // 2. 创建服务端启动器
            ServerBootstrap bootstrap = new ServerBootstrap();

            bootstrap
                    // 指定负责接收连接和处理网络读写的线程组
                    .group(bossGroup, workerGroup)
                    // 指定服务端使用 NIO TCP 监听通道
                    .channel(NioServerSocketChannel.class)
                    // 为每个新建立的客户端连接初始化 Pipeline
                    .childHandler(
                            new NettyServerInitializer(serviceProvider, businessPool,rateLimiter));

            // 3. 绑定端口，并同步等待绑定完成
            ChannelFuture future = bootstrap.bind(port);

            // 提前保存 Channel，确保发生异常时也能够关闭
            serverChannel = future.channel();
            //- future.channel()：获取服务端的监听通道，保存起来，方便后续管理和关闭。
            //- future.sync()：阻塞当前线程，等待端口绑定操作完成。
            future.sync();
            // 3. 注册服务到注册中心
            if (serviceRegistry != null) {
                // 获取实际绑定的端口
                InetSocketAddress localAddress = (InetSocketAddress) serverChannel.localAddress();//可以直接获取 Netty 实际绑定成功的端口。
                InetSocketAddress serviceAddress = new InetSocketAddress(host, localAddress.getPort());

                // 获取所有本地服务名称并逐个注册
                for (String serviceName : serviceProvider.getServiceNames()) {
                    serviceRegistry.register(serviceName, serviceAddress
                    );
                }
            }

            // 4. 阻塞当前启动线程，等待服务端监听通道关闭
            // 不会阻塞 bossGroup 和 workerGroup 中的线程
            serverChannel.closeFuture().sync();

        } catch (InterruptedException e) {

            // 恢复当前线程的中断状态
            Thread.currentThread().interrupt();

            log.error("Netty RPC 服务端线程被中断", e);

        } catch (Exception e) {

            log.error("Netty RPC 服务端运行异常", e);

        } finally {

            // 无论正常退出还是发生异常，都释放资源
            stop();
        }
    }

    @Override
    public void stop() {

        // 1. 关闭服务端监听通道，不再接收新的连接
        if (serverChannel != null) {
            serverChannel.close();
        }
//        为什么先关闭业务线程池，再关闭 Worker 线程？
//
//        因为业务线程可能还在执行：
//        ctx.writeAndFlush(response);
//        如果已经关闭了 Worker 线程组，就可能无法将结果发送回客户端。
        // 4. 优雅关闭业务线程池
        if (businessPool != null) {

            // 不再接收新任务，继续执行已经提交的任务
            businessPool.shutdown();

            try {

                // 最多等待5秒，让已提交的业务执行完成
                if (!businessPool.awaitTermination(
                        5, TimeUnit.SECONDS)) {

                    // 超过5秒，尝试中断正在执行的任务
                    businessPool.shutdownNow();
                }

            } catch (InterruptedException e) {

                businessPool.shutdownNow();

                // 恢复当前线程的中断标记
                Thread.currentThread().interrupt();
            }
        }

        // 2. 优雅关闭 Boss 线程组
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }

        // 3. 优雅关闭 Worker 线程组
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }


    }
}
