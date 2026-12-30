package com.mitu.rpc.server;

import com.mitu.rpc.common.serializer.SerializerFactory;
import com.mitu.rpc.server.netty.DrainTracker;
import com.mitu.rpc.server.netty.NettyServerInitializer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import lombok.extern.slf4j.Slf4j;

//V2.2引入独立的业务线程池，使用有界队列和AbortPolicy
import java.util.ArrayList;
import java.util.List;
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

    // 当前服务端使用的业务线程池配置
    private final BusinessPoolConfig businessPoolConfig;

    // Boss 线程组：负责监听端口、接收客户端连接
    private EventLoopGroup bossGroup;

    // Worker 线程组：负责已建立连接的数据读写
    private EventLoopGroup workerGroup;

    // 服务端监听通道，用于监听端口、接收连接，它不是每个客户端对应的 Channel，而是服务端专门用于监听新连接的 Channel。
    private Channel serverChannel;

    // 独立的业务线程池，所有客户端连接共享
    private ThreadPoolExecutor businessPool;

    // 保存当前服务端所有服务实例对应的注销操作
    private final List<AutoCloseable> registrations = new ArrayList<>();

    // 当前服务端所有连接共享的停机管理对象
    private final DrainTracker tracker = new DrainTracker();

    // 当前服务端实例是否已经进入停机流程
    private boolean stopped;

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



    // 3. 支持自定义限流策略，使用默认业务线程池配置
    public NettyRpcServer(
            ServiceProvider serviceProvider,
            ServiceRegistry serviceRegistry,
            String host,
            RateLimiter rateLimiter
    ) {

        this(
                serviceProvider,
                serviceRegistry,
                host,
                rateLimiter,
                BusinessPoolConfig.defaults()
        );
    }

    // 4. 支持自定义限流策略和业务线程池配置
    public NettyRpcServer(
            ServiceProvider serviceProvider,
            ServiceRegistry serviceRegistry,
            String host,
            RateLimiter rateLimiter,
            BusinessPoolConfig businessPoolConfig
    ) {

        this.serviceProvider = serviceProvider;

        this.serviceRegistry = serviceRegistry;

        this.host = host;

        this.rateLimiter = Objects.requireNonNull(
                rateLimiter,
                "限流器不能为空"
        );

        this.businessPoolConfig = Objects.requireNonNull(
                businessPoolConfig,
                "业务线程池配置不能为空"
        );
    }

    @Override
    public void start(int port) {
        try {
            // 1. 创建资源、绑定端口、注册服务
            if (!bindAndRegister(port)) {
                return;
            }
            log.info("RPC服务端启动成功，端口={}", port);
            // 2. 在锁外等待监听Channel关闭
            serverChannel.closeFuture().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("服务端启动线程被中断", e);

        } catch (Exception e) {
            log.error("RPC服务端启动异常", e);
        } finally {
            // 正常退出或者启动失败，都执行资源清理
            stop();
        }
    }

    private synchronized boolean bindAndRegister(int port) throws Exception {

        // 已经进入停机流程，禁止继续启动
        if (stopped) {
            return false;
        }
        // 提前加载并检查SPI序列化器
        log.info(
                "当前服务端支持的序列化器编号：{}",
                SerializerFactory.supportedTypes()
        );

        // 1. 创建Netty线程组
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        // 2. 创建业务线程池
        businessPool = new ThreadPoolExecutor(
                // 核心线程数
                businessPoolConfig.coreThreads(),
                // 最大线程数
                businessPoolConfig.maxThreads(),
                // 非核心线程空闲存活时间
                60L,
                TimeUnit.SECONDS,
                // 有界阻塞队列
                new ArrayBlockingQueue<>(businessPoolConfig.queueCapacity()),
                // 线程池满载时抛出异常
                new ThreadPoolExecutor.AbortPolicy()
        );
        log.info(
                "业务线程池创建成功，核心线程数={}，最大线程数={}，队列容量={}",
                businessPool.getCorePoolSize(),
                businessPool.getMaximumPoolSize(),
                businessPoolConfig.queueCapacity()
        );
        // 3. 创建启动器
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new NettyServerInitializer(
                                serviceProvider,
                                businessPool,
                                tracker,
                                rateLimiter
                        )
                );

        // 4. 绑定端口
        ChannelFuture future = bootstrap.bind(port);
        serverChannel = future.channel();
        future.sync();
        // 5. 注册服务
        if (serviceRegistry != null) {
            InetSocketAddress localAddress = (InetSocketAddress) serverChannel.localAddress();
            InetSocketAddress serviceAddress = new InetSocketAddress(host,localAddress.getPort());

            for (String serviceName : serviceProvider.getServiceNames()) {
                AutoCloseable registration = serviceRegistry.register(serviceName, serviceAddress);
                registrations.add(registration);//保存注销操作
            }
        }
        return true;
    }

    @Override
    public synchronized void stop() {
        // 1. 保证停机只执行一次
        if (stopped) {return;}
        stopped = true;
        log.info("RPC服务端开始优雅停机");
        // 2. 停止接收新的业务任务
        if (businessPool != null) {
            businessPool.shutdown();
        }

        // 3. 关闭监听Channel
        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }

        // 4. 注销当前服务端注册的所有服务
        for (AutoCloseable registration : registrations) {
            try {
                registration.close();
            } catch (Exception e) {
                log.warn("注销服务实例失败", e);
            }
        }
        registrations.clear();

        try {
            if (businessPool != null) {
                // 5. 等待已经接收的业务任务执行完成
                boolean finished = businessPool.awaitTermination(5, TimeUnit.SECONDS);
                if (!finished) {
                    //1. 尝试停止所有正在执行任务的线程（通过中断线程）。
                    //2. 将阻塞队列中尚未执行的任务移除。
                    //3. 返回这些尚未执行的任务。
                    List<Runnable> remainingTasks = businessPool.shutdownNow();
                    log.warn(
                            "业务线程池停机超时，放弃排队任务数量={}",
                            remainingTasks.size()
                    );

                } else {
                    // 6. 等待已经提交给Netty的响应写出
                    if (!tracker.awaitWrites()) {
                        log.warn("部分业务响应未能及时写出");
                    }
                }
            }

        } catch (InterruptedException e) {

            if (businessPool != null) {
                businessPool.shutdownNow();
            }

            Thread.currentThread().interrupt();

            log.warn("服务端停机等待被中断", e);

        } finally {

            // 7. 关闭所有已经建立的客户端连接
            tracker.clients().close().awaitUninterruptibly(1, TimeUnit.SECONDS);

            // 8. 关闭Boss线程组
            if (bossGroup != null) {
                bossGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly(2, TimeUnit.SECONDS);
            }

            // 9. 关闭Worker线程组
            if (workerGroup != null) {
                workerGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly(2, TimeUnit.SECONDS);
            }
            log.info("RPC服务端停机流程结束");
        }
    }


    /**
     * 供Spring容器使用的启动方法
     * 完成端口绑定和服务注册后返回
     */
    public void startServing(int port) throws Exception {
        boolean ready = false;
        try {
            // 启动Netty并注册服务
            ready = bindAndRegister(port);
            if (!ready) {
                throw new IllegalStateException("服务端已经停止");
            }
        } finally {
            // 初始化失败时主动释放已经创建的资源
            if (!ready) {
                stop();
            }
        }
    }
}
