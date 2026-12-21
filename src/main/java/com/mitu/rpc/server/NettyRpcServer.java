package com.mitu.rpc.server;

import com.mitu.rpc.server.netty.NettyServerInitializer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import lombok.extern.slf4j.Slf4j;

/**
 * v2.1：基于 Netty 的 RPC 服务端，实现和 v1 SimpleRpcServer 相同的 RpcServer 接口
 *
 * 和 v1 的对应关系：
 *   ServerSocket        -> ServerBootstrap + NioServerSocketChannel
 *   while(accept())     -> EventLoopGroup 自动接收连接
 *   线程池 + RequestHandler -> Pipeline 里的 NettyServerHandler
 *
 * 两个 EventLoopGroup 的分工：
 *  - bossGroup：专门负责 accept 新连接（通常 1 个线程就够）
 *  - workerGroup：负责已建立连接的读写（默认 CPU 核数 * 2 个线程）
 *
 * 启动流程：
 *  1. 创建 bossGroup（只负责 accept 新连接）和 workerGroup（负责已建立连接的读写）
 *  2. ServerBootstrap 绑定线程组、NioServerSocketChannel 和 NettyServerInitializer
 *  3. bind(port).sync() 绑定端口并同步等待启动完成
 *  4. serverChannel.closeFuture().sync() 阻塞 start() 线程，避免 start() 立刻返回
 *  5. 退出或异常时 stop() 关闭监听通道并优雅关闭两个线程组
 */
@Slf4j
public class NettyRpcServer implements RpcServer {

    // 服务提供者：负责保存和获取已经注册的服务对象
    private final ServiceProvider serviceProvider;

    // Boss 线程组：负责监听端口、接收客户端连接
    private EventLoopGroup bossGroup;

    // Worker 线程组：负责已建立连接的数据读写
    private EventLoopGroup workerGroup;

    // 服务端监听通道，用于监听端口、接收连接
    private Channel serverChannel;

    public NettyRpcServer(ServiceProvider serviceProvider) {
        this.serviceProvider = serviceProvider;
    }

    @Override
    public void start(int port) {

        // 1. 创建两个事件循环线程组
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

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
                            new NettyServerInitializer(serviceProvider));

            // 3. 绑定端口，并同步等待绑定完成
            ChannelFuture future = bootstrap.bind(port);

            // 提前保存 Channel，确保发生异常时也能够关闭
            serverChannel = future.channel();

            future.sync();

            log.info("Netty RPC 服务端启动成功，监听端口 {}", port);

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
