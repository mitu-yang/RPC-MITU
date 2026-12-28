package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.client.netty.ChannelProvider;
import com.mitu.rpc.client.netty.NettyClientInitializer;
import com.mitu.rpc.common.timeout.RpcDeadline;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

public final class ClientTransport implements AutoCloseable {//auotocloseable 关闭的时候会调用close方法
    // 客户端IO线程组
    private final EventLoopGroup group = new NioEventLoopGroup();
    // 客户端连接管理器
    private final ChannelProvider channels;
    public ClientTransport() {
        // 创建客户端启动器
        Bootstrap bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(
                        ChannelOption.CONNECT_TIMEOUT_MILLIS,
                        1000
                )
                .handler(new NettyClientInitializer());

        // 创建连接管理器
        channels = new ChannelProvider(bootstrap);
    }

    /**
     * 获取或复用TCP连接
     */
    public Channel getChannel(InetSocketAddress address, RpcDeadline deadline) throws InterruptedException {
        return channels.getChannel(address, deadline);
    }

    /**
     * 释放客户端网络资源
     */
    @Override
    public void close() {
        // 关闭所有缓存连接
        channels.closeAll();
        // 关闭客户端IO线程组
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly(3, TimeUnit.SECONDS
        );
    }
}