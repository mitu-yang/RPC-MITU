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

public final class ClientTransport implements AutoCloseable {

    // 所有客户端连接共享一个IO线程组
    private final EventLoopGroup group;

    // 连接管理器
    private final ChannelProvider channels;

    // 默认每个地址一条连接
    public ClientTransport() {
        this(1);
    }

    // 支持自定义每个地址的连接数量
    public ClientTransport(int connectionsPerAddress) {

        if (connectionsPerAddress < 1) {

            throw new IllegalArgumentException(
                    "每个地址的连接数至少为1"
            );
        }

        // 只创建一次IO线程组
        group = new NioEventLoopGroup();

        // 所有连接共用这个启动器
        Bootstrap bootstrap = new Bootstrap()

                .group(group)

                .channel(NioSocketChannel.class)

                .option(
                        ChannelOption.CONNECT_TIMEOUT_MILLIS,
                        1000
                )

                .handler(new NettyClientInitializer());

        // 创建指定容量的连接管理器
        channels = new ChannelProvider(
                bootstrap,
                connectionsPerAddress
        );
    }

    public Channel getChannel(
            InetSocketAddress address,
            RpcDeadline deadline
    ) throws InterruptedException {

        return channels.getChannel(
                address,
                deadline
        );
    }

    @Override
    public void close() {

        // 关闭所有地址下面的所有连接
        channels.closeAll();

        // 最后关闭共享的IO线程组
        group.shutdownGracefully(
                0,
                2,
                TimeUnit.SECONDS
        ).awaitUninterruptibly(
                3,
                TimeUnit.SECONDS
        );
    }
}