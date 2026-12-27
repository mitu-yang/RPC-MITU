package com.mitu.rpc.server.netty;

import com.mitu.rpc.common.codec.RpcDecoder;
import com.mitu.rpc.common.codec.RpcEncoder;
import com.mitu.rpc.server.ServiceProvider;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

import java.util.concurrent.Executor;

import com.mitu.rpc.common.protocol.HeartbeatConfig;

import io.netty.handler.timeout.IdleStateHandler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import com.mitu.rpc.server.ratelimit.RateLimiter;
public class NettyServerInitializer extends ChannelInitializer<SocketChannel> {

    // 本地服务注册表
    private final ServiceProvider serviceProvider;
    // 共享业务线程池
    private final ExecutorService businessPool;
    // 所有连接共享的限流器
    private final RateLimiter rateLimiter;

    private final DrainTracker tracker;

    // 通过构造方法接收服务注册表和业务线程池
    public NettyServerInitializer(
            ServiceProvider serviceProvider,
            ExecutorService businessPool,
            DrainTracker tracker,
            RateLimiter rateLimiter
    ) {

        this.serviceProvider = serviceProvider;
        this.businessPool = businessPool;
        this.tracker = tracker;
        this.rateLimiter = rateLimiter;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        // 将新建立的客户端连接加入统一管理
        tracker.clients().add(ch);

        ChannelPipeline pipeline = ch.pipeline();

        // 1. 入站解码器：收到的 ByteBuf -> 反序列化成 RpcRequest
        pipeline.addLast(new RpcDecoder());

        // 2. 服务端读空闲检测
        pipeline.addLast(
                new IdleStateHandler(
                        HeartbeatConfig.SERVER_READER_IDLE_SECONDS,
                        0,
                        0,
                        TimeUnit.SECONDS
                )
        );

        // 2. 出站编码器：RpcResponse -> 序列化成 ByteBuf 再发出去
        pipeline.addLast(new RpcEncoder());
        // 3. 业务处理器：拿 RpcRequest 反射调用服务，写回 RpcResponse
        //    每个连接 new 一个新的 handler（里面持有共享的 serviceProvider）
        // // 将业务线程池传递给Handler
        pipeline.addLast(
                new NettyServerHandler(
                        serviceProvider,
                        businessPool,
                        tracker,
                        rateLimiter
                )
        );
    }
}
