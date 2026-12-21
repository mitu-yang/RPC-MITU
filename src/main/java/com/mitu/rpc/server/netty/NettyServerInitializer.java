package com.mitu.rpc.server.netty;

import com.mitu.rpc.common.codec.RpcDecoder;
import com.mitu.rpc.common.codec.RpcEncoder;
import com.mitu.rpc.server.ServiceProvider;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

import java.util.concurrent.Executor;

/**
 * 服务端 Pipeline 初始化器：每来一个新连接，Netty 就调用一次 initChannel
 *
 * 可以把它理解成"给这条连接装配流水线"：
 *  收到字节 -> RpcDecoder(字节变对象) -> NettyServerHandler(业务处理) -> RpcEncoder(对象变字节) -> 发回去
 *
 * 和 v1 的区别：
 *  - v1 的 RequestHandler 既管读流、又管反射调用、又管写流
 *  - v2 把这些职责拆成 Pipeline 上一串 Handler，各管一段
 */
public class NettyServerInitializer extends ChannelInitializer<SocketChannel> {

    // 本地服务注册表
    private final ServiceProvider serviceProvider;

    // 共享业务线程池
    private final Executor businessPool;

    // 通过构造方法接收服务注册表和业务线程池
    public NettyServerInitializer(
            ServiceProvider serviceProvider,
            Executor businessPool) {

        this.serviceProvider = serviceProvider;

        // 多态赋值
        this.businessPool = businessPool;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();

        // 1. 入站解码器：收到的 ByteBuf -> 反序列化成 RpcRequest
        pipeline.addLast(new RpcDecoder());
        // 2. 出站编码器：RpcResponse -> 序列化成 ByteBuf 再发出去
        pipeline.addLast(new RpcEncoder());
        // 3. 业务处理器：拿 RpcRequest 反射调用服务，写回 RpcResponse
        //    每个连接 new 一个新的 handler（里面持有共享的 serviceProvider）
        // // 将业务线程池传递给Handler
        pipeline.addLast(
                new NettyServerHandler(
                        serviceProvider,
                        businessPool
                )
        );
    }
}
