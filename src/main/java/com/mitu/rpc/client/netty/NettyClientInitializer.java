package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.codec.RpcDecoder;
import com.mitu.rpc.common.codec.RpcEncoder;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

/**
 * 客户端 Pipeline 初始化器：每建立一条到服务端的连接，就调用一次 initChannel
 *
 * 装配和服端对称的流水线：
 *   发送 RpcRequest -> RpcEncoder(对象变字节) -> 网络
 *   收到字节 -> RpcDecoder(字节变 RpcResponse) -> NettyClientHandler
 */
public class NettyClientInitializer extends ChannelInitializer<SocketChannel> {
    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();
        // 1. 入站解码器：把服务端返回的字节反序列化成 RpcResponse
        pipeline.addLast(new RpcDecoder());
        // 2. 出站编码器：把客户端发出的 RpcRequest 序列化成字节
        pipeline.addLast(new RpcEncoder());
        // 3. 客户端业务处理器：收到响应后交给等待的调用方
        // 每个连接 new 一个，因为里面不保存请求级状态（状态挂在 Channel 的 attr 上）
        pipeline.addLast(new NettyClientHandler());
    }
}
