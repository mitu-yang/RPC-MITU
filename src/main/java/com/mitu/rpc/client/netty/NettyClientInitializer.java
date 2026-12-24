package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.codec.RpcDecoder;
import com.mitu.rpc.common.codec.RpcEncoder;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoop;
import io.netty.channel.socket.SocketChannel;

import com.mitu.rpc.common.protocol.HeartbeatConfig;
import io.netty.handler.timeout.IdleStateHandler;

import java.util.concurrent.TimeUnit;
public class NettyClientInitializer extends ChannelInitializer<SocketChannel> {
    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();
        // 1. 入站解码器：把服务端返回的字节反序列化成 RpcResponse
        pipeline.addLast(new RpcDecoder());

        // 2. 检测客户端读空闲
        //IdleStateHandler 只负责检测空闲状态并产生事件，而 NettyClientHandler 负责接收这个事件并执行具体操作。
        //特别注意：一个 IO 线程（EventLoop）可以管理多个 Channel，并负责这些 Channel 的网络事件处理，包括心跳检测、触发事件和发送心跳请求。
        pipeline.addLast(
                new IdleStateHandler(
                        HeartbeatConfig.CLIENT_READER_IDLE_SECONDS,
                        0,
                        0,
                        TimeUnit.SECONDS
                )
        );

        // 2. 出站编码器：把客户端发出的 RpcRequest 序列化成字节
        pipeline.addLast(new RpcEncoder());
        // 3. 客户端业务处理器：收到响应后交给等待的调用方
        // 每个连接 new 一个，因为里面不保存请求级状态（状态挂在 Channel 的 attr 上）
        pipeline.addLast(new NettyClientHandler());
    }
}
