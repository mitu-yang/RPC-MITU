package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.common.protocol.RpcMessage;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;
import com.mitu.rpc.common.protocol.RpcMessage;
@Slf4j
public class NettyClientHandler extends SimpleChannelInboundHandler<RpcMessage> {
    //SimpleChannelInboundHandler 是一个通用的 Netty 处理器基类，它为每个事件提供了默认的实现，避免我们每次都需要去实现 channelRead() 等方法。
    //这里 RpcResponse 表示服务端返回的响应数据的类型，NettyClientHandler 主要是处理这种类型的消息。
    /**
     * Channel 的属性 key：用来存取"这次请求等待结果的 future"
     * 每个 Channel 可以放多个属性，用 AttributeKey 区分
     */
    public static final AttributeKey<CompletableFuture<RpcMessage>> RESPONSE_FUTURE =
            AttributeKey.valueOf("rpcResponseFuture");

    /**
     * 收到服务端响应
     */
    // 这是 SimpleChannelInboundHandler 的核心方法，用于读取服务端返回的数据。
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RpcMessage response) {
        complete(ctx, response, null);
    }

    /**
     * 连接断开时回调：如果响应还没来，让等待方立刻失败
     * （否则 sendRequest 的 future.get() 要一直等到超时才知道失败）
     */
    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        complete(ctx, null, new IllegalStateException("连接已关闭，未收到响应"));
        super.channelInactive(ctx);
    }

    /**
     * 连接或编解码过程中出现异常
     */
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("客户端连接异常: {}", ctx.channel().remoteAddress(), cause);
        complete(ctx, null, cause);
        ctx.close();
    }

    private void complete(
            ChannelHandlerContext ctx,
            RpcMessage message,
            Throwable error) {

        // 从当前Channel获取等待结果的Future
        CompletableFuture<RpcMessage> future =
                ctx.channel()
                        .attr(RESPONSE_FUTURE)
                        .get();

        // Future不存在或者已经完成，直接返回
        if (future == null || future.isDone()) {
            return;
        }

        // 网络异常，通知等待线程
        if (error != null) {
            future.completeExceptionally(error);
        } else {
            // 正常收到消息，唤醒等待线程
            future.complete(message);
        }
    }
}
