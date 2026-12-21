package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.message.RpcResponse;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;

/**
 * v2.1 客户端业务处理器：负责接收服务端返回的 RpcResponse
 *
 * 难点：Netty 是异步的
 *  - 你调 channel.writeAndFlush(request) 只是"把数据交出去"，不会在这里拿到响应
 *  - 响应会在未来某个时刻，由 EventLoop 线程回调 channelRead0() 送进来
 *  - 但我们的 RpcClient.sendRequest() 是同步方法，必须原地等到结果再 return
 *
 * 解决方案：在 Channel 上挂一个 CompletableFuture 作为"取货凭证"
 *  - 发请求前：sendRequest 创建 future，挂到 channel.attr(RESPONSE_FUTURE) 上，然后 future.get() 等结果
 *  - 收响应时：channelRead0 里取出 future，调用 future.complete(response) 唤醒等待方
 *  - 连接异常/断开：调用 future.completeExceptionally(...)，让等待方立刻失败，而不是死等超时
 */
@Slf4j
public class NettyClientHandler extends SimpleChannelInboundHandler<RpcResponse> {
    //SimpleChannelInboundHandler 是一个通用的 Netty 处理器基类，它为每个事件提供了默认的实现，避免我们每次都需要去实现 channelRead() 等方法。
    //这里 RpcResponse 表示服务端返回的响应数据的类型，NettyClientHandler 主要是处理这种类型的消息。
    /**
     * Channel 的属性 key：用来存取"这次请求等待结果的 future"
     * 每个 Channel 可以放多个属性，用 AttributeKey 区分
     */
    public static final AttributeKey<CompletableFuture<RpcResponse>> RESPONSE_FUTURE =
            AttributeKey.valueOf("rpcResponseFuture");

    /**
     * 收到服务端响应
     */
    // 这是 SimpleChannelInboundHandler 的核心方法，用于读取服务端返回的数据。
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RpcResponse response) {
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

    /**
     * 把结果交给等待中的 CompletableFuture
     */
    private void complete(ChannelHandlerContext ctx, RpcResponse response, Throwable error) {
        CompletableFuture<RpcResponse> future = ctx.channel().attr(RESPONSE_FUTURE).get();
        // future 为空（还没设置）或已经完成（正常收到响应后关闭连接又会触发 channelInactive）都直接跳过
        if (future == null || future.isDone()) {
            return;
        }
        if (error != null) {
            future.completeExceptionally(error);
        } else {
            future.complete(response);
        }
    }
}
