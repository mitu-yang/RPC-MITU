package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class NettyClientHandler extends SimpleChannelInboundHandler<RpcMessage> {
    //SimpleChannelInboundHandler 是一个通用的 Netty 处理器基类，它为每个事件提供了默认的实现，避免我们每次都需要去实现 channelRead() 等方法。
    //这里 RpcResponse 表示服务端返回的响应数据的类型，NettyClientHandler 主要是处理这种类型的消息。
    /**
     * Channel 的属性 key：用来存取"这次请求等待结果的 future"
     * 每个 Channel 可以放多个属性，用 AttributeKey 区分
     */
    public static final AttributeKey<PendingRequests>
            PENDING_REQUESTS = AttributeKey.valueOf("rpcPendingRequests");

    /**
     * 收到服务端响应
     */
    // 这是 SimpleChannelInboundHandler 的核心方法，用于读取服务端返回的数据。
    @Override
    protected void channelRead0(
            ChannelHandlerContext ctx,
            RpcMessage response) {

        // 当前版本仅接收RPC响应
        if (response.getMessageType() != MessageType.RESPONSE) {
            log.warn("客户端收到错误消息类型：{}",
                    response.getMessageType());
            ctx.close();
            return;
        }
        // 1. 获取当前连接的请求等待表
        PendingRequests pendingRequests =
                ctx.channel()
                        .attr(PENDING_REQUESTS)
                        .get();
        // 2. 根据requestId完成对应的Future
        boolean success = pendingRequests.complete(response);
        // 3. 处理已经超时或不存在的请求
        if (!success) {
            log.warn("未找到等待中的请求，requestId={}", response.getRequestId());
        }
    }

    /**
     * 连接断开时回调：如果响应还没来，让等待方立刻失败
     * （否则 sendRequest 的 future.get() 要一直等到超时才知道失败）
     */
    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        log.warn("连接已断开，ChannelId={}", ctx.channel().id().asShortText());
        PendingRequests pendingRequests =
                ctx.channel()
                        .attr(PENDING_REQUESTS)
                        .get();
        if (pendingRequests != null) {
            pendingRequests.failAll(new IllegalStateException("连接已关闭，未收到RPC响应"));
        }
        super.channelInactive(ctx);
    }

    /**
     * 连接或编解码过程中出现异常
     */
    @Override
    public void exceptionCaught(
            ChannelHandlerContext ctx,
            Throwable cause) {
        log.error("客户端连接异常：{}", ctx.channel().remoteAddress(), cause);
        PendingRequests pendingRequests =
                ctx.channel()
                        .attr(PENDING_REQUESTS)
                        .get();
        if (pendingRequests != null) {pendingRequests.failAll(cause);}
        ctx.close();
    }

    //每当 NettyClientHandler 加入对应的 Pipeline 时，Netty 会调用它的 handlerAdded() 方法。
    //因此每条连接都可以初始化自己的 PendingRequests。
    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {

        ctx.channel()
                .attr(PENDING_REQUESTS)
                .setIfAbsent(new PendingRequests());
    }
}
