package com.mitu.rpc.client.netty;

import com.mitu.rpc.client.exception.RpcTransportException;
import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

import com.mitu.rpc.common.protocol.HeartbeatConfig;

import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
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

    // 当前连接连续发生读空闲事件的次数
    private int readerIdleCount = 0;

    /**
     * 收到服务端响应
     */
    // 这是 SimpleChannelInboundHandler 的核心方法，用于读取服务端返回的数据。
    @Override
    protected void channelRead0(
            ChannelHandlerContext ctx,
            RpcMessage response) {

        // 1. 收到心跳响应
        if (response.getMessageType()
                == MessageType.HEARTBEAT_RESPONSE) {
            // 收到有效心跳，清零连续空闲次数
            readerIdleCount = 0;
            log.info("收到服务端心跳PONG，ChannelId={}",
                    ctx.channel().id().asShortText());
            // 心跳不需要匹配业务Future
            return;
        }

        // 2. 校验普通RPC响应类型
        //- 服务端协议实现错误。
        //- 编解码器解析错误。
        //- 客户端和服务端协议版本不一致。
        //- 网络连接上的消息处理出现异常。
        //说明当前tcp连接已经不太适合继续使用了
        if (response.getMessageType() != MessageType.RESPONSE) {
            IllegalStateException error = new IllegalStateException(
                    "客户端收到错误消息类型：" + response.getMessageType()
            );
            PendingRequests pendingRequests = ctx.channel().attr(PENDING_REQUESTS).get();

            if (pendingRequests != null) {pendingRequests.failAll(error);}
            log.warn("客户端收到错误消息类型：{}", response.getMessageType());
            ctx.close();
            return;
        }

        // 3. 普通RPC响应也说明连接正常
        readerIdleCount = 0;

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
            pendingRequests.failAll(new RpcTransportException("连接已关闭，未收到RPC响应"));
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

    @Override
    public void userEventTriggered(
            ChannelHandlerContext ctx,
            Object evt) throws Exception {

        // 判断是否为读空闲事件
        if (evt instanceof IdleStateEvent event
                && event.state() == IdleState.READER_IDLE) {

            // 连续读空闲次数增加
            readerIdleCount++;
            log.info("客户端读空闲，ChannelId={}，连续次数={}", ctx.channel().id().asShortText(), readerIdleCount);

            // 达到连续空闲次数阈值，主动关闭当前连接
            if (readerIdleCount >=
                    HeartbeatConfig.MAX_READER_IDLE_COUNT) {

                log.warn("长时间未收到服务端消息，关闭连接：{}",
                        ctx.channel().remoteAddress());

                ctx.close();

                return;
            }

            // 创建心跳请求
            RpcMessage heartbeat =
                    RpcMessage.heartbeatRequest();

            log.info("客户端发送心跳PING，ChannelId={}",
                    ctx.channel().id().asShortText());

            // 使用当前连接发送心跳
            //writeAndFlush() 返回一个 ChannelFuture，用来表示这次发送操作的结果。
            ctx.writeAndFlush(heartbeat).addListener(future -> {
                        if (!future.isSuccess()) {
                            log.warn("心跳发送失败，关闭连接", future.cause());
                            ctx.close();
                        }
                    });
            return;
        }
        // 其他事件继续交给后续Handler
        super.userEventTriggered(ctx, evt);
    }
}
