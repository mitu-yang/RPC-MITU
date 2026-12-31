package com.mitu.rpc.server.netty;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.server.ServiceProvider;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;

import com.mitu.rpc.common.serializer.Serializer;
import com.mitu.rpc.common.serializer.SerializerFactory;

import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;

import com.mitu.rpc.server.ratelimit.RateLimiter;

//- channelRead0()：Netty 自动调用，负责接收请求
//- getResponse()：我们自己调用，负责执行业务
//- exceptionCaught()：Netty 自动调用，负责处理 Pipeline 异常。

@Slf4j
public class NettyServerHandler extends SimpleChannelInboundHandler<RpcMessage> {

    // 服务提供者：根据接口名称获取已经注册的服务对象
    private final ServiceProvider serviceProvider;

    // 用于提交业务任务的线程池
    private final ExecutorService businessPool;

    private final DrainTracker tracker;
    // 服务端共享限流器
    private final RateLimiter rateLimiter;

    public NettyServerHandler(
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
    protected void channelRead0(
            ChannelHandlerContext ctx,
            RpcMessage message) {

        // 收到客户端心跳请求
        if (message.getMessageType() == MessageType.HEARTBEAT_REQUEST) {
            log.debug("服务端收到心跳PING，ChannelId={}", ctx.channel().id());
            // 创建心跳响应
            RpcMessage heartbeatResponse = RpcMessage.heartbeatResponse();
            // 通过原来的连接直接返回
            ctx.writeAndFlush(heartbeatResponse)
                    .addListener(future -> {
                        if (!future.isSuccess()) {
                            log.warn("服务端心跳响应发送失败", future.cause());
                            ctx.close();
                        }
                    });
            // 心跳处理完成，不继续执行业务逻辑
            return;
        }

        // 2. 校验消息类型
        if (message.getMessageType()
                != MessageType.REQUEST) {
            log.warn("服务端收到错误的消息类型");
            ctx.close();
            return;
        }

        // 3. 从协议消息中取出RpcRequest
        RpcRequest request = (RpcRequest) message.getData();

        // 服务端已经进入停机阶段，不再接收新的业务请求
        if (businessPool.isShutdown()) {
            log.warn("服务正在下线，拒绝新请求，requestId={}", message.getRequestId());
            RpcResponse response = RpcResponse.draining();
            ctx.writeAndFlush(buildResponse(message, response));
            return;
        }

        // 尝试从令牌桶获取一个令牌
        if (!rateLimiter.tryAcquire()) {
            log.debug(
                    "请求触发限流，服务={}，方法={}，请求ID={}",
                    request.getInterfaceName(),
                    request.getMethodName(),
                    message.getRequestId()
            );
            // 创建限流响应
            RpcResponse response = RpcResponse.rateLimited();
            // 将限流响应包装成协议消息
            RpcMessage responseMessage = buildResponse(message, response);
            // 使用当前连接直接返回限流结果
            ctx.writeAndFlush(responseMessage);
            // 不再提交业务线程池
            return;
        }

        // 4. 取得客户端使用的序列化器
        Serializer serializer =
                SerializerFactory.getSerializer(
                        message.getSerializerType()
                );
        if (log.isDebugEnabled()) {
            log.debug("收到RPC请求，方法={}，请求ID={}", request.getMethodName(), message.getRequestId());
        }
        try {
            // 5. 提交给独立业务线程池
            businessPool.execute(() -> {
                if (log.isDebugEnabled()) {
                    log.debug("开始执行业务，方法={}，请求ID={}", request.getMethodName(), message.getRequestId());
                }

                // 1. 反射执行业务
                RpcResponse response = getResponse(request, serializer);

                // 2. 构建协议响应
                RpcMessage responseMessage = buildResponse(message, response);

                // 3. 异步发送业务响应
                ChannelFuture writeFuture = ctx.writeAndFlush(responseMessage);

                // 4. 监听响应写出失败
                writeFuture.addListener(future -> {
                    if (!future.isSuccess()) {
                        log.warn(
                                "业务响应写出失败，requestId={}",
                                message.getRequestId(),
                                future.cause()
                        );
                    }
                });

                // 5. 追踪本次写操作
                tracker.track(writeFuture);
            });

            //线程池的拒绝策略
        } catch (RejectedExecutionException e) {
            RpcResponse response;
            if (businessPool.isShutdown()) {
                // 服务端正在下线
                response = RpcResponse.draining();
            } else {
                // 线程池与队列已经满了
                response = RpcResponse.fail("服务端繁忙，请稍后再试");
            }
            ctx.writeAndFlush(buildResponse(message, response));
        }
    }

    /**
     * 根据请求内容，通过反射调用对应的服务方法
     */
    private RpcResponse getResponse(
            RpcRequest request,
            Serializer serializer) {

        try {
            return RpcResponse.success(serviceProvider.invoke(request, serializer));

        } catch (Exception e) {

            log.error("RPC服务调用失败：{}.{}",
                    request.getInterfaceName(),
                    request.getMethodName(),
                    e);

            return RpcResponse.fail(
                    "服务调用失败：" + e.getMessage()
            );
        }
    }
    /**
     * 连接或 Pipeline 中出现异常时回调
     */
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx,
                                Throwable cause) {

        // 记录异常日志
        log.error("服务端连接异常: {}",
                ctx.channel().remoteAddress(), cause);

        // 关闭当前异常连接，释放资源
        ctx.close();
    }


    //封装响应的方法
    private RpcMessage buildResponse(
            RpcMessage requestMessage,
            RpcResponse response) {

        return RpcMessage.builder()

                // 消息类型为响应
                .messageType(MessageType.RESPONSE)

                // 使用客户端请求时的序列化方式
                .serializerType(
                        requestMessage.getSerializerType()
                )

                // 原样返回请求ID
                .requestId(
                        requestMessage.getRequestId()
                )

                // 真正的业务响应数据
                .data(response)

                .build();
    }

    //处理服务端的空闲读事件
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {

        // 服务端长时间没有收到客户端消息
        if (evt instanceof IdleStateEvent event && event.state() == IdleState.READER_IDLE) {

            log.warn("服务端长时间未收到客户端消息，关闭连接，"
                            + "ChannelId={}，客户端地址={}",
                    ctx.channel().id().asShortText(),
                    ctx.channel().remoteAddress());

            // 只关闭当前发生读空闲的连接
            ctx.close();
            return;
        }
        super.userEventTriggered(ctx, evt);
    }




}
