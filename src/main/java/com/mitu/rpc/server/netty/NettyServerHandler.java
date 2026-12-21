package com.mitu.rpc.server.netty;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.server.ServiceProvider;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Method;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
//- channelRead0()：Netty 自动调用，负责接收请求
//- getResponse()：我们自己调用，负责执行业务
//- exceptionCaught()：Netty 自动调用，负责处理 Pipeline 异常。

@Slf4j
public class NettyServerHandler
        extends SimpleChannelInboundHandler<RpcRequest> {

    // 服务提供者：根据接口名称获取已经注册的服务对象
    private final ServiceProvider serviceProvider;

    // 用于提交业务任务的线程池
    private final Executor businessPool;

    public NettyServerHandler(
            ServiceProvider serviceProvider,
            Executor businessPool) {

        this.serviceProvider = serviceProvider;
        this.businessPool = businessPool;
    }

    /**
     * 收到客户端请求时，由 Netty 自动回调
     * 此时 request 已经经过 RpcDecoder 解码
     */
//    @Override
//    protected void channelRead0(ChannelHandlerContext ctx,
//                                RpcRequest request) {
//
//        // 1. 根据请求调用对应的服务方法，获取响应结果
//        RpcResponse response = getResponse(request);
//
//        // 2. 将响应交给 Pipeline 中的编码器
//        // 编码成字节数据后，通过当前 Channel 发送给客户端
//        ctx.writeAndFlush(response);
//    }

    // 业务执行线程池提交任务
//    businessPool.execute(new Runnable() {
//
//        @Override
//        public void run() {
//
//            RpcResponse response = getResponse(request);
//
//            ctx.writeAndFlush(response);
//        }
//    });

    @Override
    protected void channelRead0(
            ChannelHandlerContext ctx,
            RpcRequest request) {

        // 当前执行线程：Netty Worker线程
        log.info("收到RPC请求，方法：{}，当前线程：{}",
                request.getMethodName(),
                Thread.currentThread().getName());

        try {//try要写到外面，因为因为拒绝异常发生在提交任务的阶段。如果线程池拒绝了任务，里面的 run() 方法根本就不会执行。
            // Worker线程负责提交任务
            businessPool.execute(() -> {
                // 以下代码由业务线程池中的线程执行
                log.info("开始执行业务，方法：{}，当前线程：{}",
                        request.getMethodName(),
                        Thread.currentThread().getName());
                // 根据请求反射调用真正的业务方法
                RpcResponse response = getResponse(request);
                // 将响应交给Netty进行编码和发送
                ctx.writeAndFlush(response);
            });
        } catch (RejectedExecutionException e) {
            // 线程池无法接收新任务，快速返回失败响应
            log.warn("业务线程池拒绝请求，方法：{}",
                    request.getMethodName());
            RpcResponse response =
                    RpcResponse.fail("服务端繁忙，请稍后再试");
            ctx.writeAndFlush(response);
        }
    }

    /**
     * 根据请求内容，通过反射调用对应的服务方法
     */
    private RpcResponse getResponse(RpcRequest request) {

        try {
            // 1. 根据接口名称获取服务实现对象
            // serviceProvider 找不到服务时会抛 IllegalArgumentException，由下面的 catch 统一兜底
            Object service = serviceProvider.getService(
                    request.getInterfaceName());

            // 2. 根据方法名称和参数类型，获取对应的方法
            Method method = service.getClass().getMethod(
                    request.getMethodName(),
                    request.getParamTypes());

            // 3. 通过反射调用方法，传入实际参数
            Object result = method.invoke(
                    service, request.getParams());

            // 4. 将执行结果封装成成功响应
            return RpcResponse.success(result);

        } catch (Exception e) {

            // 统一兜底：服务不存在、方法不存在、业务方法抛出异常等都在这里处理
            log.error("RPC 服务调用失败：{}.{}",
                    request.getInterfaceName(),
                    request.getMethodName(), e);

            // 将异常封装成失败响应，返回给客户端
            return RpcResponse.fail("服务调用失败：" + e.getMessage());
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
}
