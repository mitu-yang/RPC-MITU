package com.mitu.rpc.server.netty;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.server.ServiceProvider;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Method;

/**
 * v2.1 服务端业务处理器：相当于 v1 的 RequestHandler
 *
 * 和 v1 的区别：
 *  - 不需要自己开关 Socket / 流：连接和读写都由 Netty 管理
 *  - 不需要自己开线程池：Netty 的 EventLoop 会回调 channelRead0
 *    （注意：业务方法如果很慢，会阻塞 EventLoop，后面版本可以交给业务线程池）
 *
 * 泛型 <RpcRequest> 的作用：
 *  - 告诉 SimpleChannelInboundHandler 只处理 RpcRequest 类型的消息，其他类型自动跳过
 *  - 处理完会自动释放消息占用的内存（ByteBuf），不用手动 release
 *
 * 处理流程：
 *  1. channelRead0 收到解码后的 RpcRequest，调用 getResponse 反射执行服务方法
 *  2. ctx.writeAndFlush(response) 把 RpcResponse 交给 Pipeline 中的 RpcEncoder 编码后发回客户端
 *  3. exceptionCaught 处理连接层面的异常（解码失败、连接断开等），记录日志并关闭连接
 */
@Slf4j
public class NettyServerHandler
        extends SimpleChannelInboundHandler<RpcRequest> {

    // 服务提供者：根据接口名称获取已经注册的服务对象
    private final ServiceProvider serviceProvider;

    public NettyServerHandler(ServiceProvider serviceProvider) {
        this.serviceProvider = serviceProvider;
    }

    /**
     * 收到客户端请求时，由 Netty 自动回调
     * 此时 request 已经经过 RpcDecoder 解码
     */
    @Override
    protected void channelRead0(ChannelHandlerContext ctx,
                                RpcRequest request) {

        // 1. 根据请求调用对应的服务方法，获取响应结果
        RpcResponse response = getResponse(request);

        // 2. 将响应交给 Pipeline 中的编码器
        // 编码成字节数据后，通过当前 Channel 发送给客户端
        ctx.writeAndFlush(response);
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
