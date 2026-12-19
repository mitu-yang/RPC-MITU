package com.mitu.rpc.server.handler;

import com.mitu.rpc.server.ServiceProvider;

import java.net.Socket;

/**
 * v1：处理单个客户端连接的工作线程
 *
 * TODO 实现步骤：
 *  1. run() 中用 try-with-resources 打开 ObjectInputStream / ObjectOutputStream
 *  2. ObjectInputStream.readObject() 读取 RpcRequest
 *  3. 根据 request.getInterfaceName() 从 ServiceProvider 获取服务实例
 *  4. 根据 request.getMethodName() 和 request.getParamTypes() 反射获取 Method
 *  5. method.invoke(service, request.getParams()) 调用业务方法
 *  6. 成功：写回 RpcResponse.success(result)；
 *     失败：写回 RpcResponse.fail(异常信息)
 *  7. 注意：ObjectOutputStream 与 ObjectInputStream 的创建顺序必须「先 out 后 in」，
 *     且两端顺序一致，否则会互相阻塞
 *  8. finally 中关闭 socket，避免连接泄漏
 */
public class RequestHandler implements Runnable {

    private final Socket socket;
    private final ServiceProvider serviceProvider;

    public RequestHandler(Socket socket, ServiceProvider serviceProvider) {
        this.socket = socket;
        this.serviceProvider = serviceProvider;
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException("TODO: 实现 RequestHandler#run");
    }
}
