package com.mitu.rpc.server.handler;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.common.serializer.impl.JdkSerializer;
import com.mitu.rpc.server.ServiceProvider;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;

/**
 * v1：处理单个客户端连接的工作线程
 *
 * 处理流程：
 *  1. run() 用 try-with-resources 打开 ObjectInputStream / ObjectOutputStream
 *     （先 out 后 in，两端顺序一致，否则会互相阻塞）
 *  2. ObjectInputStream.readObject() 读取 RpcRequest
 *  3. ServiceProvider 按接口和方法签名查表并调用业务方法
 *  4. 成功返回 RpcResponse.success(result)，失败返回 RpcResponse.fail(异常信息)
 *  5. try-with-resources 结束时自动关闭 Socket 和流，避免连接泄漏
 */
@Slf4j
public class RequestHandler implements Runnable {
    //因为在线程池里，submit(new RequestHandler(...)) 扔进去的是一个任务对象。
    //线程池的线程只管调用这个对象的 run() 方法。
    //所以 RequestHandler 必须实现 Runnable 接口，然后把所有的处理逻辑写在 run() 方法里。
    // BIO 对象流已保留参数类型，JDK 的 convert 直接返回原值。
    private static final JdkSerializer SERIALIZER = new JdkSerializer();
    private final Socket socket;
    private final ServiceProvider serviceProvider;

    public RequestHandler(Socket socket, ServiceProvider serviceProvider) {
        this.socket = socket;
        this.serviceProvider = serviceProvider;
    }
    @Override
    public void run() {
        // try-with-resources：自动关闭 socket 和两个流，避免连接泄漏
        try (Socket s = socket;
             // 先创建 OOS 再创建 OIS，保持和客户端一致的顺序
             ObjectOutputStream out = new ObjectOutputStream(s.getOutputStream());
             ObjectInputStream in = new ObjectInputStream(s.getInputStream())) {

            // 读取客户端发来的请求对象
            RpcRequest request = (RpcRequest) in.readObject();

            // 反射调用本地服务，拿到响应
            RpcResponse response = getResponse(request);

            // 将响应写回客户端并刷新
            out.writeObject(response);
            out.flush();
        } catch (IOException | ClassNotFoundException e) {
            log.error("处理客户端请求失败", e);
        }
    }

    // 根据请求内容反射调用对应服务的方法，并返回执行结果
    private RpcResponse getResponse(RpcRequest request) {
        try {
            return RpcResponse.success(serviceProvider.invoke(request, SERIALIZER));
        } catch (Exception e) {
            log.error("服务端处理异常: {}.{}", request.getInterfaceName(), request.getMethodName(), e);
            return RpcResponse.fail("服务端处理异常: " + e.getMessage());
        }

    }
}
