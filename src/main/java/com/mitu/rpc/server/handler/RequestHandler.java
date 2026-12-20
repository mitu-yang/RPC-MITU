package com.mitu.rpc.server.handler;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.server.ServiceProvider;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.Socket;

/**
 * v1：处理单个客户端连接的工作线程
 *
 * 处理流程：
 *  1. run() 用 try-with-resources 打开 ObjectInputStream / ObjectOutputStream
 *     （先 out 后 in，两端顺序一致，否则会互相阻塞）
 *  2. ObjectInputStream.readObject() 读取 RpcRequest
 *  3. getResponse() 里按 interfaceName 从 ServiceProvider 取服务实例
 *  4. 按 methodName + paramTypes 反射拿到 Method，invoke 调用业务方法
 *  5. 成功返回 RpcResponse.success(result)，失败返回 RpcResponse.fail(异常信息)
 *  6. try-with-resources 结束时自动关闭 Socket 和流，避免连接泄漏
 */
@Slf4j
public class RequestHandler implements Runnable {
    //因为在线程池里，submit(new RequestHandler(...)) 扔进去的是一个任务对象。
    //线程池的线程只管调用这个对象的 run() 方法。
    //所以 RequestHandler 必须实现 Runnable 接口，然后把所有的处理逻辑写在 run() 方法里。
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
            // 1. 按接口名取服务实现类实例
            Object service = serviceProvider.getService(request.getInterfaceName());
            // 2. 按方法名 + 参数类型拿到 Method 对象
            //通过反射，拿到要调用的那个方法。
            //需要两个信息：方法名 + 参数类型数组（因为可能有重载，光靠方法名不够）。
            //service.getClass()  // 1. 拿到 UserServiceImpl 这个类的完整信息
            //       .getMethod("getUserById", new Class[]{int.class}) // 2. 在里面找到接收 int 的同名方法
            Method method = service.getClass().getMethod(request.getMethodName(), request.getParamTypes());
            // 3. 反射调用，传入参数
            Object result = method.invoke(service, request.getParams());
            // 4. 封装成功响应
            return RpcResponse.success(result);
        } catch (Exception e) {
            log.error("服务端处理异常: {}.{}", request.getInterfaceName(), request.getMethodName(), e);
            return RpcResponse.fail("服务端处理异常: " + e.getMessage());
        }

    }
}
