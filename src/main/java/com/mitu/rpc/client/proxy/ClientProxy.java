package com.mitu.rpc.client.proxy;

import com.mitu.rpc.client.rpcclient.RpcClient;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * 客户端动态代理：让调用远程接口像调用本地方法一样
 *
 * TODO 实现 invoke：
 *  1. 构建 RpcRequest：
 *     - interfaceName = method.getDeclaringClass().getName()
 *     - methodName    = method.getName()
 *     - params        = args
 *     - paramTypes    = method.getParameterTypes()
 *  2. RpcResponse response = rpcClient.sendRequest(request)
 *  3. 判断 response 为空或 code != RpcResponse.CODE_SUCCESS：
 *     记录日志并抛出 RuntimeException（或按需求返回 null）
 *  4. 返回 response.getData()
 */
@Slf4j
//ClientProxy 是“代办小哥”，负责拦截方法、拼装请求；
// SimpleSocketRpcClient 是“快递员”，负责拿请求走 TCP 发出去、把响应带回来。
public class ClientProxy implements InvocationHandler {
    //JDK 动态代理的核心功能是通过反射生成一个代理对象，该对象可以代理一个或多个接口的方法调用。
    // 当代理对象的方法被调用时，实际的调用逻辑由 InvocationHandler 接口的 invoke 方法来处理。

    private final RpcClient rpcClient;

    //这里通过构造方法把真正的客户端传进来，方便复用
    public ClientProxy(RpcClient rpcClient) {
        this.rpcClient = rpcClient;
    }

    @SuppressWarnings("unchecked")
    //你给我一个接口的 Class，我给你造一个实现这个接口的假对象（代理对象）。
    public <T> T getProxy(Class<T> clazz) {
        return (T) Proxy.newProxyInstance(
                clazz.getClassLoader(),//通过反射拿类加载器，用来加载动态生成的代理类。
                new Class[]{clazz},
                this
        );
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
        //组装请求
        RpcRequest request = RpcRequest.builder()
                .interfaceName(method.getDeclaringClass().getName())
                .methodName(method.getName())
                .params(args)
                .paramTypes(method.getParameterTypes())
                .build();
        //发送远程
        RpcResponse response = rpcClient.sendRequest(request);

        //处理异常
        if (response == null || response.getCode() != RpcResponse.CODE_SUCCESS) {
            log.error("RPC response is null or code is not success, response: {}", response);
            throw new RuntimeException("RPC response is null or code is not success");
        }
        //返回结果
        return response.getData();
    }
}


/**使用
 * RpcClient rpcClient = new SimpleSocketRpcClient("localhost", 8080);
 * ClientProxy clientProxy = new ClientProxy(rpcClient);
 *
 * UserService userService = clientProxy.getProxy(UserService.class);
 * // userService 不是真实实现类，是动态代理生成的假对象
 *
 * User user = userService.getUserById(123);
 * // 这行会进入 ClientProxy.invoke()
 */