package com.mitu.rpc.client.proxy;

import com.mitu.rpc.client.rpcclient.RpcClient;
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
public class ClientProxy implements InvocationHandler {

    private final RpcClient rpcClient;

    public ClientProxy(RpcClient rpcClient) {
        this.rpcClient = rpcClient;
    }

    @SuppressWarnings("unchecked")
    public <T> T getProxy(Class<T> clazz) {
        return (T) Proxy.newProxyInstance(
                clazz.getClassLoader(),
                new Class[]{clazz},
                this
        );
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
        throw new UnsupportedOperationException("TODO: 实现 ClientProxy#invoke");
    }
}
