package com.mitu.rpc.client.proxy;

import com.mitu.rpc.client.rpcclient.RpcClient;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

import com.mitu.rpc.common.annotation.RpcIdempotent;
/**
 * 客户端动态代理：让调用远程接口像调用本地方法一样
 *
 * invoke 流程：
 *  1. 组装 RpcRequest：interfaceName = method.getDeclaringClass().getName()，
 *     methodName = method.getName()，params = args，paramTypes = method.getParameterTypes()
 *  2. RpcResponse response = rpcClient.sendRequest(request)
 *  3. response 为空或 code != RpcResponse.CODE_SUCCESS 时，记录日志并抛 RuntimeException
 *  4. 返回 response.getData()，代理会把它强转成接口声明的返回值类型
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
        // Object自身的方法在本地处理
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "toString" -> "RpcProxy("//返回代理对象的描述信息。
                                + proxy.getClass()
                                .getInterfaces()[0]
                                .getName()
                                + ")";

                case "hashCode" -> System.identityHashCode(proxy);//返回代理对象自身的身份哈希值。

                case "equals" -> proxy == args[0];//判断两个引用是不是指向同一个对象。

                default -> throw new UnsupportedOperationException(
                                method.toString()
                        );
            };
        }

        //组装请求
        RpcRequest request = RpcRequest.builder()
                .interfaceName(method.getDeclaringClass().getName())
                .methodName(method.getName())
                .params(args)
                .paramTypes(method.getParameterTypes())
                .build();
        // 判断当前接口方法是否标记了幂等注解
        boolean idempotent = method.isAnnotationPresent(RpcIdempotent.class);

        // 发送RPC请求，同时传入是否允许重试
        RpcResponse response = rpcClient.sendRequest(request, idempotent);
        //处理异常
        // 没有收到响应
        if (response == null) {
            throw new RuntimeException("RPC调用失败，未收到响应");
        }
        // 服务端返回失败
        if (response.getCode() != RpcResponse.CODE_SUCCESS) {
            log.error("RPC调用失败，错误信息：{}", response.getMessage());
            throw new RuntimeException(response.getMessage());
        }
        // 返回实际业务数据
        // 如果方法没有返回值
        if (method.getReturnType() == void.class) {
            return null;
        }
        // 根据接口声明的返回值类型还原对象
        return rpcClient.convertResult(
                response.getData(),
                method.getGenericReturnType()
        );
    }
}