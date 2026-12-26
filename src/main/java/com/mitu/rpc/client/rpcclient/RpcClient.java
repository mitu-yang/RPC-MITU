package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import java.lang.reflect.Type;

/**
 * 客户端通信抽象：负责把 RpcRequest 发给服务端并拿回 RpcResponse
 * v1 用原生 Socket 实现，v2 会换成 Netty 实现
 */
public interface RpcClient {

    // 发送RPC请求
    RpcResponse sendRequest(RpcRequest request);

    // 根据方法声明的返回类型，还原实际业务对象，解决json序列化后类型信息丢失的问题
    default Object convertResult(Object value, Type targetType) {
        return value;
    }
    // 我们增加一个重载方法，支持传入幂等标记
    default RpcResponse sendRequest(RpcRequest request, boolean idempotent) {
        return sendRequest(request);
    }


}