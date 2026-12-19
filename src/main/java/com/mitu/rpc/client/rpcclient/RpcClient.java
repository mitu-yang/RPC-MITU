package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;

/**
 * 客户端通信抽象：负责把 RpcRequest 发给服务端并拿回 RpcResponse
 * v1 用原生 Socket 实现，v2 会换成 Netty 实现
 */
public interface RpcClient {
    RpcResponse sendRequest(RpcRequest request);
}
