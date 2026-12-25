package com.mitu.rpc.common.loadbalance;

import com.mitu.rpc.common.message.RpcRequest;

import java.net.InetSocketAddress;
import java.util.List;

/**
 * 负载均衡接口
 */
public interface LoadBalance {

    /**
     * 从服务地址列表中选择一个服务实例
     *
     * @param addresses 当前可用的服务地址列表
     * @param request 当前RPC请求
     * @return 选中的服务地址
     */
    InetSocketAddress select(
            List<InetSocketAddress> addresses,
            RpcRequest request
    );
}