package com.mitu.rpc.common.loadbalance;

public interface LoadBalanceProvider {

    /**
     * 当前负载均衡策略的名称
     */
    String name();

    /**
     * 创建一个新的负载均衡策略对象
     */
    LoadBalance create();
}