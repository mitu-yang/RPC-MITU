package com.mitu.rpc.common.registry;

import java.net.InetSocketAddress;

/**
 * 服务注册接口，供服务端使用
 */
public interface ServiceRegistry {

    /**
     * 注册服务
     *
     * @param serviceName 服务接口全限定名
     * @param address 服务端地址
     */
    void register(
            String serviceName,
            InetSocketAddress address
    ) throws Exception;
}