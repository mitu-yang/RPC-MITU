package com.mitu.rpc.common.registry;

import java.net.InetSocketAddress;
import java.util.List;

/**
 * 服务发现接口，供客户端使用
 */
public interface ServiceDiscovery {

    /**
     * 根据服务接口名称查询服务地址
     */
    List<InetSocketAddress> discover(
            String serviceName
    ) throws Exception;
}