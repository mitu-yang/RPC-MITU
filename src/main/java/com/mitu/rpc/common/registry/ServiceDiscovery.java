package com.mitu.rpc.common.registry;

import com.mitu.rpc.common.timeout.RpcDeadline;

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

    default List<InetSocketAddress> discover(String serviceName, RpcDeadline deadline) throws Exception {
        deadline.check();
        List<InetSocketAddress> addresses = discover(serviceName);
        deadline.check();
        return addresses;
    }
}