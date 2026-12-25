package com.mitu.rpc.common.loadbalance.impl;

import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.message.RpcRequest;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 轮询负载均衡
 */
public class RoundRobinLoadBalance implements LoadBalance {

    // 每个服务维护一个独立的轮询计数器
    private final ConcurrentHashMap<String, AtomicInteger>
            counters = new ConcurrentHashMap<>();

    @Override
    public InetSocketAddress select(
            List<InetSocketAddress> addresses,
            RpcRequest request
    ) {

        // 1. 判断服务地址列表是否为空
        if (addresses == null || addresses.isEmpty()) {
            throw new IllegalArgumentException(
                    "服务地址列表不能为空"
            );
        }

        // 2. 只有一个服务实例时直接返回
        if (addresses.size() == 1) {
            return addresses.get(0);
        }

        // 3. 获取服务接口名称
        String serviceName = request.getInterfaceName();

        // 4. 获取或者创建当前服务的轮询计数器，让每个服务的轮询独立  而不是所有服务共享一个轮询计数器
        AtomicInteger counter = counters.computeIfAbsent(//computeIfAbsent 方法用于获取指定键的值，有就返回value，没有就覆盖再返回value
                serviceName,
                key -> new AtomicInteger(0)
        );

        // 5. 原子地获取当前计数，并更新计数器
        int count = counter.getAndUpdate(
                current -> current == Integer.MAX_VALUE
                        ? 0
                        : current + 1
        );

        // 6. 计算当前请求应该访问的地址下标
        int index = count % addresses.size();

        // 7. 返回选中的服务地址
        return addresses.get(index);
    }
}