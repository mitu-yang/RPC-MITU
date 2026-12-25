package com.mitu.rpc.common.loadbalance.impl;

import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.message.RpcRequest;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 随机负载均衡
 */
public class RandomLoadBalance implements LoadBalance {

    @Override
    public InetSocketAddress select(
            List<InetSocketAddress> addresses,
            RpcRequest request
    ) {

        // 1. 判断地址列表是否为空
        if (addresses == null || addresses.isEmpty()) {
            throw new IllegalArgumentException(
                    "服务地址列表不能为空"
            );
        }

        // 2. 只有一个服务实例时直接返回
        if (addresses.size() == 1) {
            return addresses.get(0);
        }

        // 3. 随机生成服务地址下标
        int index = ThreadLocalRandom.current() // 如果多个线程共享一个普通的 Random 实例，在并发生成随机数时可能会产生竞争。
                .nextInt(addresses.size()); // ThreadLocalRandom 利用线程自己的随机数状态，适合并发场景。

        // 4. 返回选中的服务地址
        return addresses.get(index);
    }
}