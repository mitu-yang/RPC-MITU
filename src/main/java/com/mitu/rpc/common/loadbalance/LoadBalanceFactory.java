package com.mitu.rpc.common.loadbalance;

import com.mitu.rpc.common.spi.SpiLoader;

import java.util.Map;

public final class LoadBalanceFactory {

    // 通过SPI加载所有负载均衡提供者
    private static final Map<String, LoadBalanceProvider>
            PROVIDERS = SpiLoader.load(
                    LoadBalanceProvider.class,
                    LoadBalanceProvider::name
            );

    private LoadBalanceFactory() {
    }

    /**
     * 根据名称创建负载均衡策略
     */
    public static LoadBalance create(String name) {

        // 1. 获取对应的提供者
        LoadBalanceProvider provider = PROVIDERS.get(name);

        // 2. 检查是否存在
        if (provider == null) {

            throw new IllegalArgumentException(
                    "不支持的负载均衡策略：" + name
            );
        }

        // 3. 创建新的负载均衡对象，避免多个客户端共享轮询计数器
        return provider.create();
    }
}