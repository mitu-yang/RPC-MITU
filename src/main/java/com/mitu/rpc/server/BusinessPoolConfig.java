package com.mitu.rpc.server;

/**
 * 业务线程池配置
 */
public record BusinessPoolConfig(//可以简单理解成 Java 自动帮我们生成了一个保存配置数据的类。

        // 核心线程数
        int coreThreads,

        // 最大线程数
        int maxThreads,

        // 阻塞队列容量
        int queueCapacity

) {

    /**
     * 创建配置对象时校验参数
     */
    public BusinessPoolConfig {

        if (coreThreads <= 0) {
            throw new IllegalArgumentException(
                    "业务线程池核心线程数必须大于0"
            );
        }

        if (maxThreads < coreThreads) {
            throw new IllegalArgumentException(
                    "业务线程池最大线程数不能小于核心线程数"
            );
        }

        if (queueCapacity <= 0) {
            throw new IllegalArgumentException(
                    "业务线程池队列容量必须大于0"
            );
        }
    }

    /**
     * 默认线程池配置
     * 保持与之前版本一致
     */
    public static BusinessPoolConfig defaults() {

        return new BusinessPoolConfig(
                3,
                5,
                10
        );
    }
}