package com.mitu.rpc.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;
import com.mitu.rpc.server.BusinessPoolConfig;

@ConfigurationProperties("mitu.rpc")
public record RpcProperties(  //record：使用它来保存配置。

        String role,
        String zkAddress,
        String host,
        int port,
        byte serializer,
        String loadBalance,
        int capacity,
        int refillRate,


        // 业务线程池配置
        BusinessPoolConfig businessPool

) {

    public RpcProperties {
        if (!"provider".equals(role) && !"consumer".equals(role)) {
            throw new IllegalArgumentException("mitu.rpc.role只能是provider或consumer");
        }
        // 未配置业务线程池时使用默认参数
        if (businessPool == null) {
            businessPool = BusinessPoolConfig.defaults();
        }
    }
}