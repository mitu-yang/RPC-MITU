package com.mitu.rpc.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("mitu.rpc")
public record RpcProperties(  //record：使用它来保存配置。

        String role,
        String zkAddress,
        String host,
        int port,
        byte serializer,
        String loadBalance,
        int capacity,
        int refillRate

) {

    public RpcProperties {
        if (!"provider".equals(role) && !"consumer".equals(role)) {
            throw new IllegalArgumentException("mitu.rpc.role只能是provider或consumer");
        }
    }
}