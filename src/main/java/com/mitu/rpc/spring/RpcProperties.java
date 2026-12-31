package com.mitu.rpc.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;
import com.mitu.rpc.server.BusinessPoolConfig;
import org.springframework.boot.context.properties.bind.DefaultValue;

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
        BusinessPoolConfig businessPool,

        // 每个服务地址的最大连接数量
        @DefaultValue("1")
        int connectionsPerAddress

) {

    public RpcProperties {
        if (connectionsPerAddress < 1) {
            throw new IllegalArgumentException("mitu.rpc.connections-per-address 至少为 1");
        }
        if (!"provider".equals(role) && !"consumer".equals(role)) {
            throw new IllegalArgumentException("mitu.rpc.role只能是provider或consumer");
        }
        // 未配置业务线程池时使用默认参数
        if (businessPool == null) {
            businessPool = BusinessPoolConfig.defaults();
        }
    }
}
