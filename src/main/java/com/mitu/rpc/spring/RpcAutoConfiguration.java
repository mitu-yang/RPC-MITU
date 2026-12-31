package com.mitu.rpc.spring;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.ClientTransport;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.loadbalance.LoadBalanceFactory;
import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.server.NettyRpcServer;
import com.mitu.rpc.server.ServiceProvider;
import com.mitu.rpc.server.ratelimit.impl.TokenBucketRateLimiter;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.ObjectProvider;
@AutoConfiguration
@EnableConfigurationProperties(RpcProperties.class)
public class RpcAutoConfiguration {

    // 客户端、服务端都需要注册中心
    @Bean(destroyMethod = "close")
    ZkRegistry zkRegistry(RpcProperties p) throws Exception {

        return new ZkRegistry(p.zkAddress());
    }

    // 只有服务端才创建
    @Bean(destroyMethod = "stop")
    @ConditionalOnProperty(
            name = "mitu.rpc.role",
            havingValue = "provider"
    )
    NettyRpcServer rpcServer(ServiceProvider services, ZkRegistry zk, RpcProperties p) throws Exception {

        // 令牌桶限流器
        var limiter = new TokenBucketRateLimiter(p.capacity(), p.refillRate());

        // 创建Netty RPC服务器
        // 创建Netty RPC服务器
        var server = new NettyRpcServer(
                services,
                zk,
                p.host(),
                limiter,
                p.businessPool()
        );

        server.startServing(p.port());

        return server;
    }

    // 只有客户端才加载这个配置类
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(name = "mitu.rpc.role", havingValue = "consumer")
    static class ClientConfiguration {

        @Bean(destroyMethod = "close")
        ClientTransport clientTransport(
                RpcProperties p
        ) {

            return new ClientTransport(
                    p.connectionsPerAddress()
            );
        }

        @Bean(destroyMethod = "")
        NettyRpcClient rpcClient(
                ZkRegistry zk,
                RpcProperties p,
                ClientTransport transport
        ) {

            return new NettyRpcClient(
                    zk,
                    p.serializer(),
                    LoadBalanceFactory.create(
                            p.loadBalance()
                    ),
                    transport
            );
        }

        @Bean
        ClientProxy clientProxy(NettyRpcClient client) {
            return new ClientProxy(client);
        }

        @Bean
        static RpcReferenceBeanPostProcessor rpcReferenceBeanPostProcessor(ObjectProvider<ClientProxy> clientProxy) {
            return new RpcReferenceBeanPostProcessor(clientProxy);
        }
    }
}