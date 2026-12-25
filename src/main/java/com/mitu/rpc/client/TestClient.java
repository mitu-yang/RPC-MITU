package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.common.service.UserService;
import lombok.extern.slf4j.Slf4j;

import com.mitu.rpc.common.service.HelloService;
import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.loadbalance.impl.RandomLoadBalance;
import com.mitu.rpc.common.loadbalance.impl.RoundRobinLoadBalance;
/**
 * 客户端启动入口（先启动 TestServer，再运行本类）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestClient {

    public static void main(String[] args) {

        try (ZkRegistry registry = new ZkRegistry("127.0.0.1:2181")) {
            // 1. 创建轮询负载均衡策略
            //LoadBalance loadBalance = new RoundRobinLoadBalance();

            // 1. 创建随机负载均衡策略
            LoadBalance loadBalance = new RandomLoadBalance();

            // 2. 创建RPC客户端
            NettyRpcClient rpcClient =
                    new NettyRpcClient(
                            registry,
                            loadBalance
                    );

            // 3. 创建动态代理
            ClientProxy clientProxy = new ClientProxy(rpcClient);

            HelloService helloService = clientProxy.getProxy(HelloService.class);
            // 4. 连续发送12次RPC请求
            for (int i = 1; i <= 12; i++) {
                String result = helloService.sayHello("mitu");
                log.info("第{}次RPC调用，返回结果={}", i, result
                );
            }

        } catch (Exception e) {
            log.error("RPC调用失败", e);

        } finally {
            NettyRpcClient.shutdown();
        }
    }
}
