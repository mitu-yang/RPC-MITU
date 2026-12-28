package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.loadbalance.LoadBalanceFactory;
import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.common.serializer.SerializerFactory;
import com.mitu.rpc.common.serializer.SerializerType;

import lombok.extern.slf4j.Slf4j;

import com.mitu.rpc.common.service.HelloService;
import com.mitu.rpc.common.loadbalance.LoadBalance;

/**
 * 客户端启动入口（先启动 TestServer，再运行本类）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestClient {

    public static void main(String[] args) {

        try (ZkRegistry registry = new ZkRegistry("127.0.0.1:2181")) {
            // 第一个启动参数：负载均衡策略名称  有第一个参数获取  没有就随机
            String loadBalanceName = args.length > 0 ? args[0] : "random";

            // 第二个启动参数：序列化器编号   有第二个获取  没有就默认
            byte serializerType = args.length > 1 ? Byte.parseByte(args[1]) : SerializerType.JDK;

            // 通过SPI工厂创建负载均衡对象
            LoadBalance loadBalance = LoadBalanceFactory.create(loadBalanceName);

            //序列化器和负载均衡器的共享情况：
            //场景                        	序列化器对象	 轮询对象	计数器Map
            //1个客户端，3个业务线程	            1	        1	        1
            //同一个JVM，3个客户端对象	        1	        3	        3
            //3个JVM，每个JVM一个客户端对象	    3	        3	        3

            // 创建RPC客户端
            NettyRpcClient rpcClient = new NettyRpcClient(registry, serializerType, loadBalance);

            log.info(
                    "当前负载均衡策略={}，序列化器={}",
                    loadBalance.getClass().getSimpleName(),
                    SerializerFactory.getSerializer(serializerType)
                            .getClass().getSimpleName()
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
