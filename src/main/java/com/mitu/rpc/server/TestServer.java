package com.mitu.rpc.server;

import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import lombok.extern.slf4j.Slf4j;

import com.mitu.rpc.common.service.HelloService;
import com.mitu.rpc.common.service.impl.HelloServiceImpl;

import com.mitu.rpc.server.ratelimit.RateLimiter;

import com.mitu.rpc.server.ratelimit.impl.TokenBucketRateLimiter;
/**
 * 服务端启动入口（先启动本类，再启动 TestClient）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestServer {

    public static void main(String[] args) {

        // 1. 从启动参数中读取端口，默认9999
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9999;
        try (ZkRegistry registry = new ZkRegistry("127.0.0.1:2181")) {
            // 2. 创建本地服务注册表
            ServiceProvider serviceProvider = new ServiceProvider();

            // 3. 保留原来的UserService
            serviceProvider.register(UserService.class, new UserServiceImpl());

            // 4. 注册HelloService
            serviceProvider.register(HelloService.class, new HelloServiceImpl(port));

            // 创建令牌桶限流器
            // 最大容量10，每秒补充5个令牌
            RateLimiter rateLimiter = new TokenBucketRateLimiter(10, 5);

            // 创建RPC服务端
            RpcServer server = new NettyRpcServer(
                    serviceProvider,
                    registry,
                    "127.0.0.1",
                    rateLimiter
            );
            log.info("准备启动RPC服务端，端口={}", port);
            // 注册JVM关闭钩子
            Runtime.getRuntime().addShutdownHook(
                    new Thread(() -> {//当 JVM 进入关闭流程时，才会启动这个线程。停机线程
                        log.info("收到JVM关闭信号，准备执行优雅停机");
                        try {// 先关闭RPC服务端
                            server.stop();
                        } finally {
                            // 最后关闭ZooKeeper注册中心资源
                            registry.close();
                        }
                    }, "rpc-shutdown")
            );
            // 6. 启动服务端
            server.start(port);
        } catch (Exception e) {
            log.error("RPC服务端启动失败", e);
        }
    }
}
