package com.mitu.rpc.server;

import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import lombok.extern.slf4j.Slf4j;

/**
 * 服务端启动入口（先启动本类，再启动 TestClient）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestServer {

    public static void main(String[] args) {

        try (ZkRegistry registry = new ZkRegistry("127.0.0.1:2181")) {

            // 1. 创建本地服务注册表
            ServiceProvider serviceProvider =
                    new ServiceProvider();
            // 2. 注册本地服务对象
            serviceProvider.register(
                    UserService.class,
                    new UserServiceImpl()
            );
            // 3. 创建支持ZooKeeper注册的RPC服务端
            RpcServer server = new NettyRpcServer(
                            serviceProvider,
                            registry,
                            "127.0.0.1"
                    );
            // 4. 启动服务端
            server.start(9999);
        } catch (Exception e) {
            log.error("RPC服务端启动失败", e);
        }
    }
}
