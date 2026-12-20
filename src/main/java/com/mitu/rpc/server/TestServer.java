package com.mitu.rpc.server;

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
        // 1. 注册本地服务
        ServiceProvider serviceProvider = new ServiceProvider();
        //接口全限定名，服务实现类
        serviceProvider.register(UserService.class, new UserServiceImpl());

        // 2. 启动 RPC 服务端，监听 9999
        // v1 原生 Socket 版：RpcServer server = new SimpleRpcServer(serviceProvider);
        RpcServer server = new NettyRpcServer(serviceProvider);
        log.info("正在启动 RPC 服务端，端口 9999 ...");
        server.start(9999);
    }
}
