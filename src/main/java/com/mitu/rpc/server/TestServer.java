package com.mitu.rpc.server;

import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import lombok.extern.slf4j.Slf4j;

/**
 * v1 服务端启动入口（启动前先启动 TestServer，再启动 TestClient）
 */
@Slf4j
public class TestServer {

    public static void main(String[] args) {
        // 1. 注册本地服务
        ServiceProvider serviceProvider = new ServiceProvider();
        //接口全限定名，服务实现类
        serviceProvider.register(UserService.class, new UserServiceImpl());

        // 2. 启动 RPC 服务端，监听 9999
        RpcServer server = new SimpleRpcServer(serviceProvider);
        log.info("正在启动 RPC 服务端，端口 9999 ...");
        server.start(9999);
    }
}
