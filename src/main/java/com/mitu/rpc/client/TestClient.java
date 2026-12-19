package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.SimpleSocketRpcClient;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.UserService;
import lombok.extern.slf4j.Slf4j;

/**
 * v1 客户端启动入口（先启动 TestServer，再运行本类）
 */
@Slf4j
public class TestClient {

    public static void main(String[] args) {
        // 1. 创建客户端代理：底层用原生 Socket 连 127.0.0.1:9999
        ClientProxy clientProxy = new ClientProxy(new SimpleSocketRpcClient("127.0.0.1", 9999));
        UserService userService = clientProxy.getProxy(UserService.class);

        // 2. 远程调用：像调本地方法一样
        User user = User.builder()
                .userName("mitu")
                .gender(true)
                .build();
        Integer id = userService.insertUserId(user);
        log.info("插入用户成功，id={}", id);

        User queried = userService.getUserByUserId(id);
        log.info("查询用户结果：{}", queried);
    }
}
