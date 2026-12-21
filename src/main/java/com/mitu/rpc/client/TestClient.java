package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.UserService;
import lombok.extern.slf4j.Slf4j;

/**
 * 客户端启动入口（先启动 TestServer，再运行本类）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestClient {

    public static void main(String[] args) {
        try {
            // 1. 创建客户端代理
            // v1 原生 Socket 版：new ClientProxy(new SimpleSocketRpcClient("127.0.0.1", 9999))
            ClientProxy clientProxy = new ClientProxy(new NettyRpcClient("127.0.0.1", 9999));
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
        }catch (RuntimeException e) {
            log.error("远程调用失败：{}", e.getMessage());
        }
        finally {
            // Netty 的 EventLoop 线程不是守护线程，不关闭的话 main 跑完 JVM 也不会退出
            NettyRpcClient.shutdown();
        }
    }
}
