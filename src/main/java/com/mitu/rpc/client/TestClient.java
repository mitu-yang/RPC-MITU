package com.mitu.rpc.client;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.client.rpcclient.NettyRpcClient;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.registry.zk.ZkRegistry;
import com.mitu.rpc.common.service.UserService;
import lombok.extern.slf4j.Slf4j;

/**
 * 客户端启动入口（先启动 TestServer，再运行本类）
 * v2.1：底层已切换为 Netty，v1 实现保留可随时对照
 */
@Slf4j
public class TestClient {

    public static void main(String[] args) {

        try (ZkRegistry registry = new ZkRegistry("127.0.0.1:2181")) {

            // 1. 创建支持服务发现的RPC客户端
            NettyRpcClient rpcClient =
                    new NettyRpcClient(registry);
            // 2. 创建动态代理
            ClientProxy clientProxy =
                    new ClientProxy(rpcClient);
            UserService userService =
                    clientProxy.getProxy(UserService.class);
            // 3. 创建用户
            User user = User.builder()
                    .userName("mitu")
                    .gender(true)
                    .build();
            // 4. 远程插入用户
            Integer id = userService.insertUserId(user);
            log.info("插入用户成功，id={}", id);
            // 5. 远程查询用户
            User queried =
                    userService.getUserByUserId(id);
            log.info("查询用户结果：{}", queried);
        } catch (Exception e) {
            log.error("远程调用失败", e);
        } finally {
            NettyRpcClient.shutdown();
        }
    }
}
