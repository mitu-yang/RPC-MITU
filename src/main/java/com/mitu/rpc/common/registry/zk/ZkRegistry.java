package com.mitu.rpc.common.registry.zk;

import com.mitu.rpc.common.registry.ServiceDiscovery;
import com.mitu.rpc.common.registry.ServiceRegistry;

import lombok.extern.slf4j.Slf4j;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;

import org.apache.curator.x.discovery.ServiceDiscoveryBuilder;
import org.apache.curator.x.discovery.ServiceInstance;
import org.apache.curator.x.discovery.ServiceType;

import java.net.InetSocketAddress;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
public class ZkRegistry implements
        ServiceRegistry,
        ServiceDiscovery,
        AutoCloseable {// 实现 AutoCloseable 接口，在try里new ZkRegistry()使其在退出try块时可以自动关闭资源

    // 服务注册的根路径
    private static final String BASE_PATH =
            "/rpc-mitu/services";

    // ZooKeeper 客户端
    private final CuratorFramework client;

    //现在有两个同名的接口。一个是我们自己写的：com.mitu.rpc.common.registry.ServiceDiscovery
    //另一个是 Curator 提供的：org.apache.curator.x.discovery.ServiceDiscovery
    //Java 不能同时通过普通 import 引入两个同名类型，所以这里对 Curator 的类型使用全限定名。
    // Curator 提供的服务注册与发现组件
    private final org.apache.curator.x.discovery.ServiceDiscovery<String> discovery;

    public ZkRegistry(String connectString)
            throws Exception {
        // 1. 创建 ZooKeeper 客户端
        client = CuratorFrameworkFactory.builder()
                // ZooKeeper 地址
                .connectString(connectString)
                // 会话超时时间
                .sessionTimeoutMs(15000)
                // 连接超时时间
                .connectionTimeoutMs(5000)
                // 重试策略
                .retryPolicy(new ExponentialBackoffRetry(
                                1000,
                                3))
                .build();

        try {
            // 2. 启动客户端，启动的是 ZooKeeper 客户端。
            client.start();
            // 3. 等待连接建立
            boolean connected = client.blockUntilConnected(5, TimeUnit.SECONDS);
            if (!connected) {throw new IllegalStateException(
                        "连接ZooKeeper超时：" + connectString);
            }
            // 4. 创建 Curator 服务发现组件
            discovery = ServiceDiscoveryBuilder
                    .builder(String.class)
                    .client(client)
                    .basePath(BASE_PATH)
                    .build();
            // 5. 启动服务发现组件，启动的是基于该客户端的服务注册与发现组件。
            discovery.start();
            log.info("ZooKeeper连接成功：{}", connectString);
        } catch (Exception e) {
            // 初始化失败时释放连接
            client.close();
            throw e;
        }
    }


    //实现服务注册方法
    @Override
    public void register(String serviceName, InetSocketAddress address) throws Exception {
        // 1. 创建服务实例信息
        //如果创建多个 ServiceInstance，并且它们的 name 相同，那么它们会注册在 ZooKeeper 中同一个服务名称节点下面，作为不同的子节点。
        ServiceInstance<String> instance = ServiceInstance.<String>builder()
                        // 服务接口全限定名
                        .name(serviceName)
                        // 服务端IP地址
                        .address(address.getHostString())
                        // 服务端端口
                        .port(address.getPort())
                        // 动态服务实例
                        //类型	含义	Session 过期后
                        //DYNAMIC	动态临时节点	自动删除     Curator 会通过 ZooKeeper 临时节点来维护这种服务实例。
                        //STATIC	静态持久节点	不会自动删除
                        .serviceType(ServiceType.DYNAMIC)
                        .build();
        // 2. 注册到ZooKeeper
        discovery.registerService(instance);

        log.info(
                "服务注册成功，服务名称={}，服务地址={}，实例ID={}",
                serviceName,
                address,
                instance.getId()
        );
    }
    @Override
    public List<InetSocketAddress> discover(String serviceName) throws Exception {
        // 1. 查询指定服务的所有实例
        Collection<ServiceInstance<String>> instances = discovery.queryForInstances(serviceName);
        // 2. 判断是否存在可用服务
        if (instances.isEmpty()) {
            throw new IllegalStateException(
                    "未找到可用服务：" + serviceName
            );
        }
        // 3. 将服务实例转换为网络地址
        List<InetSocketAddress> addresses =
                instances.stream()
                        //map() 的作用是：把集合中的每个元素转换成另一种类型。
                        .map(instance ->
                                new InetSocketAddress(instance.getAddress(), instance.getPort())
                        )
                        // 去除重复地址
                        .distinct()
                        // 当前版本固定地址顺序
                        .sorted(
                                Comparator.comparing(InetSocketAddress::getHostString)
                                        .thenComparingInt(InetSocketAddress::getPort)
                        )
                        .toList();
        log.info("服务发现成功，服务名称={}，地址列表={}", serviceName, addresses);
        return addresses;
    }

    @Override
    public void close() {
        try {
            // 关闭服务发现组件，注销已注册的服务
            discovery.close();
        } catch (Exception e) {
            log.error("关闭服务发现组件失败", e);
        } finally {
            // 关闭ZooKeeper客户端
            client.close();
        }
        log.info("ZooKeeper客户端已关闭");
    }

}

///
//└── rpc-mitu
//     └── services
//          └── com.mitu.rpc.common.service.UserService
//               └── 8f51a9c2-xxxx-xxxx  服务实例id
//                    │
//                    └── 节点数据
//                         {
//                           "name": "...UserService",
//                           "address": "127.0.0.1",
//                           "port": 9999,
//                           "serviceType": "DYNAMIC"
//                         }