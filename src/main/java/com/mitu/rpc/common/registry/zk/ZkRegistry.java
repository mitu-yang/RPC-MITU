package com.mitu.rpc.common.registry.zk;

import com.mitu.rpc.common.registry.ServiceDiscovery;
import com.mitu.rpc.common.registry.ServiceRegistry;

import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.common.timeout.RpcDeadlineExceededException;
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


//增加服务缓存容器
import org.apache.curator.x.discovery.ServiceCache;
import org.apache.curator.x.discovery.details.ServiceCacheListener;
import org.apache.curator.framework.state.ConnectionState;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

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

    // 服务名称 -> 对应的本地服务实例缓存
    private final Map<String, ServiceCache<String>> serviceCaches = new ConcurrentHashMap<>();
    // 注册中心是否已经关闭
    private volatile boolean closed = false;

    public ZkRegistry(String connectString) throws Exception {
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
        return discover(serviceName, new RpcDeadline(5000L)
        );
    }

    @Override
    public List<InetSocketAddress> discover(String serviceName, RpcDeadline deadline) throws Exception {

        deadline.check();
        ServiceCache<String> cache = getOrCreateServiceCache(serviceName, deadline);

        List<ServiceInstance<String>> instances = cache.getInstances();
        if (instances.isEmpty()) {
            throw new IllegalStateException("未找到可用服务：" + serviceName);
        }
        List<InetSocketAddress> addresses = toAddresses(instances);
        deadline.check();
        return addresses;
    }

    @Override
    public synchronized void close() {
        // 1. 防止重复关闭
        if (closed) {return;}
        closed = true;

        // 2. 关闭所有服务缓存
        serviceCaches.values().forEach(cache -> {
            try {cache.close();
            } catch (Exception e) {
                log.error("关闭服务缓存失败", e);
            }
        });
        // 3. 清空本地缓存
        serviceCaches.clear();
        // 4. 关闭服务发现组件
        try {
            discovery.close();
        } catch (Exception e) {
            log.error("关闭服务发现组件失败", e);
        } finally {
            // 5. 关闭 ZooKeeper 客户端
            client.close();
        }
    }

    /**
     * 将Curator的服务实例转换为网络地址列表
     */
    private List<InetSocketAddress> toAddresses(Collection<ServiceInstance<String>> instances) {
        return instances.stream()
                // 将ServiceInstance转换成InetSocketAddress
                .map(instance ->
                        new InetSocketAddress(
                                instance.getAddress(),
                                instance.getPort()
                        )
                )
                // 去除重复的服务地址
                .distinct()
                // 保持v3.0版本原来的排序方式
                .sorted(
                        Comparator.comparing(
                                InetSocketAddress::getHostString
                        ).thenComparingInt(
                                InetSocketAddress::getPort
                        )
                )
                .toList();
    }

    /**
     * 为指定服务创建本地缓存并注册监听器
     */
    private ServiceCache<String> createServiceCache(
            String serviceName,
            RpcDeadline deadline
    ) throws Exception{
        // 1. 创建指定服务对应的缓存，这个 ServiceCache 将负责维护下面路径的实例变化。
        ServiceCache<String> cache = discovery.serviceCacheBuilder()
                        // 指定需要监听的服务名称
                        .name(serviceName)
                        .build();
        // 2. 添加缓存监听器
        cache.addListener(new ServiceCacheListener() {
            // 服务实例发生变化时触发
            @Override
            public void cacheChanged() {
                List<InetSocketAddress> addresses = toAddresses(cache.getInstances());
                log.info(
                        "服务实例发生变化，服务名称={}，最新地址列表={}，线程={}",
                        serviceName,
                        addresses,
                        Thread.currentThread().getName()
                );
            }

            // ZooKeeper连接状态发生变化时触发
            @Override
            public void stateChanged(CuratorFramework client, ConnectionState newState) {
                log.info(
                        "ZooKeeper连接状态发生变化，服务名称={}，状态={}，线程={}",
                        serviceName,
                        newState,
                        Thread.currentThread().getName()
                );
            }
        });

        try {
            CountDownLatch initialized = cache.startImmediate();

            // 服务缓存自身最多等待5秒
            long cacheTimeoutNanos = TimeUnit.SECONDS.toNanos(5);
            // 当前RPC调用剩余时间
            long remainingNanos = deadline.requireRemainingNanos();
            // 实际等待时间
            long waitNanos = Math.min(cacheTimeoutNanos, remainingNanos);

            boolean ready = initialized.await(
                    waitNanos,
                    TimeUnit.NANOSECONDS
            );

            if (!ready) {
                if (remainingNanos <= cacheTimeoutNanos) {
                    throw new RpcDeadlineExceededException(
                            "服务发现期间RPC总时间耗尽：" + serviceName
                    );
                }
                throw new IllegalStateException(
                        "服务缓存初始化超时：" + serviceName
                );
            }

            deadline.check();
            log.info("服务缓存初始化完成，服务名称={}，地址列表={}",
                    serviceName, toAddresses(cache.getInstances())
            );
            // 5. 初始化成功，返回缓存
            return cache;
        } catch (Exception e) {
            // 初始化失败，释放已创建的监听和缓存资源
            try {cache.close();
            } catch (Exception closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    /**
     * 获取指定服务对应的缓存，不存在时创建
     */
    private ServiceCache<String> getOrCreateServiceCache(
            String serviceName,
            RpcDeadline deadline
    ) throws Exception{
        // 1. 检查注册中心是否关闭
        if (closed) {throw new IllegalStateException("注册中心已经关闭");}
        // 2. 第一次查询缓存
        ServiceCache<String> cache = serviceCaches.get(serviceName);
        // 3. 缓存已经存在，直接返回
        if (cache != null) {return cache;}
        // 4. 缓存不存在，进入同步代码块
        deadline.check();
        synchronized (this) {//没在方法上加锁是为了减少锁的范围，但是如果两个线程同时请求两个不同的服务  但是都没找到要新建  也会有锁冲突。
            deadline.check();
            // 防止等待锁的过程中注册中心被关闭
            if (closed) {throw new IllegalStateException("注册中心已经关闭");}
            // 5. 第二次检查缓存
            cache = serviceCaches.get(serviceName);
            // 6. 确认不存在后再创建
            if (cache == null) {
                log.info("首次访问服务，准备创建本地缓存：{}", serviceName);
                cache = createServiceCache(serviceName, deadline);
                // 7. 初始化成功后再放入Map
                serviceCaches.put(serviceName, cache);
            }
            return cache;
        }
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