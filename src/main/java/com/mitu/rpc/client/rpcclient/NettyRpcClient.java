package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.netty.NettyClientInitializer;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.mitu.rpc.common.protocol.MessageType;
import com.mitu.rpc.common.protocol.RpcMessage;

import com.mitu.rpc.common.serializer.Serializer;
import com.mitu.rpc.common.serializer.SerializerFactory;
import com.mitu.rpc.common.serializer.SerializerType;

import java.lang.reflect.Type;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeoutException;
import com.mitu.rpc.client.netty.ChannelProvider;
import com.mitu.rpc.client.netty.PendingRequests;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import com.mitu.rpc.common.registry.ServiceDiscovery;
import java.util.List;

//负载均衡
import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.loadbalance.impl.RoundRobinLoadBalance;
import java.util.Objects;

@Slf4j
public class NettyRpcClient implements RpcClient {

    // EventLoopGroup 和 Bootstrap 创建开销较大、线程安全，
    // 整个客户端共用一个即可（不要每次 new，否则每次调用都会泄漏一组线程）
    //可以将 EventLoopGroup 理解为一个专门负责网络通信的线程组，但它与普通的业务线程池不同，其中的每个 EventLoop 都负责持续处理网络事件。
    private static final EventLoopGroup GROUP = new NioEventLoopGroup();
    //Bootstrap 中文可以理解为客户端启动器、客户端引导器。相当于创建网络连接的工厂。
    //
    //它主要负责配置客户端的网络通信方式，并根据这些配置创建 Channel、建立网络连接。
    //与Socket socket = new Socket(host, port)类似。
    private static final Bootstrap BOOTSTRAP = new Bootstrap();

    //新增加一个 ChannelProvider
    private static final ChannelProvider CHANNEL_PROVIDER;

    static {
        // 指定线程组、Channel 类型（NIO 客户端用 NioSocketChannel）、每条连接的 Pipeline 初始化器
        BOOTSTRAP.group(GROUP)//使用哪个线程组？
                .channel(NioSocketChannel.class)//基于 Java NIO 的 TCP 客户端通道
                .handler(new NettyClientInitializer());//数据应该如何处理？
        // 所有NettyRpcClient实例共享连接管理器
        CHANNEL_PROVIDER = new ChannelProvider(BOOTSTRAP);
    }

    // 服务发现组件
    private final ServiceDiscovery serviceDiscovery;

    // 负载均衡策略
    private final LoadBalance loadBalance;

    // 当前客户端使用的序列化器编号
    private final byte serializerType;

    // 当前客户端使用的序列化器实例
    private final Serializer serializer;

    // 请求ID生成器
    private static final AtomicLong REQUEST_ID = new AtomicLong(0);


    //构造方法的调用顺序：
    //NettyRpcClient(host, port)
    //          │
    //          ▼
    //NettyRpcClient(host, port, serializerType)
    //          │
    //          │ 将固定地址封装成ServiceDiscovery
    //          ▼
    //NettyRpcClient(serviceDiscovery, serializerType)
    //          │
    //          │ 默认使用轮询策略
    //          ▼
    //NettyRpcClient(serviceDiscovery, serializerType, loadBalance)
    //          │
    //          ▼
    //初始化所有成员变量

    // 1. 直连模式，默认JDK序列化
    public NettyRpcClient(
            String host,
            int port
    ) {
        this(host, port, SerializerType.JDK);
    }


    // 2. 直连模式，指定序列化方式
    public NettyRpcClient(
            String host,
            int port,
            byte serializerType
    ) {
        this(serviceName -> List.of(new InetSocketAddress(host, port)), serializerType
        );
    }


    // 3. 注册中心模式，默认JDK序列化、轮询负载均衡
    public NettyRpcClient(
            ServiceDiscovery serviceDiscovery
    ) {
        this(serviceDiscovery, SerializerType.JDK);
    }


    // 4. 注册中心模式，指定序列化方式，默认轮询
    public NettyRpcClient(
            ServiceDiscovery serviceDiscovery,
            byte serializerType
    ) {
        this(
                serviceDiscovery,
                serializerType,
                new RoundRobinLoadBalance()
        );
    }
    // 5. 注册中心模式，指定负载均衡策略
    public NettyRpcClient(
            ServiceDiscovery serviceDiscovery,
            LoadBalance loadBalance
    ) {
        this(
                serviceDiscovery,
                SerializerType.JDK,
                loadBalance
        );
    }
    // 6. 注册中心模式，同时指定序列化方式和负载均衡策略
    public NettyRpcClient(
            ServiceDiscovery serviceDiscovery,
            byte serializerType,
            LoadBalance loadBalance
    ) {
        this.serviceDiscovery = Objects.requireNonNull(serviceDiscovery, "服务发现组件不能为空");
        this.serializerType = serializerType;
        this.serializer = SerializerFactory.getSerializer(serializerType);
        this.loadBalance = Objects.requireNonNull(loadBalance, "负载均衡策略不能为空");
    }


    @Override
    public RpcResponse sendRequest(RpcRequest request) {
        try {
            // 生成本次调用的请求ID
            long requestId = REQUEST_ID.incrementAndGet();
            RpcMessage requestMessage = RpcMessage.builder()
                    // 指定当前消息为RPC请求
                    .messageType(MessageType.REQUEST)
                    // 指定序列化方式
                    .serializerType(serializerType)
                    // 当前请求的编号
                    .requestId(requestId)
                    // 实际业务请求
                    .data(request)
                    .build();

            // 1. 从RpcRequest中获取接口全限定名
            String serviceName = request.getInterfaceName();

            // 2. 从注册中心查询服务地址
            List<InetSocketAddress> addresses = serviceDiscovery.discover(serviceName);

            // 3. 检查是否存在可用地址
            if (addresses == null || addresses.isEmpty()) {
                throw new IllegalStateException("没有可用的服务实例：" + serviceName);
            }

            // 通过负载均衡策略选择一个服务地址
            InetSocketAddress address = loadBalance.select(addresses, request);
            log.info(
                    "负载均衡选择完成，服务名称={}，策略={}，请求ID={}，选中地址={}",
                    serviceName,
                    loadBalance.getClass().getSimpleName(),
                    requestId,
                    address
            );
            // 5. 获取或复用已有长连接
            Channel channel = CHANNEL_PROVIDER.getChannel(address);
            // 准备接收响应的容器，CompletableFuture就是 Java 用来做异步编程的核心类
            //channel的属性表.put("rpcResponseFuture", future);
            PendingRequests pendingRequests = channel.attr(NettyClientHandler.PENDING_REQUESTS).get();
            CompletableFuture<RpcMessage> future = pendingRequests.register(requestId);
            try{
                // 检查连接状态
                if (!channel.isActive()) {
                    throw new IllegalStateException(
                            "注册请求时连接已经关闭"
                    );
                }

                // 发送请求
                channel.writeAndFlush(requestMessage)
                        .addListener(writeFuture -> {
                            if (!writeFuture.isSuccess()) {
                                future.completeExceptionally(writeFuture.cause());
                            }
                        });
                // 同步等待结果，超时抛出异常，执行finally删除
                RpcMessage responseMessage = future.get(3, TimeUnit.SECONDS);
                //校验数据类型
                if (responseMessage.getMessageType() != MessageType.RESPONSE) {
                    throw new IllegalStateException("收到的消息不是RPC响应");
                }
                //校验请求编号
                if (responseMessage.getRequestId() != requestId) {
                    throw new IllegalStateException(
                            "请求ID和响应ID不匹配"
                    );
                }
                //检验序列化器编号
                if (responseMessage.getSerializerType() != serializerType) {
                    throw new IllegalStateException(
                            "请求与响应序列化方式不一致"
                    );
                }
                return (RpcResponse) responseMessage.getData();
            }
            //发完接收完，就将这个请求删除
            finally {
                pendingRequests.remove(requestId, future);
            }
        } catch (TimeoutException e) {
            return RpcResponse.fail("RPC调用超时，等待响应超过3秒");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return RpcResponse.fail("RPC调用被中断");
        } catch (Exception e) {
            log.error("RPC调用异常", e);
            return RpcResponse.fail("RPC调用失败：" + e.getMessage());
        }
    }

    public static void shutdown() {
        // 1. 关闭所有缓存的长连接
        CHANNEL_PROVIDER.closeAll();
        // 2. 关闭客户端IO线程组
        GROUP.shutdownGracefully();
    }

    //将结果转换为实际需要的类型
    @Override
    public Object convertResult(
            Object value,
            Type targetType) {

        if (value == null) {
            return null;
        }

        return serializer.convert(value, targetType);
    }

}


/**
 * Channel A
 * │
 * ├── Pipeline
 * │   ├── RpcDecoder
 * │   ├── RpcEncoder
 * │   └── NettyClientHandler
 * │
 * └── 属性
 *     └── RESPONSE_FUTURE ──► CompletableFuture A（空盒子）
 */