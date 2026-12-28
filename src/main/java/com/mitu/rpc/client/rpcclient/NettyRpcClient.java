package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.client.netty.NettyClientHandler;
import com.mitu.rpc.client.netty.NettyClientInitializer;
import com.mitu.rpc.client.retry.ExponentialBackoff;
import com.mitu.rpc.common.loadbalance.LoadBalanceFactory;
import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.common.timeout.RpcDeadlineExceededException;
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

import io.netty.channel.ChannelOption;

import com.mitu.rpc.client.exception.RpcTransportException;

import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;

import java.util.HashSet;
import java.util.Set;


import com.mitu.rpc.client.breaker.CircuitBreaker;

import java.util.ArrayList;

import java.util.concurrent.ConcurrentHashMap;
import com.mitu.rpc.common.loadbalance.LoadBalanceFactory;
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

    // 最大重试次数，不包括第一次正常调用
    private static final int MAX_RETRIES = 2;

    // 每次尝试等待RPC响应的超时时间
    private static final int RESPONSE_TIMEOUT_SECONDS = 3;

    // 一次完整RPC调用的总超时时间，5秒
    private static final long TOTAL_TIMEOUT_MILLIS = 5000L;
    // 指数退避策略
    private static final ExponentialBackoff BACKOFF = new ExponentialBackoff(100L, 1000L);

    static {
        // 指定线程组、Channel 类型（NIO 客户端用 NioSocketChannel）、每条连接的 Pipeline 初始化器
        BOOTSTRAP.group(GROUP)//使用哪个线程组？
                .channel(NioSocketChannel.class)//基于 Java NIO 的 TCP 客户端通道
                // 底层TCP建连超时时间
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 1000)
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
                LoadBalanceFactory.create("roundRobin")  // 默认使用轮询负载均衡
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

    /**
     * 向指定服务实例执行一次RPC调用
     */
    private RpcResponse doSendRequest(
            RpcRequest request,
            InetSocketAddress address,
            int attempt,
            RpcDeadline deadline
    ) throws Exception {

        // 1. 每次网络尝试生成独立的请求ID
        long requestId = REQUEST_ID.incrementAndGet();

        // 2. 创建协议消息
        RpcMessage requestMessage = RpcMessage.builder()
                .messageType(MessageType.REQUEST)
                .serializerType(serializerType)
                .requestId(requestId)
                .data(request)
                .build();

        log.info(
                "开始RPC调用，方法={}，第{}次尝试，请求ID={}，地址={}",
                request.getMethodName(),
                attempt,
                requestId,
                address
        );

        // 3. 获取或复用对应地址的Channel
        Channel channel = CHANNEL_PROVIDER.getChannel(address, deadline);

        // 4. 获取当前Channel对应的请求等待表
        PendingRequests pendingRequests = channel.attr(NettyClientHandler.PENDING_REQUESTS).get();

        // 5. 注册当前请求
        CompletableFuture<RpcMessage> future = pendingRequests.register(requestId);

        try {
            // 6. 再次检查连接状态
            if (!channel.isActive()) {
                throw new RpcTransportException("发送请求前连接已关闭：" + address);
            }
            // 真正发送请求之前，再次检查时间
            deadline.check();
            // 7. 发送请求
            channel.writeAndFlush(requestMessage)
                    .addListener(writeFuture -> {
                        if (!writeFuture.isSuccess()) {
                            future.completeExceptionally(writeFuture.cause());
                        }
                    });

            // 8. 等待RPC响应
            RpcMessage responseMessage = waitForResponse(future, address, deadline);

            // 9. 校验响应消息类型
            if (responseMessage.getMessageType() != MessageType.RESPONSE) {
                throw new IllegalStateException(
                        "收到的消息不是RPC响应"
                );
            }
            // 10. 校验请求ID
            if (responseMessage.getRequestId() != requestId) {
                throw new IllegalStateException("请求ID和响应ID不匹配");
            }

            // 11. 校验序列化方式
            if (responseMessage.getSerializerType() != serializerType) {
                throw new IllegalStateException("请求与响应序列化方式不一致");
            }
            // 12. 返回服务端响应
            return (RpcResponse) responseMessage.getData();

        }
        //NettyClientHandler中的channel中断，pendingRequests.failAll(new RpcTransportException("连接已关闭，未收到RPC响应"));
        //-->future.completeExceptionally(cause);-->future.get() 抛出ExecutionException-->e.getCause() 获取RpcTransportException
        //throw transport;  重新抛出-->336行的catch (RpcTransportException e)捕获处理
        catch (ExecutionException e) {
            // 获取Future异常完成时的原始异常
            //- 第一个 if：识别已经包装好的 RPC 网络异常，直接向上抛出。
            //- 第二个 if：识别底层 Java 网络异常，将它包装成 RPC 自己定义的异常。
            Throwable cause = e.getCause();
            if (cause instanceof RpcTransportException transport) {
                throw transport;
            }
            // 仅将明确的网络故障转换成可重试异常
            if (cause instanceof SocketException
                    || cause instanceof SocketTimeoutException
                    || cause instanceof ClosedChannelException) {
                throw new RpcTransportException("RPC网络通信异常：" + address, cause
                );
            }

            // 编解码等其他异常不自动重试
            throw new IllegalStateException(
                    "RPC请求执行异常：" + cause,
                    cause
            );

        } finally {
            // 不论成功还是失败，都要清理本次请求
            pendingRequests.remove(requestId, future);
        }
    }

    @Override
    public RpcResponse sendRequest(RpcRequest request) {
        return sendRequest(request, false);
    }

    @Override
    public RpcResponse sendRequest(RpcRequest request, boolean idempotent) {
        // 本次RPC调用共享的总时间预算
        RpcDeadline deadline = new RpcDeadline(TOTAL_TIMEOUT_MILLIS);
        // 1. 计算最大尝试次数
        int maxAttempts = idempotent ? MAX_RETRIES + 1 : 1;
        // 2. 记录本次调用中已经尝试过的服务地址
        Set<InetSocketAddress> attemptedAddresses = new HashSet<>();
        // 3. 记录上一次尝试的异常
        RpcTransportException lastException = null;
        // 4. 获取服务名称
        String serviceName = request.getInterfaceName();

        try {
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                // 每一轮尝试前，检查总时间
                deadline.check();
                // 第一次请求直接执行，从第二次尝试开始退避
                if (attempt > 1) {
                    waitBeforeRetry(attempt - 1, deadline);
                }

                // 5. 获取最新服务实例
                List<InetSocketAddress> addresses = serviceDiscovery.discover(serviceName, deadline);
                if (addresses == null || addresses.isEmpty()) {
                    throw new IllegalStateException("没有可用的服务实例：" + serviceName);
                }
                //排除本次已经尝试过的和熔断状态的地址。
                List<InetSocketAddress> candidates = new ArrayList<>();
                for (InetSocketAddress address : addresses) {
                    // 本次调用已经失败过的地址，不再选择
                    if (attemptedAddresses.contains(address)) {
                        continue;
                    }
                    // 获取当前服务实例对应的熔断器
                    CircuitBreaker breaker = breakerFor(serviceName, address);
                    // 允许访问的实例加入候选集合
                    if (breaker.canSelect(idempotent)) {
                        candidates.add(address);
                    }
                }

                if (candidates.isEmpty()){
                    log.warn("没有其他可用服务实例，已尝试地址={}", attemptedAddresses);
                    break;
                }

                //上面是更新候选地址
                //下面是找到该地址，然后按照返回状态更新熔断器状态
                CircuitBreaker.Permit permit = null;
                CircuitBreaker breaker = null;
                InetSocketAddress address = null;
                while (!candidates.isEmpty()) {
                    // 1. 通过负载均衡选择服务实例
                    address = loadBalance.select(candidates, request);

                    // 2. 获取对应熔断器
                    breaker = breakerFor(serviceName, address);
                    // 3. 尝试真正获取访问许可
                    permit = breaker.tryAcquire(idempotent);
                    // 4. 获取成功，可以发起RPC调用
                    if (permit != null) {
                        break;
                    }
                    // 5. 访问资格被其他线程抢先获得
                    // 或者状态已经发生变化
                    candidates.remove(address);
                }
                // 所有候选实例都未能获得访问许可
                if (permit == null) {
                    log.warn("没有获得可用服务实例的访问许可，服务名={}", serviceName);
                    break;
                }

                // 记录本次真正尝试过的地址
                attemptedAddresses.add(address);
                // 默认状态为忽略
                CircuitBreaker.Result result = CircuitBreaker.Result.IGNORED;

                try {
                    // 执行一次RPC请求
                    RpcResponse response = doSendRequest(request, address, attempt,deadline);
                    // 校验响应
                    if (response == null || response.getCode() == null) {
                        throw new IllegalStateException("无效RPC响应");
                    }
                    // 正常收到RPC响应，说明通信成功
                    result = CircuitBreaker.Result.RESPONDED;
                    return response;
                } catch (RpcTransportException e) {
                    // 发生通信故障
                    result = CircuitBreaker.Result.TRANSPORT_FAILURE;
                    lastException = e;
                    log.warn(
                            "RPC通信失败，地址={}，原因={}",
                            address,
                            e.getMessage()
                    );
                } finally {
                    // 无论成功、失败还是发生其他异常
                    // 都要通知熔断器本次尝试已经结束
                    breaker.finish(permit, result);
                }
            }

            // 11. 没成功也没有最后的失败原因  说明没有实例可以使用
            String reason = lastException == null
                    ? "没有可用的服务实例"
                    : lastException.getMessage();

            return RpcResponse.fail("RPC调用失败，已尝试"
                    + attemptedAddresses.size() + "个实例，原因：" + reason);

        } catch (RpcDeadlineExceededException e) {
            log.warn(
                    "RPC调用总超时，服务={}，方法={}，已尝试实例={}，原因={}",
                    serviceName,
                    request.getMethodName(),
                    attemptedAddresses.size(),
                    e.getMessage()
            );
            return RpcResponse.fail(
                    "RPC总超时或剩余时间不足，时间预算为"
                            + TOTAL_TIMEOUT_MILLIS
                            + "ms，原因："
                            + e.getMessage()
            );

        } catch (InterruptedException e) {
            // 调用线程被中断，立即停止重试
            Thread.currentThread().interrupt();
            return RpcResponse.fail("RPC调用被中断");

        } catch (Exception e) {
            // 服务发现、协议校验、序列化等其他异常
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

    /**
     * 熔断器唯一标识
     */
    //对于每个接口名+服务地址的组合，生成一个唯一的标识
    private record BreakerKey(
            String service,
            InetSocketAddress address
    ) {
    }
    // 服务名称 + 服务地址 → 对应的熔断器
    private final ConcurrentHashMap<BreakerKey, CircuitBreaker> breakers = new ConcurrentHashMap<>();
    /**
     * 获取或创建指定服务实例对应的熔断器
     */
    private CircuitBreaker breakerFor(String service, InetSocketAddress address) {
        return breakers.computeIfAbsent(new BreakerKey(service, address),
                key -> new CircuitBreaker(3, 10_000)
        );
    }

    /**
     * 在下一次重试之前执行指数退避
     */
    private void waitBeforeRetry(int retryNumber, RpcDeadline deadline) throws InterruptedException {

        // 1. 计算本次随机退避时间
        long delayMillis = BACKOFF.nextDelayMillis(retryNumber);

        // 2. 将毫秒转换为纳秒
        long delayNanos = TimeUnit.MILLISECONDS.toNanos(delayMillis);

        // 3. 获取当前剩余总时间
        long remainingNanos = deadline.requireRemainingNanos();

        // 4. 如果等待结束后已经没有时间发送请求，直接失败
        if (delayNanos >= remainingNanos) {
            throw new RpcDeadlineExceededException("RPC剩余时间不足，无法继续退避重试");
        }

        log.info("准备进行第{}次重试，退避时间={}ms，剩余总时间={}ms",
                retryNumber,
                delayMillis,
                TimeUnit.NANOSECONDS.toMillis(remainingNanos)
        );

        // 5. 当前客户端业务线程等待
        TimeUnit.NANOSECONDS.sleep(delayNanos);

        // 6. 等待完成后再次检查总时间
        deadline.check();
    }

    /**
     * 在剩余总时间内等待RPC响应
     */
    private RpcMessage waitForResponse(
            CompletableFuture<RpcMessage> future,
            InetSocketAddress address,
            RpcDeadline deadline
    ) throws InterruptedException, ExecutionException {

        // 1. 单次响应最多等待3秒
        long responseTimeoutNanos =
                TimeUnit.SECONDS.toNanos(RESPONSE_TIMEOUT_SECONDS);

        // 2. 获取当前剩余总时间
        long remainingNanos =
                deadline.requireRemainingNanos();

        // 3. 选择实际等待时间
        long waitNanos = Math.min(
                responseTimeoutNanos,
                remainingNanos
        );

        try {

            // 4. 阻塞当前客户端业务线程，等待响应
            RpcMessage response = future.get(
                    waitNanos,
                    TimeUnit.NANOSECONDS
            );

            // 5. 返回结果前再次检查总时间
            deadline.check();

            return response;

        } catch (TimeoutException e) {

            // 6. 本次等待受到总时间预算限制
            if (remainingNanos <= responseTimeoutNanos) {

                throw new RpcDeadlineExceededException(
                        "等待RPC响应时总超时时间耗尽：" + address
                );
            }

            // 7. 单次响应等待超时
            throw new RpcTransportException(
                    "等待RPC响应超时：" + address,
                    e
            );
        }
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