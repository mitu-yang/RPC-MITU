package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.common.timeout.RpcDeadlineExceededException;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.concurrent.ConcurrentHashMap;

//故障转移
import com.mitu.rpc.client.exception.RpcTransportException;

import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.TimeUnit;

import io.netty.channel.ConnectTimeoutException;


@Slf4j
public final class ChannelProvider {
    private final Bootstrap bootstrap;

//    ChannelFuture
//
//    ├── 正在建立连接
//    ├── 连接成功
//    └── 连接失败
//    如果缓存保存的是 ChannelFuture，我们就可以将正在建立中的连接也缓存起来。
    private final ConcurrentHashMap<InetSocketAddress, ChannelFuture>//	表示连接操作及其结果，可以获取到Channel
            channels = new ConcurrentHashMap<>();

    private boolean closed;

    //这里引入 Bootstrap，核心原因是：ChannelProvider 不负责自己创建网络连接，而是通过 Bootstrap 来创建和管理客户端连接。
    public ChannelProvider(Bootstrap bootstrap) {
        this.bootstrap = bootstrap;
    }

    private synchronized ChannelFuture getOrConnect(
            InetSocketAddress address) {

        // 1. 客户端已经关闭，不允许创建新连接
        if (closed) {
            throw new IllegalStateException(
                    "客户端连接管理器已关闭"
            );
        }

        // 2. 查询连接缓存
        ChannelFuture cached = channels.get(address);
        //cached.isDone()	连接操作是否已经完成（成功或失败）
        //cached.cause()	获取连接失败的原因
        //cached.channel()	获取真正的 Channel
        //cached.sync()	阻塞等待连接操作完成
        //cached.addListener()	连接完成后执行回调

        // 3. 如果连接正在建立，直接复用本次建连操作
        if (cached != null && !cached.isDone()) {
            return cached;
        }

        // 4. 如果已有连接可用，直接返回
        if (cached != null
                && cached.isSuccess()
                && cached.channel().isActive()) {

            return cached;
        }

        // 5. 不存在可用连接，发起新的连接
        ChannelFuture created = bootstrap.connect(address);

        // 6. 将正在建立的连接放入缓存
        channels.put(address, created);

        // 7. 监听连接创建结果
        created.addListener(future -> {

            if (!future.isSuccess()) {

                channels.remove(address, created);

                log.error("连接建立失败：{}",
                        address, future.cause());

            } else {

                log.info("连接建立成功，地址：{}，ChannelId：{}",
                        address,
                        created.channel().id().asShortText());
            }
        });

        // 8. 监听Channel关闭事件
        //将来这条 Channel 关闭完成后，帮我执行下面的代码。
        created.channel().closeFuture().addListener(future -> {

            channels.remove(address, created);

            log.info("连接关闭，移除缓存，地址：{}，ChannelId：{}",
                    address,
                    created.channel().id().asShortText());
        });

        return created;
    }


    //向外提供获取Channel的方法
    public Channel getChannel(InetSocketAddress address, RpcDeadline deadline) throws InterruptedException {
        // 1. 获取连接前检查剩余时间
        deadline.check();
        // 2. 获取缓存的连接，或者异步创建新连接
        ChannelFuture future = getOrConnect(address);
        // 3. 单次建连最多等待1秒
        long connectTimeoutNanos = TimeUnit.SECONDS.toNanos(1);
        // 4. 获取整个RPC调用剩余的时间
        long remainingNanos = deadline.requireRemainingNanos();
        // 5. 从两者中选择较小的时间
        long waitNanos = Math.min(connectTimeoutNanos, remainingNanos);
        // 6. 等待连接建立完成
        boolean finished = future.await(waitNanos, TimeUnit.NANOSECONDS);
        // 7. 连接等待超时
        if (!finished) {
            // 总时间预算不足
            if (remainingNanos <= connectTimeoutNanos) {
                throw new RpcDeadlineExceededException("等待TCP连接时RPC总时间耗尽：" + address);
            }
            // 单次建连超时
            throw new RpcTransportException("等待TCP连接建立超时：" + address);
        }
        // 4. 连接操作已完成，但连接失败
        if (!future.isSuccess()) {
            channels.remove(address, future);
            Throwable cause = future.cause();
            if (cause instanceof SocketException//判断 cause 指向的异常对象，是不是 SocketException 类型（或者它的子类）。
                    || cause instanceof SocketTimeoutException
                    || cause instanceof ConnectTimeoutException
                    || cause instanceof ClosedChannelException) {
                throw new RpcTransportException("TCP连接建立失败：" + address, cause);
            }
            // 其他未知建连错误先不自动重试
            throw new IllegalStateException("连接初始化异常：" + address, cause);
        }
        Channel channel = future.channel();
        // 防止连接刚建立就关闭
        if (!channel.isActive()) {
            channels.remove(address, future);
            throw new RpcTransportException(
                    "连接不可用：" + address
            );
        }
        deadline.check();
        return channel;
    }
    public synchronized void closeAll() {

        closed = true;
        // 关闭缓存中的所有连接
        channels.values().forEach(future -> {
            future.channel().close();
        });
        // 清空缓存
        channels.clear();
    }
}