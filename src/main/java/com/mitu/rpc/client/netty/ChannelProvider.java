package com.mitu.rpc.client.netty;

import com.mitu.rpc.common.timeout.RpcDeadline;
import com.mitu.rpc.common.timeout.RpcDeadlineExceededException;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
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
    // 每个服务地址最多缓存的连接数量
    private final int connectionsPerAddress;

    // 服务地址 → 对应地址的连接池
    private final ConcurrentHashMap<
            InetSocketAddress,
            AddressPool
            > pools = new ConcurrentHashMap<>();

    // 连接管理器是否已经关闭
    private volatile boolean closed;


    //这里引入 Bootstrap，核心原因是：ChannelProvider 不负责自己创建网络连接，而是通过 Bootstrap 来创建和管理客户端连接。
// 兼容之前的代码，默认每个地址一条连接
    public ChannelProvider(Bootstrap bootstrap) {
        this(bootstrap, 1);
    }

    // 支持指定每个服务地址的连接数量
    public ChannelProvider(Bootstrap bootstrap, int connectionsPerAddress) {
        if (connectionsPerAddress < 1) {
            throw new IllegalArgumentException("每个地址的连接数至少为1");
        }
        this.bootstrap = bootstrap;
        this.connectionsPerAddress = connectionsPerAddress;
    }

    private ChannelFuture getOrConnect(
            InetSocketAddress address,
            RpcDeadline deadline
    ) {

        while (true) {

            // 1. 检查本次RPC的剩余时间
            deadline.check();

            // 2. 获取该服务地址对应的连接池
            AddressPool pool = pools.get(address);

            // 3. 第一次访问该地址，创建连接池
            if (pool == null) {

                pool = createPool(address);
            }

            // 4. 对当前地址的连接池加锁
            synchronized (pool) {

                // 5. 检查客户端是否关闭
                checkOpen();

                // 6. 防止等待锁期间，旧连接池被移除
                if (pools.get(address) != pool) {

                    continue;
                }

                deadline.check();

                // 7. 轮询选择一个连接位置
                int index = pool.nextIndex();

                // 8. 获取当前位置的连接Future
                ChannelFuture cached =
                        pool.slots[index];

                // 9. 正在建连，或者连接仍然可用，直接复用
                if (cached != null
                        && (!cached.isDone()
                        || (cached.isSuccess()
                        && cached.channel().isActive()))) {

                    return cached;
                }

                // 10. 异步创建新连接
                ChannelFuture created =
                        bootstrap.connect(address);

                // 11. 保存到选中的位置
                pool.slots[index] = created;

                // 12. 注册连接结果和关闭监听器
                watch(address, pool, index, created);

                return created;
            }
        }
    }


    //向外提供获取Channel的方法
    public Channel getChannel(
            InetSocketAddress address,
            RpcDeadline deadline
    ) throws InterruptedException {

        // 1. 选择或者创建连接
        ChannelFuture future =
                getOrConnect(address, deadline);

        // 2. 单次建连最多等待1秒
        long limit =
                TimeUnit.SECONDS.toNanos(1);

        // 3. 获取整个RPC剩余时间
        long remaining =
                deadline.requireRemainingNanos();

        // 4. 在连接池锁外等待建连完成
        if (!future.await(
                Math.min(limit, remaining),
                TimeUnit.NANOSECONDS
        )) {

            if (remaining <= limit) {

                throw new RpcDeadlineExceededException(
                        "等待TCP连接时RPC总时间耗尽：" + address
                );
            }

            throw new RpcTransportException(
                    "等待TCP连接建立超时：" + address
            );
        }

        // 5. 再次检查客户端关闭状态
        checkOpen();

        // 6. 建连失败
        if (!future.isSuccess()) {

            Throwable cause = future.cause();

            if (cause instanceof SocketException
                    || cause instanceof SocketTimeoutException
                    || cause instanceof ConnectTimeoutException
                    || cause instanceof ClosedChannelException) {

                throw new RpcTransportException(
                        "TCP连接建立失败：" + address,
                        cause
                );
            }

            throw new IllegalStateException(
                    "连接初始化异常：" + address,
                    cause
            );
        }

        // 7. 检查连接是否仍然可用
        Channel channel = future.channel();

        if (!channel.isActive()) {

            throw new RpcTransportException(
                    "连接不可用：" + address
            );
        }

        // 8. 检查剩余时间
        deadline.check();

        return channel;
    }
    public void closeAll() {

        ArrayList<AddressPool> snapshot;

        // 1. 禁止继续创建新的连接池
        synchronized (this) {

            if (closed) {
                return;
            }

            closed = true;

            // 2. 保存所有连接池的快照
            snapshot = new ArrayList<>(
                    pools.values()
            );

            // 3. 清空连接池缓存
            pools.clear();
        }

        // 4. 依次处理每个地址的连接池
        for (AddressPool pool : snapshot) {

            ChannelFuture[] pendingClose;

            synchronized (pool) {

                // 复制当前池中的所有连接
                pendingClose = pool.slots.clone();

                // 清空原数组
                Arrays.fill(pool.slots, null);
            }

            // 5. 在锁外关闭连接
            for (ChannelFuture future : pendingClose) {

                if (future != null) {

                    future.channel().close();
                }
            }
        }
    }

    // 一个服务地址对应一个连接池
    private static final class AddressPool {
        // 保存当前地址下的多个连接Future
        final ChannelFuture[] slots;
        // 下一次选择的连接位置
        int next;
        AddressPool(int size) {
            slots = new ChannelFuture[size];
        }

        // 轮询获取下一个连接位置
        int nextIndex() {
            int index = next;
            next = (next + 1) % slots.length;
            return index;
        }
    }

    private void checkOpen() {

        if (closed) {

            throw new IllegalStateException(
                    "客户端连接管理器已关闭"
            );
        }
    }

    private synchronized AddressPool createPool(InetSocketAddress address) {
        checkOpen();
        return pools.computeIfAbsent(
                address,
                key -> new AddressPool(
                        connectionsPerAddress
                )
        );
    }

    private void watch(
            InetSocketAddress address,
            AddressPool pool,
            int index,
            ChannelFuture created
    ) {

        // 1. 监听连接建立结果
        created.addListener(f -> {

            if (!f.isSuccess()) {

                clearSlot(
                        address,
                        pool,
                        index,
                        created
                );

                log.warn(
                        "连接失败，地址={}，位置={}",
                        address,
                        index,
                        f.cause()
                );

            } else {

                log.info(
                        "连接成功，地址={}，位置={}，ChannelId={}",
                        address,
                        index,
                        created.channel().id().asShortText()
                );
            }
        });

        // 2. 监听连接关闭事件
        created.channel()
                .closeFuture()
                .addListener(f ->

                        clearSlot(
                                address,
                                pool,
                                index,
                                created
                        )
                );
    }


    private void clearSlot(
            InetSocketAddress address,
            AddressPool pool,
            int index,
            ChannelFuture old
    ) {

        synchronized (pool) {

            // 1. 防止旧连接的延迟回调误删新连接
            if (pool.slots[index] != old) {

                return;
            }

            // 2. 清理对应位置
            pool.slots[index] = null;

            // 3. 检查其他位置是否还有连接
            for (ChannelFuture slot : pool.slots) {

                if (slot != null) {

                    return;
                }
            }

            // 4. 所有位置都为空，移除整个连接池
            pools.remove(address, pool);
        }
    }
}