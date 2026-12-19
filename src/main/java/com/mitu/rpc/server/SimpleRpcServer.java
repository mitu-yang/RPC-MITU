package com.mitu.rpc.server;

import lombok.extern.slf4j.Slf4j;

/**
 * v1：基于原生 Socket + 线程池的 RPC 服务端
 *
 * TODO 实现步骤：
 *  1. 成员变量：ServerSocket serverSocket、线程池 ExecutorService、volatile boolean running
 *  2. start(port)：
 *     - 创建 new ServerSocket(port)，running = true
 *     - 初始化线程池（例如 Executors.newFixedThreadPool(或自定义 ThreadPoolExecutor)）
 *     - while (running) 循环 accept() 处理连接：每来一个 socket，提交 new RequestHandler(socket, serviceProvider) 到线程池
 *     - accept() 抛异常时根据 running 判断是否正常退出
 *  3. stop()：
 *     - running = false，关闭 serverSocket（使阻塞中的 accept 抛异常退出）
 *     - shutdown 线程池
 *  4. 注意 accept 循环阻塞，start() 在 v1 中不返回
 */
@Slf4j
public class SimpleRpcServer implements RpcServer {

    private final ServiceProvider serviceProvider;

    public SimpleRpcServer(ServiceProvider serviceProvider) {
        this.serviceProvider = serviceProvider;
    }

    @Override
    public void start(int port) {
        throw new UnsupportedOperationException("TODO: 实现 SimpleRpcServer#start");
    }

    @Override
    public void stop() {
        throw new UnsupportedOperationException("TODO: 实现 SimpleRpcServer#stop");
    }
}
