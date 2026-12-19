package com.mitu.rpc.server;

import com.mitu.rpc.server.handler.RequestHandler;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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
//SimpleRPCRPCServer 类实现了 RpcServer 接口，
//用于启动一个简单的 RPC 服务器，并监听客户端的连接请求，
//处理客户端请求，并通过线程并发处理每个连接。
public class SimpleRpcServer implements RpcServer {

    private final ServiceProvider serviceProvider;
    private ServerSocket serverSocket;// 监听端口
    private ExecutorService threadPool;// 线程池
    private volatile boolean running = false;// 是否正在运行
    public SimpleRpcServer(ServiceProvider serviceProvider) {
        this.serviceProvider = serviceProvider;
    }
    @Override
    public void start(int port) {
        try{
            //创建一个serverSocket，监听端口
            serverSocket = new ServerSocket(port);
            running = true;//开启监听
            //创建固定大小线程池：每个客户端连接交给一个工作线程处理，避免一个连接卡住整个 accept 循环
            threadPool = Executors.newFixedThreadPool(10);
            log.info("RPC 服务端启动成功，监听端口 {}", port);
            //循环接收连接（accept 会阻塞，直到有客户端连上来）
            while (running) {
                Socket socket = serverSocket.accept();
                log.info("收到客户端连接: {}", socket.getRemoteSocketAddress());
                //提交给线程池，由 RequestHandler 异步处理
                threadPool.submit(new RequestHandler(socket, serviceProvider));
            }
        } catch (IOException e) {
            if (running) {
                log.error("RPC 服务端监听异常", e);
            } else {
                log.info("RPC 服务端已停止监听");
            }
        }
    }

    @Override
    public void stop() {
        // 1. 标记停止，并关闭 ServerSocket，打断 accept() 的阻塞
        running = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            log.error("关闭 ServerSocket 失败", e);
        }
        // 2. 关闭线程池：先温和 shutdown，等 5 秒还没结束就强制 shutdownNow
        if (threadPool != null) {
            threadPool.shutdown();
            try {
                if (!threadPool.awaitTermination(5, TimeUnit.SECONDS)) {
                    threadPool.shutdownNow();
                }
            } catch (InterruptedException e) {
                threadPool.shutdownNow();
                Thread.currentThread().interrupt(); // 恢复中断标记
            }
        }
    }
}
