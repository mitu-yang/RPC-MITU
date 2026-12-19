package com.mitu.rpc.server;

/**
 * 服务端 RPC 服务器抽象
 */
public interface RpcServer {

    /** 启动服务并监听指定端口（v1 中为阻塞方法） */
    void start(int port);

    /** 关闭服务，释放端口和线程池资源 */
    void stop();
}
