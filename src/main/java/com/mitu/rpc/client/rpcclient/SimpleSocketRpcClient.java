package com.mitu.rpc.client.rpcclient;

import com.mitu.rpc.common.message.RpcRequest;
import com.mitu.rpc.common.message.RpcResponse;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * v1：基于原生 Socket 的 RPC 客户端
 *
 * 一次 RPC 调用流程：
 *   建立 TCP 连接 → 先包装输出流、再包装输入流 → 写出 RpcRequest → 读回 RpcResponse → 关闭资源
 */
@Slf4j
public class SimpleSocketRpcClient implements RpcClient {

    private final String host;
    private final int port;

    // 构造函数：保存服务端地址
    public SimpleSocketRpcClient(String host, int port) {
        this.host = host;
        this.port = port;
    }
/**
    // 发送 TCP 请求，并接收结果
    @Override
    public RpcResponse sendRequest(RpcRequest request) {
        // try-with-resources：代码块结束时自动关闭 Socket，避免连接/文件描述符泄漏
        try (Socket socket = new Socket()) {
            // 通过 socket 与服务端建立 TCP 连接
            // 使用无参构造 + connect(超时)：避免服务端不可达时无限期阻塞
            socket.connect(new InetSocketAddress(host, port), 3000);
            // 设置读超时：防止服务端一直不返回导致 readObject 永久阻塞
            socket.setSoTimeout(3000);

            // 先创建 ObjectOutputStream，再创建 ObjectInputStream；
            // 两端创建顺序要一致，否则双方都在等对方先发流头，会卡死
            try (ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {

                // 把客户端的输出流包一层 ObjectOutputStream，让它能“写对象”。
                // 不是写字节，而是写 Java 对象（内部会自动序列化）。
                // writeObject：将 RpcRequest 序列化后写入 socket 输出流发送出去
                out.writeObject(request);
                // 刷新输出流，确保缓冲区里的数据真正发送到服务端
                out.flush();

                // 从输入流里读取服务端返回的序列化对象，并反序列化为 RpcResponse
                RpcResponse response = (RpcResponse) in.readObject();
                return response;
            }
            // 与网络通信相关的 IOException、反序列化时找不到对应类的 ClassNotFoundException
        } catch (IOException | ClassNotFoundException e) {
            // 用日志记录异常（不要用 printStackTrace，日志可以按级别过滤、统一格式）
            log.error("RPC 请求失败, host={}, port={}, method={}", host, port, request.getMethodName(), e);
            // 返回明确的失败响应，而不是 null，方便上层统一按 code 判断
            return RpcResponse.fail("RPC 请求失败: " + e.getMessage());
        }
    }
    **/
    // 发送 TCP 请求，并接收结果
    @Override
    public RpcResponse sendRequest(RpcRequest request) {
        // try-with-resources：代码块结束时自动关闭 Socket，避免连接/文件描述符泄漏
        try (Socket socket = new Socket()) {
            // 通过 socket 与服务端建立 TCP 连接；用 connect(超时) 避免服务端不可达时无限阻塞
            socket.connect(new InetSocketAddress(host, port), 3000);
            // 设置读超时：防止服务端一直不返回导致 readObject 永久阻塞
            socket.setSoTimeout(3000);

            // 先创建 ObjectOutputStream，再创建 ObjectInputStream；
            // 两端创建顺序要一致，否则双方都在等对方先发流头，会卡死
            try (ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {

                // 把客户端的输出流包一层 ObjectOutputStream，让它能“写对象”（内部会自动序列化）
                // 将 RpcRequest 序列化后写入 socket 输出流发送出去
                out.writeObject(request);
                // 刷新输出流，确保缓冲区里的数据真正发送到服务端
                out.flush();

                // 从输入流里面读取服务端返回的序列化对象，并反序列化为 RpcResponse
                RpcResponse response = (RpcResponse) in.readObject();
                return response;
            }
        } catch (IOException | ClassNotFoundException e) {
            // 用日志记录异常（不要用 printStackTrace，日志可以按级别过滤、统一格式）
            log.error("RPC 请求失败, host={}, port={}, method={}", host, port, request.getMethodName(), e);
            // 返回明确的失败响应，而不是 null，方便上层统一按 code 判断
            return RpcResponse.fail("RPC 请求失败: " + e.getMessage());
        }
    }
}
