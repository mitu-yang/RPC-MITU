package com.mitu.rpc.common.message;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * RPC 响应消息：服务端执行完方法后，把结果/状态码包装成该对象返回客户端
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RpcResponse implements Serializable {

    private static final long serialVersionUID = 1L;
    public static final int CODE_SUCCESS = 200;
    public static final int CODE_FAIL = 500;
    // 当前请求被服务端限流
    public static final int CODE_RATE_LIMITED = 429;

    // 服务正在下线，暂时无法提供服务
    public static final int CODE_DRAINING = 503;

    /** 状态码：200 成功，500 失败 */
    private Integer code;
    /** 描述信息 */
    private String message;
    /** 返回数据 */
    private Object data;

    /**
     * 服务正在下线
     */
    public static RpcResponse draining() {

        return RpcResponse.builder()
                .code(CODE_DRAINING)
                .message("服务正在下线")
                .build();
    }

    /**
     * 构建服务端限流响应
     */
    public static RpcResponse rateLimited() {

        return RpcResponse.builder()
                .code(CODE_RATE_LIMITED)
                .message("请求过于频繁，请稍后再试")
                .build();
    }

    public static RpcResponse success(Object data) {
        return RpcResponse.builder()
                .code(CODE_SUCCESS)
                .message("success")
                .data(data)
                .build();
    }

    public static RpcResponse fail(String message) {
        return RpcResponse.builder()
                .code(CODE_FAIL)
                .message(message)
                .build();
    }
}
