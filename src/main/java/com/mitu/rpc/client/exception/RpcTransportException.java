package com.mitu.rpc.client.exception;

/**
 * 表示本版本允许参与故障转移的通信异常
 */
public class RpcTransportException extends RuntimeException {

    public RpcTransportException(String message) {
        super(message);
    }

    public RpcTransportException(String message, Throwable cause) {
        super(message, cause);
    }
}