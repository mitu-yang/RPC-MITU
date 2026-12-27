package com.mitu.rpc.common.timeout;

//	整个调用的时间预算已用完的自定义异常类
public class RpcDeadlineExceededException extends RuntimeException {

    public RpcDeadlineExceededException(String message) {
        super(message);
    }
}