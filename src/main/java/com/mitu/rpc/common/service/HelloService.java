package com.mitu.rpc.common.service;

import com.mitu.rpc.common.annotation.RpcIdempotent;

/**
 * 用于验证负载均衡
 */
public interface HelloService {

    @RpcIdempotent
    String sayHello(String name);
}