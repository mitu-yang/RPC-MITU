package com.mitu.rpc.common.service.impl;

import com.mitu.rpc.common.annotation.RpcService;
import com.mitu.rpc.common.service.HelloService;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;

@Slf4j
@RpcService(interfaceClass = HelloService.class)
public class HelloServiceImpl implements HelloService {

    private final int port;

    public HelloServiceImpl(@Value("${mitu.rpc.port}") int port) {
        this.port = port;
    }

    @Override
    public String sayHello(String name) {

        log.info(
                "执行sayHello方法，当前服务端口={}，业务线程={}",
                port,
                Thread.currentThread().getName()
        );

        return "Hello " + name
                + "，来自服务端口：" + port;
    }
}