package com.mitu.rpc.common.service.impl;

import com.mitu.rpc.common.service.HelloService;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class HelloServiceImpl implements HelloService {

    // 当前服务实例运行的端口
    private final int port;

    public HelloServiceImpl(int port) {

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