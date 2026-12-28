package com.mitu.demo;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.common.service.HelloService;
import com.mitu.rpc.common.service.UserService;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        name = "mitu.rpc.role",
        havingValue = "consumer"
)
public class ConsumerConfig {

    // 注册UserService远程代理
    @Bean
    UserService userService(ClientProxy proxy) {

        return proxy.getProxy(UserService.class);
    }

    // 注册HelloService远程代理
    @Bean
    HelloService helloService(ClientProxy proxy) {

        return proxy.getProxy(HelloService.class);
    }
}