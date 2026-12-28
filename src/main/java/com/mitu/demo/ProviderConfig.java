package com.mitu.demo;

import com.mitu.rpc.common.service.UserService;
import com.mitu.rpc.common.service.HelloService;
import com.mitu.rpc.common.service.impl.UserServiceImpl;
import com.mitu.rpc.common.service.impl.HelloServiceImpl;
import com.mitu.rpc.server.ServiceProvider;
import com.mitu.rpc.spring.RpcProperties;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        name = "mitu.rpc.role",
        havingValue = "provider"
)
public class ProviderConfig {

    // 创建真正的用户服务实现对象
    @Bean
    UserService userService() {
        return new UserServiceImpl();
    }

    // 创建真正的Hello服务实现对象
    @Bean
    HelloService helloService(RpcProperties p) {
        return new HelloServiceImpl(p.port());
    }

    // 将Spring管理的服务对象注册到RPC本地服务表
    @Bean
    ServiceProvider serviceProvider(UserService user, HelloService hello) {

        ServiceProvider services = new ServiceProvider();

        services.register(UserService.class, user);

        services.register(HelloService.class, hello);

        return services;
    }
}