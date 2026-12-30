package com.mitu.demo;

import com.mitu.rpc.common.annotation.RpcService;
import com.mitu.rpc.server.ServiceProvider;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "mitu.rpc.role", havingValue = "provider")

//通过 @ComponentScan 自定义扫描规则，Spring 可以将标记了 @RpcService 的类注册到 IoC 容器中，并管理其 Bean 的整个生命周期。
@ComponentScan(
        basePackages = "com.mitu.rpc.common.service.impl",
        useDefaultFilters = false,//关闭Spring 平时会扫描一些默认的组件注解
        includeFilters = @ComponentScan.Filter(
                type = FilterType.ANNOTATION,//按照注解进行筛选。
                classes = RpcService.class//指定注解为RpcService
        )
)
public class ProviderConfig {

    @Bean
    ServiceProvider serviceProvider(ApplicationContext context) {

        // 1. 创建本地服务注册表
        ServiceProvider services = new ServiceProvider();

        // 2. 获取所有带有@RpcService的Bean名称
        String[] names = context.getBeanNamesForAnnotation(RpcService.class);

        // 3. 没有发现任何RPC服务
        if (names.length == 0) {
            throw new IllegalStateException("未发现 @RpcService，请检查扫描包和注解");
        }

        // 4. 遍历所有RPC服务
        for (String name : names) {
            // 5. 获取Bean上的@RpcService注解
            RpcService mark = context.findAnnotationOnBean(name, RpcService.class);
            if (mark == null) {
                throw new IllegalStateException("无法读取 @RpcService：" + name);
            }

            // 6. 获取Spring管理的服务对象
            Object service = context.getBean(name);

            // 7. 注册到本地服务表
            services.register(mark.interfaceClass(), service);
        }

        // 8. 将填充完成的服务表交给Spring
        return services;
    }
}