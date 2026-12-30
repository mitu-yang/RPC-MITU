package com.mitu.rpc.spring;

import com.mitu.rpc.client.proxy.ClientProxy;
import com.mitu.rpc.common.annotation.RpcReference;

import org.springframework.beans.PropertyValues;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.InstantiationAwareBeanPostProcessor;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class RpcReferenceBeanPostProcessor implements InstantiationAwareBeanPostProcessor {

    // 用于延迟获取ClientProxy，把它理解为 Spring 提供的一个延迟获取对象的工具。
    //真正需要创建远程代理时：调用 clientProxy.getObject() 获取 ClientProxy 对象，并调用 getProxy 方法创建代理对象。
    private final ObjectProvider<ClientProxy> clientProxy;

    // 缓存已经创建的远程代理对象
    private final Map<Class<?>, Object> proxies = new ConcurrentHashMap<>();
    public RpcReferenceBeanPostProcessor(ObjectProvider<ClientProxy> clientProxy) {
        this.clientProxy = clientProxy;
    }


    //参数	含义
    //pvs	Spring 当前准备处理的属性值集合
    //bean	Spring 当前正在创建的对象
    //beanName	当前对象在 Spring 中的名称
    @Override
    public PropertyValues postProcessProperties(
            PropertyValues pvs,
            Object bean,
            String beanName) {

        // 遍历当前Bean中的字段
        ReflectionUtils.doWithFields(
                bean.getClass(),
                // 对符合条件的字段执行注入
                field -> inject(bean, beanName, field),
                // 只处理带有@RpcReference的字段
                field -> field.isAnnotationPresent(
                        RpcReference.class
                )
        );
        // 保留Spring原来的属性处理流程
        return pvs;
    }

    private void inject(
            Object bean,
            String beanName,
            Field field) {

        // 1. 获取字段声明的接口类型
        Class<?> api = field.getType();

        // 2. 获取字段修饰符
        int flags = field.getModifiers();

        // 3. 检查字段是否合法
        if (!api.isInterface()
                || Modifier.isStatic(flags)
                || Modifier.isFinal(flags)) {

            throw new IllegalArgumentException(
                    "@RpcReference 需要非 static、非 final 的接口字段："
                            + beanName
                            + "."
                            + field.getName()
            );
        }

        // 4. 获取或创建动态代理对象
        //参数	实际内容	作用
        //第一个参数 api	UserService.class	Map 的 Key
        //第二个参数 Lambda 表达式	type -> clientProxy.getObject().getProxy(type)	Key 不存在时，创建对应的 Value
        Object proxy = proxies.computeIfAbsent(
                api,
                type -> clientProxy
                        .getObject()  //获取到ClientProxy对象调用getProxy方法
                        .getProxy(type)
        );

        // 5. 允许访问private字段
        ReflectionUtils.makeAccessible(field);

        // 6. 将代理对象注入当前Bean
        //参数	实际内容
        //field	UserDemo 中的 userService 字段
        //bean	Spring 创建的 UserDemo 对象
        //proxy	UserService 动态代理对象
        ReflectionUtils.setField(
                field,
                bean,
                proxy
        );
    }
}