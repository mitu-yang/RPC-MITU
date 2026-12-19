package com.mitu.rpc.server;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务提供者：本地服务注册表
 * key = 接口全限定名，value = 接口实现类实例
 */
public class ServiceProvider {

    private final Map<String, Object> serviceMap = new ConcurrentHashMap<>();

    public void register(Class<?> interfaceClass, Object service) {
        serviceMap.put(interfaceClass.getName(), service);
    }

    public Object getService(String interfaceName) {
        Object service = serviceMap.get(interfaceName);
        if (service == null) {
            throw new IllegalArgumentException("未找到服务：" + interfaceName);
        }
        return service;
    }
}
