package com.mitu.rpc.server;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务提供者：服务端的「本地服务注册表」
 *
 * 作用：把「接口 → 实现类实例」的映射保存在服务端 JVM 内存里。
 * 客户端发来的 RpcRequest 里只有接口全限定名（interfaceName），
 * 服务端就靠这张表找到对应的实现类实例，再反射调用方法。
 */
public class ServiceProvider {

    // key = 接口全限定名（如 com.mitu.rpc.common.service.UserService）
    // value = 接口实现类实例（如 UserServiceImpl 对象）
    // 用 ConcurrentHashMap 而不是 HashMap：服务端是多线程处理请求的，
    // 可能一边注册服务、一边有请求在查服务，需要保证并发安全
    //服务端收到 RPC 请求之后，应该调用本地哪个 Java 对象？
    //而ZooKeeper 注册中心，客户端想调用 UserService 时，应该连接哪台服务器？
    private final Map<String, Object> serviceMap = new ConcurrentHashMap<>();

    /**
     * 注册服务：把一个接口和它的实现类实例对应起来
     *
     * @param interfaceClass 服务接口的 Class 对象，例如 UserService.class
     * @param service        服务接口的实现类实例，例如 new UserServiceImpl()
     */
    public void register(Class<?> interfaceClass, Object service) {

        // 1. 校验传入的类型是否为接口
        // 2. 校验当前服务对象是否实现了该接口
        if (!interfaceClass.isInterface() || !interfaceClass.isInstance(service)) {//类似于service instanceof UserService
            throw new IllegalArgumentException("服务对象与接口不匹配：" + interfaceClass.getName());
        }

        // 获得接口全限定名
        String name = interfaceClass.getName();

        // 注册服务，禁止重复注册
        if (serviceMap.putIfAbsent(name, service) != null) {
            throw new IllegalStateException("重复注册 RPC 接口：" + name);
        }
    }

    /**
     * 根据接口全限定名查找服务实现类实例
     *
     * @param interfaceName 接口全限定名（来自 RpcRequest.interfaceName）
     * @return 对应的服务实现类实例
     * @throws IllegalArgumentException 找不到对应服务时抛出，由上层捕获并返回失败响应
     */
    public Object getService(String interfaceName) {
        // 从注册表里取实现类实例
        Object service = serviceMap.get(interfaceName);
        // 没注册过或者名字写错了：明确抛出异常，避免返回 null 后上层反射时出现难以排查的 NPE
        if (service == null) {
            throw new IllegalArgumentException("未找到服务：" + interfaceName);
        }
        return service;
    }

    /**
     * 获取当前服务端已经注册的所有服务名称
     */
    public Set<String> getServiceNames() {
        return Set.copyOf(serviceMap.keySet());
    }





}
