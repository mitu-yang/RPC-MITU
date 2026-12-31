package com.mitu.rpc.common.service.impl;

import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.UserService;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import com.mitu.rpc.common.annotation.RpcService;
/**
 * 服务端真正的业务实现：用内存 Map 模拟数据库
 */
@Slf4j
@RpcService(interfaceClass = UserService.class)
public class UserServiceImpl implements UserService {
    //用线程安全的hashmap和int原子类模拟数据库
    private final Map<Integer, User> userMap = new ConcurrentHashMap<>();
    private final AtomicInteger idGenerator = new AtomicInteger(0);
    //java.util.concurrent.atomic.AtomicInteger，它是 Java 提供的一个类，用来对 int 值做线程安全的原子操作。

    @Override
    public User getUserByUserId(Integer id) {
        log.debug("查询用户，id={}", id);
        return userMap.get(id);
    }

    @Override
    public Integer insertUserId(User user) {
        // 调用 idGenerator 的 incrementAndGet() 方法，把内部的值原子地加 1，并把加完后的新值赋给 id。
        int id = idGenerator.incrementAndGet();
        user.setId(id);
        userMap.put(id, user);
        if (log.isDebugEnabled()) {
            log.debug("新增用户，id={}", id);
        }
        return id;
    }
}
