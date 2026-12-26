package com.mitu.rpc.common.service;

import com.mitu.rpc.common.annotation.RpcIdempotent;
import com.mitu.rpc.common.pojo.User;

/**
 * v1 示例服务接口：客户端代理的接口，也是服务端注册/查找服务的 key
 */
public interface UserService {

    // 查询操作允许重复执行
    @RpcIdempotent
    User getUserByUserId(Integer id);

    Integer insertUserId(User user);
}
