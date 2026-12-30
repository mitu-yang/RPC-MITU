package com.mitu.demo;

import com.mitu.rpc.common.annotation.RpcReference;
import com.mitu.rpc.common.pojo.User;
import com.mitu.rpc.common.service.UserService;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import javax.swing.*;

@Component
@ConditionalOnProperty(
        name = "mitu.rpc.role",
        havingValue = "consumer"
)
//ApplicationRunner：它是 Spring Boot 提供的一个启动回调接口。
//Spring 容器初始化完成以后，会调用其中的：
//run(ApplicationArguments args)
public class UserDemo implements ApplicationRunner {

    @RpcReference
    private UserService userService;

    @Override
    public void run(ApplicationArguments args) {
        // 1. 远程新增用户
        Integer id = userService.insertUserId(

                User.builder()
                        .userName("mitu")
                        .gender(true)
                        .build()
        );

        // 2. 远程查询用户
        User user = userService.getUserByUserId(id);

        System.out.println(
                "远程查询结果 = " + user
        );
    }
}