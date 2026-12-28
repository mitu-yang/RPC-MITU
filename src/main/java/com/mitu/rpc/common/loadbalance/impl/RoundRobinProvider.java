package com.mitu.rpc.common.loadbalance.impl;

import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.loadbalance.LoadBalanceProvider;

public final class RoundRobinProvider
        implements LoadBalanceProvider {

    @Override
    public String name() {

        return "roundRobin";
    }

    @Override
    public LoadBalance create() {

        return new RoundRobinLoadBalance();
    }
}