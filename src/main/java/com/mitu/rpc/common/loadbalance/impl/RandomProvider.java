package com.mitu.rpc.common.loadbalance.impl;

import com.mitu.rpc.common.loadbalance.LoadBalance;
import com.mitu.rpc.common.loadbalance.LoadBalanceProvider;

public final class RandomProvider
        implements LoadBalanceProvider {

    @Override
    public String name() {

        return "random";
    }

    @Override
    public LoadBalance create() {

        return new RandomLoadBalance();
    }
}