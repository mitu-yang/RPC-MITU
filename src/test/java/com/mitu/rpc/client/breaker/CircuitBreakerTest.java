package com.mitu.rpc.client.breaker;

import com.mitu.rpc.client.breaker.CircuitBreaker.Permit;
import com.mitu.rpc.client.breaker.CircuitBreaker.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

import static com.mitu.rpc.client.breaker.CircuitBreaker.Result.*;
import static java.util.concurrent.TimeUnit.*;
import static org.junit.jupiter.api.Assertions.*;

class CircuitBreakerTest {
    private void finishCall(CircuitBreaker breaker, Result result) {
        Permit permit = breaker.tryAcquire(true);
        assertNotNull(permit, "正常状态应该允许请求进入");
        breaker.finish(permit, result);
    }

    @Test
    void onlyConsecutiveTransportFailuresOpenCircuit() {
        CircuitBreaker breaker = new CircuitBreaker(3, 10_000);
        finishCall(breaker, TRANSPORT_FAILURE);
        finishCall(breaker, TRANSPORT_FAILURE);
        finishCall(breaker, RESPONDED); // 收到了响应，清零连续失败次数
        finishCall(breaker, TRANSPORT_FAILURE);
        finishCall(breaker, IGNORED);   // 既不增加也不清零
        finishCall(breaker, TRANSPORT_FAILURE);
        assertTrue(breaker.canSelect(false));
        finishCall(breaker, TRANSPORT_FAILURE);

        assertFalse(breaker.canSelect(true));
        assertNull(breaker.tryAcquire(true));
        assertNull(breaker.tryAcquire(false));
    }

    // 使用短冷却期，只轮询候选资格，不提前占用半开的探测许可。
    private void awaitCooldown(CircuitBreaker breaker) throws InterruptedException {
        long start = System.nanoTime();
        while (!breaker.canSelect(true) && System.nanoTime() - start < SECONDS.toNanos(2)) {
            MILLISECONDS.sleep(2);
        }
        assertTrue(breaker.canSelect(true), "冷却后应允许幂等调用参与探测");
        assertFalse(breaker.canSelect(false));
        assertNull(breaker.tryAcquire(false), "非幂等写入不能作为探测请求");
    }

    @Test
    void onlyOneConcurrentProbeCanRecoverCircuit() throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(1, 30);
        finishCall(breaker, TRANSPORT_FAILURE);
        awaitCooldown(breaker);

        // 等所有线程都拿完许可再报告结果，避免提前恢复后把普通请求误算成探测。
        int callers = 16;
        CyclicBarrier start = new CyclicBarrier(callers);
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            List<Future<Permit>> tasks = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                tasks.add(pool.submit(() -> {
                    start.await(3, SECONDS);
                    return breaker.tryAcquire(true);
                }));
            }
            List<Permit> winners = new ArrayList<>();
            for (Future<Permit> task : tasks) {
                Permit permit = task.get(4, SECONDS);
                if (permit != null) {
                    winners.add(permit);
                }
            }
            assertEquals(1, winners.size());
            assertFalse(breaker.canSelect(true));
            breaker.finish(winners.get(0), RESPONDED);
            assertNotNull(breaker.tryAcquire(false), "探测成功后应恢复普通写入");
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(value = Result.class, names = {"TRANSPORT_FAILURE", "IGNORED"})
    void unsuccessfulProbeReopensCircuit(Result result) throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(1, 100);
        finishCall(breaker, TRANSPORT_FAILURE);
        awaitCooldown(breaker);
        Permit probe = breaker.tryAcquire(true);
        assertNotNull(probe);
        breaker.finish(probe, result);

        assertFalse(breaker.canSelect(true), "未探测成功时应该重新冷却");
        awaitCooldown(breaker);
        Permit next = breaker.tryAcquire(true);
        assertNotNull(next);
        assertNotEquals(probe.generation(), next.generation());
    }

    @Test
    void lateResultsFromOldGenerationCannotAffectProbeOrRecovery() throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(1, 30);
        Permit oldSuccess = breaker.tryAcquire(true);
        Permit oldFailure = breaker.tryAcquire(true);
        finishCall(breaker, TRANSPORT_FAILURE);
        awaitCooldown(breaker);
        Permit probe = breaker.tryAcquire(true);
        assertNotNull(probe);

        breaker.finish(oldSuccess, RESPONDED);
        assertNull(breaker.tryAcquire(true), "旧成功结果不能替正在进行的探测关闭熔断器");
        breaker.finish(probe, RESPONDED);
        breaker.finish(oldFailure, TRANSPORT_FAILURE);
        assertTrue(breaker.canSelect(false), "旧失败不能把恢复后的熔断器再次打开");
    }
}
