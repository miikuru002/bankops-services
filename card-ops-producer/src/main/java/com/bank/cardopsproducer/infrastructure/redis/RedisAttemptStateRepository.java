package com.bank.cardopsproducer.infrastructure.redis;

import com.bank.cardopsproducer.domain.port.AttemptStateRepository;
import io.reactivex.rxjava3.core.Single;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Repository;
import reactor.adapter.rxjava.RxJava3Adapter;

@Repository
@RequiredArgsConstructor
public class RedisAttemptStateRepository implements AttemptStateRepository {
    private final ReactiveStringRedisTemplate redis;

    @Override
    public Single<Boolean> existsByRequestId(String requestId) {
        return RxJava3Adapter.monoToSingle(redis.hasKey("card:req:" + requestId));
    }

    @Override
    public Single<Boolean> saveFirstAttempt(String requestId) {
        // Para idempotencia estricta, puedes cambiar a: setIfAbsent(key,value).thenExpire(...)
        return RxJava3Adapter.monoToSingle(redis.opsForValue().set("card:req:" + requestId, "1"));
    }
}
