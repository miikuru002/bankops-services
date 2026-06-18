package com.bank.dispatchconsumer.infrastructure.mongo;

import com.bank.dispatchconsumer.domain.entity.CardReplacementEntity;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Mono;

public interface SpringCardReplacementReactiveRepo extends ReactiveMongoRepository<CardReplacementEntity, String> {
    Mono<Boolean> existsByRequestId(String requestId);
    Mono<CardReplacementEntity> findByRequestId(String requestId);
}
