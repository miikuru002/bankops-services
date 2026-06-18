package com.bank.cardopsproducer.infrastructure.decorator;

import com.bank.cardopsproducer.domain.port.EventPublisher;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.reactivex.rxjava3.core.Single;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

@Component("resilientPublisher")
@Primary
public class ResilientPublisher implements EventPublisher<Object> {
    @Qualifier("kafkaEventPublisher")
    private final EventPublisher<Object> delegate;

    public ResilientPublisher(EventPublisher<Object> delegate) {
        this.delegate = delegate;
    }

    @Override
    @CircuitBreaker(name = "kafkaPublisher")
    @Retry(name = "kafkaPublisher")
    public Single<SendResult<String, Object>> publish(String topic, String key, Object value) {
        return delegate.publish(topic, key, value);
    }
}
