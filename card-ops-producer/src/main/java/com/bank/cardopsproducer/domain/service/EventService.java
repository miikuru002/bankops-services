package com.bank.cardopsproducer.domain.service;

import com.bank.cardopsproducer.api.dto.CardReplacementRequestDto;
import com.bank.cardopsproducer.domain.mapper.EventMapper;
import com.bank.cardopsproducer.domain.policy.AttemptPolicy;
import com.bank.cardopsproducer.domain.port.EventPublisher;
import io.reactivex.rxjava3.core.Single;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class EventService {
    private final AttemptPolicy policy;
    private final EventMapper mapper;
    private final EventPublisher<Object> publisher;
    private final String topic;

    public EventService(
            AttemptPolicy policy,
            EventMapper mapper,
            EventPublisher<Object> publisher,
            @Value("${kafka.topic}") String topic
    ) {
        this.policy = policy;
        this.mapper = mapper;
        this.publisher = publisher;
        this.topic = topic;
    }

    public Single<String> process(CardReplacementRequestDto dto) {
        return policy.resolveAttempt(dto)
                .map(attempt -> mapper.toEvent(dto, attempt))
                .flatMap(evt ->
                        publisher.publish(topic, (String) evt.getRequestId(), evt)
                        .map(sr -> (String) evt.getEventId())
                );
    }
}
