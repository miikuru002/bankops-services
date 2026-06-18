package com.bank.dispatchconsumer.infrastructure.kafka;

import com.bank.dispatchconsumer.config.KafkaTopicsProperties;
import com.bank.dispatchconsumer.domain.mapper.EntityMapper;
import com.bank.dispatchconsumer.domain.model.CardReplacementEvent;
import io.reactivex.rxjava3.core.Flowable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;
import reactor.adapter.rxjava.RxJava3Adapter;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;

import java.util.Collections;

@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaRxConsumer {
    private final ReceiverOptions<String, Object> baseOptions;
    private final KafkaTopicsProperties topics;
    private final EntityMapper mapper;

    public Flowable<EventMessage<CardReplacementEvent>> stream() {
        var options = baseOptions.subscription(Collections.singleton(topics.getMain()));
        return RxJava3Adapter.fluxToFlowable(
                KafkaReceiver.create(options)
                        .receive()
                        .map(this::toMessage)
        );
    }

    private EventMessage<CardReplacementEvent> toMessage(ReceiverRecord<String, Object> rec){
        Object value = rec.value();
        CardReplacementEvent ev = null;

        try {
            if (value instanceof GenericRecord gr) {
                ev = mapper.toEvent(gr); // Avro -> dominio
            } else {
                log.warn("Valor no Avro ({}), se ignora", value == null ? "null" : value.getClass());
            }
        } catch (Exception e) {
            log.error("Error mapeando Avro -> Event", e);
        }

        return new EventMessage<>(ev, rec.receiverOffset(), value);
    }
}
