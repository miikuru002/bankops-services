package com.bank.cardopsproducer.domain.mapper;

import com.bank.cardopsproducer.api.dto.CardReplacementRequestDto;
import com.bank.events.CardReplacementEvent;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class EventMapper {
    public com.bank.events.CardReplacementEvent toEvent(CardReplacementRequestDto dto, int attemptNumber) {
        return CardReplacementEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setRequestId(dto.getRequestId())
                .setCustomerId(dto.getCustomerId())
                .setCardPANMasked(dto.getCardPANMasked())
                .setReasonCode(dto.getReasonCode())
                .setPriority(dto.getPriority())
                .setBranchCode(dto.getBranchCode())
                .setDeliveryAddress(dto.getDeliveryAddress())
                .setRequestedAt(dto.getRequestedAt())  // ahora es Instant directo
                .setAttemptNumber(attemptNumber)
                .setCorrelationId(dto.getCorrelationId())
                .setStatus(dto.getStatus())
                .build();
    }
}

