package com.bank.cardopsproducer.domain.mapper;

import com.bank.cardopsproducer.api.dto.CardReplacementRequestDto;
import com.bank.cardopsproducer.domain.model.CardReplacementEvent;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class EventMapper {
    public CardReplacementEvent toEvent(CardReplacementRequestDto dto, int attemptNumber) {
        return CardReplacementEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .requestId(dto.getRequestId())
                .customerId(dto.getCustomerId())
                .cardPANMasked(dto.getCardPANMasked())
                .reasonCode(dto.getReasonCode())
                .priority(dto.getPriority())
                .branchCode(dto.getBranchCode())
                .deliveryAddress(dto.getDeliveryAddress())
                .requestedAt(dto.getRequestedAt().toEpochMilli()) // 👈 clave
                .attemptNumber(attemptNumber)
                .correlationId(dto.getCorrelationId())
                .status(dto.getStatus())
                .build();
    }
}

